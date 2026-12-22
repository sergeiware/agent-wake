"""Generic tmux pane driver with foreground-pgrp, composer, draft, dialog, and stage-verify guards."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
import contextlib
import os
import re
import subprocess
import time

from . import Readiness
from ..targets import SessionRef
from ..waiting import wait_readable

Runner = Callable[[Sequence[str], float], subprocess.CompletedProcess[str]]

_SGR_ESCAPE = re.compile(r"\x1b\[[0-9;:?]*[ -/]*[@-~]")
_RULE_LINE = re.compile(r"^\s*─{3,}(?:\s+\S(?:.*\S)?\s+─{3,})?\s*$")
_DIALOG_PATTERNS = (
    (
        "dialog-footer",
        re.compile(r"\b(?:esc to cancel|esc to go back|esc back)\b", re.IGNORECASE),
    ),
    (
        "permission-prompt",
        re.compile(
            r"\b(?:do you want to proceed|allow once|allow always|yes, allow)\b",
            re.IGNORECASE,
        ),
    ),
    ("confirm-prompt", re.compile(r"\[(?:y/N|Y/n|y/n)\]")),
    ("turn-running", re.compile(r"\besc to interrupt\b", re.IGNORECASE)),
)
_NUMBERED_OPTION = re.compile(
    r"^\s*(?:(?P<cursor>[❯›>])\s+)?(?P<num>[1-9][0-9]?)\.\s+\S"
)
_CLAUDE_CURSOR = re.compile(r"^\s*❯(.*)$")
_AGY_CURSOR = re.compile(r"^\s*>(.*)$")
_CLAUDE_PLACEHOLDER = re.compile(r'^Try\s+".*"$')
_AGY_PLACEHOLDER = re.compile(r"^[A-Za-z]+ mode: .+ \(shift\+tab to cycle\)$")
_WHITESPACE = re.compile(r"\s+")


def _default_runner(
    argv: Sequence[str], timeout: float
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(argv),
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        check=False,
    )


def _single_line_prompt(text: str) -> str:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    return " ".join(lines)


def _strip_ansi(text: str) -> str:
    return _SGR_ESCAPE.sub("", text).replace("\xa0", " ")


def _compact(text: str) -> str:
    return _WHITESPACE.sub("", text)


def _detect_dialog(lines: list[str]) -> str | None:
    drawn = [line.strip() for line in lines if line.strip()]
    if not drawn:
        return None
    tail = "\n".join(drawn[-12:])
    for name, pattern in _DIALOG_PATTERNS:
        if pattern.search(tail):
            return name
    numbered = [m for line in drawn[-8:] if (m := _NUMBERED_OPTION.match(line))]
    if len(numbered) >= 2 and any(m.group("cursor") for m in numbered):
        return "selection-menu-open"
    return None


def _composer_content(lines: list[str], client_kind: str) -> tuple[bool, str]:
    cursor_re = _AGY_CURSOR if client_kind == "agy" else _CLAUDE_CURSOR
    placeholder_re = _AGY_PLACEHOLDER if client_kind == "agy" else _CLAUDE_PLACEHOLDER
    tail = lines[-24:]
    has_rule = any(_RULE_LINE.match(line) for line in tail)
    if not has_rule:
        return False, ""
    cursor_idx: int | None = None
    first_rest = ""
    for idx in range(len(tail) - 1, -1, -1):
        match = cursor_re.match(tail[idx])
        if match is not None:
            cursor_idx = idx
            first_rest = match.group(1).strip()
            break
    if cursor_idx is None:
        return False, ""
    parts = []
    if first_rest and not placeholder_re.match(first_rest):
        parts.append(first_rest)
    for row in tail[cursor_idx + 1 :]:
        if _RULE_LINE.match(row):
            break
        stripped = row.strip()
        if stripped:
            parts.append(stripped)
    return True, " ".join(parts).strip()


class TmuxPaneDriver:
    """Inspect, verify, and safely send wake prompts to a session's bound tmux pane."""

    def __init__(
        self,
        *,
        expected_commands: Sequence[str],
        client_kind: str = "claude",
        tmux_bin: str = "tmux",
        socket: str | None = None,
        timeout: float = 10.0,
        verify_timeout_s: float = 0.5,
        runner: Runner | None = None,
    ) -> None:
        if not isinstance(tmux_bin, str) or not tmux_bin or "\0" in tmux_bin:
            raise ValueError("invalid tmux_bin")
        if socket is not None and (
            not isinstance(socket, str) or not socket or "\0" in socket
        ):
            raise ValueError("invalid tmux_socket")
        cmds = tuple(
            cmd.strip()
            for cmd in expected_commands
            if isinstance(cmd, str) and cmd.strip()
        )
        if not cmds:
            raise ValueError("expected_commands must be non-empty")
        if client_kind not in {"claude", "agy"}:
            raise ValueError(f"unsupported client_kind: {client_kind}")
        self.tmux_bin = tmux_bin
        self.socket = socket
        self.expected_commands = frozenset(cmds)
        self.client_kind = client_kind
        self.timeout = float(timeout)
        self.verify_timeout_s = float(verify_timeout_s)
        self._runner = _default_runner if runner is None else runner
        self.last_send_cause: str | None = None

    def _base_argv(self) -> list[str]:
        argv = [self.tmux_bin]
        if self.socket:
            argv.extend(["-S", self.socket])
        return argv

    def _capture_lines(self, pane: str) -> list[str] | None:
        argv = [*self._base_argv(), "capture-pane", "-p", "-t", pane]
        try:
            completed = self._runner(argv, self.timeout)
        except (OSError, subprocess.TimeoutExpired):
            return None
        if completed.returncode != 0:
            return None
        return _strip_ansi(completed.stdout).splitlines()

    def _tty_foreground_commands(self, tty: str) -> frozenset[str]:
        if not tty:
            return frozenset()
        short = tty.removeprefix("/dev/")
        if not short or "\0" in short:
            return frozenset()
        try:
            completed = self._runner(
                ["ps", "-t", short, "-o", "stat=,comm="], self.timeout
            )
        except (OSError, subprocess.TimeoutExpired):
            return frozenset()
        if completed.returncode != 0:
            return frozenset()
        fg: set[str] = set()
        for line in completed.stdout.splitlines():
            parts = line.split(None, 1)
            if len(parts) == 2 and "+" in parts[0]:
                fg.add(parts[1].strip())
        return frozenset(fg)

    def _command_matches(self, command: str, tty: str) -> bool:
        if command in self.expected_commands:
            return True
        if not tty:
            return False
        return bool(self._tty_foreground_commands(tty) & self.expected_commands)

    def ready(self, session: SessionRef) -> Readiness:
        if not session.pane:
            return Readiness(False, "no-pane-target")
        argv = [
            *self._base_argv(),
            "display-message",
            "-p",
            "-t",
            session.pane,
            "#{pane_dead}\t#{pane_in_mode}\t#{pane_current_command}\t#{pane_tty}",
        ]
        try:
            completed = self._runner(argv, self.timeout)
        except (OSError, subprocess.TimeoutExpired):
            return Readiness(False, "tmux-unavailable")
        if completed.returncode != 0:
            return Readiness(False, "tmux-pane-unavailable")
        parts = completed.stdout.rstrip("\r\n").split("\t")
        if len(parts) not in {3, 4}:
            return Readiness(False, "tmux-state-unparseable")
        dead, in_mode, command = parts[0], parts[1], parts[2]
        tty = parts[3] if len(parts) == 4 else ""
        if dead == "1":
            return Readiness(False, "pane-dead")
        if in_mode == "1":
            return Readiness(False, "pane-in-copy-mode")
        if not self._command_matches(command, tty):
            return Readiness(False, f"unexpected-pane-command:{command}")
        lines = self._capture_lines(session.pane)
        if lines is None:
            return Readiness(False, "pane-capture-unavailable")
        dialog = _detect_dialog(lines)
        if dialog is not None:
            return Readiness(False, dialog)
        found, draft = _composer_content(lines, self.client_kind)
        if not found:
            return Readiness(False, "composer-not-found")
        if draft:
            return Readiness(False, "composer-has-draft")
        return Readiness(True)

    def _staged_state(self, pane: str, expected: str) -> bool | None:
        """True once the composer holds the payload, False on a dialog, else None."""
        lines = self._capture_lines(pane)
        if lines is None:
            return None
        if _detect_dialog(lines) is not None:
            return False
        found, content = _composer_content(lines, self.client_kind)
        return True if found and _compact(content) == expected else None

    @contextlib.contextmanager
    def _pane_output(self, pane: str) -> Iterator[Callable[[float], bool]]:
        """Yield a kernel wait that is True when the pane's session reports news.

        A control-mode client receives a line for every write to the pane. The wait
        is False on timeout and when tmux cannot be attached to.
        """
        argv = [
            *self._base_argv(),
            "-C",
            "attach-session",
            "-f",
            "ignore-size,read-only",
            "-t",
            pane,
        ]
        try:
            client = subprocess.Popen(
                argv,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
            )
        except OSError:
            yield lambda _timeout: False
            return

        def output_arrived(timeout: float) -> bool:
            if not wait_readable((client.stdout,), timeout):
                return False
            return bool(os.read(client.stdout.fileno(), 65536))

        try:
            yield output_arrived
        finally:
            client.kill()
            client.communicate()

    def _verify_staged(self, pane: str, payload: str) -> bool:
        expected = _compact(payload)
        staged = self._staged_state(pane, expected)
        if staged is not None:
            return staged
        with self._pane_output(pane) as output_arrived:
            deadline = time.monotonic() + self.verify_timeout_s
            while True:
                remaining = deadline - time.monotonic()
                woke = remaining > 0 and output_arrived(remaining)
                staged = self._staged_state(pane, expected)
                if staged is not None:
                    return staged
                if not woke:
                    return False

    def _cleanup_unverified_stage(self, pane: str, payload: str) -> str:
        lines = self._capture_lines(pane)
        if lines is None:
            return "pane-stage-unverified-capture-failed"
        found, content = _composer_content(lines, self.client_kind)
        if not found or not content:
            return "pane-send-unconfirmed"
        if _compact(content) == _compact(payload):
            try:
                self._runner(
                    [*self._base_argv(), "send-keys", "-t", pane, "C-u"], self.timeout
                )
            except (OSError, subprocess.TimeoutExpired):
                return "pane-stage-unverified-clear-failed"
            return "pane-stage-unverified-cleared"
        return "pane-stage-unverified-foreign-draft-left"

    def send(self, session: SessionRef, text: str) -> bool:
        self.last_send_cause = None
        if not session.pane:
            self.last_send_cause = "no-pane-target"
            return False
        payload = _single_line_prompt(text)
        if not payload:
            self.last_send_cause = "empty-payload"
            return False
        send_literal = [
            *self._base_argv(),
            "send-keys",
            "-t",
            session.pane,
            "-l",
            "--",
            payload,
        ]
        send_enter = [
            *self._base_argv(),
            "send-keys",
            "-t",
            session.pane,
            "Enter",
        ]
        try:
            first = self._runner(send_literal, self.timeout)
            if first.returncode != 0:
                self.last_send_cause = "pane-stage-failed"
                return False
            if not self._verify_staged(session.pane, payload):
                self.last_send_cause = self._cleanup_unverified_stage(
                    session.pane, payload
                )
                return False
            second = self._runner(send_enter, self.timeout)
            if second.returncode != 0:
                self.last_send_cause = "pane-enter-failed"
                return False
            return True
        except (OSError, subprocess.TimeoutExpired):
            self.last_send_cause = "tmux-unavailable"
            return False
