"""Claude Code delivery adapter (command surface and tmux pane surface)."""

from __future__ import annotations

import os
import subprocess

from . import ClientInfo, Delivery, PaneSurface, _text
from .tmux import TmuxPaneDriver


def _validate_argv(argv: object, label: str) -> tuple[str, ...]:
    if (
        not isinstance(argv, list)
        or not argv
        or not all(isinstance(arg, str) and arg and "\0" not in arg for arg in argv)
    ):
        raise ValueError(f"invalid {label}")
    return tuple(argv)


class ClaudeCommandSurface:
    """Deliver a wake to a Claude Code session through a configured command or hook."""

    name = "claude-command"
    needs_turn = False
    needs_pane = False

    def __init__(self, argv: list[str], *, timeout: float = 30.0) -> None:
        self.argv = _validate_argv(argv, "Claude deliver_command")
        self.timeout = float(timeout)

    def deliver(self, session, items) -> Delivery:
        env = dict(os.environ)
        env["AGENT_WAKE_SESSION"] = session.slug
        if session.session_id:
            env["AGENT_WAKE_SESSION_ID"] = session.session_id
        if session.pane:
            env["AGENT_WAKE_PANE"] = session.pane
        try:
            completed = subprocess.run(
                list(self.argv),
                input=_text(items),
                capture_output=True,
                encoding="utf-8",
                errors="replace",
                env=env,
                timeout=self.timeout,
                check=False,
            )
        except OSError:
            return Delivery("refused", cause="deliver-command-unavailable")
        except subprocess.TimeoutExpired:
            return Delivery("unknown", cause="deliver-command-timeout")
        if completed.returncode != 0:
            return Delivery("refused", cause="deliver-command-refused")
        return Delivery("delivered", ref=completed.stdout.strip() or None)


class ClaudeAdapter:
    """Wake adapter for Claude Code sessions via command/hook or tmux pane."""

    name = "claude"

    def __init__(self, config: dict, _root=None) -> None:
        argv = config.get("deliver_command")
        self.command = ClaudeCommandSurface(argv) if argv is not None else None
        tmux_bin = config.get("tmux_bin", "tmux")
        tmux_socket = config.get("tmux_socket")
        expected = config.get("expected_commands", ["claude"])
        if (
            not isinstance(expected, list)
            or not expected
            or not all(isinstance(item, str) and item.strip() for item in expected)
        ):
            raise ValueError("invalid Claude expected_commands")
        self.pane_driver = TmuxPaneDriver(
            expected_commands=expected,
            client_kind="claude",
            tmux_bin=tmux_bin,
            socket=tmux_socket,
        )
        self.pane_surface = PaneSurface(self.pane_driver, name="claude-pane")
        self.version = config.get("version")

    def detect(self, session) -> ClientInfo:
        caps: set[str] = set()
        if self.command is not None:
            caps.add("command")
        if session.pane:
            caps.add("pane")
        cause = None if caps else "no-claude-surface"
        return ClientInfo(self.version, frozenset(caps), cause)

    def surfaces(self, info: ClientInfo):
        surfaces = []
        if self.command is not None and "command" in info.capabilities:
            surfaces.append(self.command)
        if "pane" in info.capabilities:
            surfaces.append(self.pane_surface)
        return tuple(surfaces)
