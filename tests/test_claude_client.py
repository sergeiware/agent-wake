"""Tests for the Claude Code client adapter and guarded tmux pane driver."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

from agent_wake import cli
from agent_wake.clients import PaneSurface
from agent_wake.clients.claude import ClaudeAdapter, ClaudeCommandSurface
from agent_wake.clients.tmux import TmuxPaneDriver
from agent_wake.targets import SessionRef


def _item(item_id: str = "m1") -> dict:
    return {
        "source": "mail",
        "item_id": item_id,
        "revision": "r1",
        "observed_at": "2026-01-01T00:00:00Z",
    }


def _empty_claude_frame() -> str:
    return "──────────\n❯ \n──────────\n"


def test_tmux_pane_driver_refuses_empty_expected_commands():
    with pytest.raises(ValueError, match="expected_commands"):
        TmuxPaneDriver(expected_commands=[])


def test_tmux_pane_driver_readiness_checks():
    def make_runner(meta_stdout: str, capture_stdout: str = ""):
        def runner(argv, _timeout):
            if "display-message" in argv:
                return subprocess.CompletedProcess(
                    list(argv), 0, stdout=meta_stdout, stderr=""
                )
            return subprocess.CompletedProcess(
                list(argv), 0, stdout=capture_stdout, stderr=""
            )

        return runner

    session = SessionRef("worker", client="claude", pane="%7")

    assert (
        not TmuxPaneDriver(expected_commands=["claude"])
        .ready(SessionRef("worker", client="claude"))
        .ready
    )

    r_dead = TmuxPaneDriver(
        expected_commands=["claude"], runner=make_runner("1\t0\tclaude\n")
    ).ready(session)
    assert not r_dead.ready and r_dead.cause == "pane-dead"

    r_mode = TmuxPaneDriver(
        expected_commands=["claude"], runner=make_runner("0\t1\tclaude\n")
    ).ready(session)
    assert not r_mode.ready and r_mode.cause == "pane-in-copy-mode"

    r_cmd = TmuxPaneDriver(
        expected_commands=["claude"], runner=make_runner("0\t0\tbash\n")
    ).ready(session)
    assert not r_cmd.ready and r_cmd.cause == "unexpected-pane-command:bash"

    r_draft = TmuxPaneDriver(
        expected_commands=["claude"],
        runner=make_runner("0\t0\tclaude\n", "──────────\n❯ half typed\n──────────\n"),
    ).ready(session)
    assert not r_draft.ready and r_draft.cause == "composer-has-draft"

    r_perm = TmuxPaneDriver(
        expected_commands=["claude"],
        runner=make_runner(
            "0\t0\tclaude\n",
            "Do you want to proceed?\n❯ 1. Allow once\n2. Deny\nEsc to cancel\n",
        ),
    ).ready(session)
    assert not r_perm.ready and r_perm.cause in {"dialog-footer", "permission-prompt"}

    r_ok = TmuxPaneDriver(
        expected_commands=["claude"],
        runner=make_runner("0\t0\tclaude\n", _empty_claude_frame()),
    ).ready(session)
    assert r_ok.ready


def test_tmux_pane_driver_verifies_staged_text_before_enter_and_reports_unknown_if_unconfirmed():
    sent: list[list[str]] = []
    staged_visible = [False]

    def runner(argv, _timeout):
        if "capture-pane" in argv:
            text = (
                "──────────\n❯ line one line two\n──────────\n"
                if staged_visible[0]
                else _empty_claude_frame()
            )
            return subprocess.CompletedProcess(list(argv), 0, stdout=text, stderr="")
        sent.append(list(argv))
        return subprocess.CompletedProcess(list(argv), 0, stdout="", stderr="")

    driver = TmuxPaneDriver(
        expected_commands=["claude"],
        tmux_bin="tmux",
        socket="/tmp/test.sock",
        verify_timeout_s=0.05,
        runner=runner,
    )
    session = SessionRef("worker", client="claude", pane="%3")
    assert driver.send(session, "line one\nline two\n") is False
    assert len(sent) == 1
    assert "Enter" not in sent[0]

    sent.clear()
    staged_visible[0] = True
    assert driver.send(session, "line one\nline two\n") is True
    assert len(sent) == 2
    assert sent[1][-1] == "Enter"


def test_claude_adapter_detect_and_command_surface(tmp_path: Path):
    empty = ClaudeAdapter({})
    info_none = empty.detect(SessionRef("worker", client="claude"))
    assert info_none.cause == "no-claude-surface"
    assert empty.surfaces(info_none) == ()

    marker = tmp_path / "delivered.txt"
    script = tmp_path / "deliver.py"
    script.write_text(
        "import os, sys\n"
        f"open({str(marker)!r}, 'w', encoding='utf-8').write("
        "os.environ['AGENT_WAKE_SESSION'] + ':' + sys.stdin.read())\n"
        "print('ok-ref')\n",
        encoding="utf-8",
    )
    adapter = ClaudeAdapter({"deliver_command": [sys.executable, str(script)]})
    session = SessionRef("worker", session_id="sid-1", client="claude", pane="%9")
    info = adapter.detect(session)
    assert info.capabilities == frozenset({"command", "pane"})
    surfaces = adapter.surfaces(info)
    assert [s.name for s in surfaces] == ["claude-command", "claude-pane"]

    delivery = surfaces[0].deliver(session, [_item("msg-42")])
    assert delivery.state == "delivered"
    assert delivery.ref == "ok-ref"
    written = marker.read_text(encoding="utf-8")
    assert written.startswith("worker:Pending items for this session:")
    assert "msg-42" in written


def test_claude_command_surface_refusal():
    surface = ClaudeCommandSurface([sys.executable, "-c", "import sys; sys.exit(2)"])
    delivery = surface.deliver(SessionRef("worker", client="claude"), [_item()])
    assert delivery.state == "refused"
    assert delivery.cause == "deliver-command-refused"


def test_fallback_status_discovers_claude_entry_point(tmp_path: Path, capsys):
    cfg = tmp_path / "agent-wake.toml"
    cfg.write_text(
        "[fallback]\n"
        "[fallback.sessions.claude-worker]\n"
        'client = "claude"\n'
        'pane = "%1"\n',
        encoding="utf-8",
    )
    rc = cli.main(
        ["fallback", "status", "--root", str(tmp_path / "state"), "--config", str(cfg)]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    by_slug = {item["slug"]: item for item in payload["sessions"]}
    assert by_slug["claude-worker"]["surfaces"] == ["claude-pane"]


def _start_fake_pane(socket: Path, script_path: Path, name: str) -> str:
    subprocess.run(
        [
            "tmux",
            "-S",
            str(socket),
            "new-session",
            "-d",
            "-s",
            name,
            sys.executable,
            str(script_path),
        ],
        check=True,
    )
    return subprocess.check_output(
        [
            "tmux",
            "-S",
            str(socket),
            "display-message",
            "-p",
            "-t",
            f"{name}:0.0",
            "#{pane_id}",
        ],
        text=True,
    ).strip()


def _pane_command(socket: Path, pane_id: str) -> str:
    return subprocess.check_output(
        [
            "tmux",
            "-S",
            str(socket),
            "display-message",
            "-p",
            "-t",
            pane_id,
            "#{pane_current_command}",
        ],
        text=True,
    ).strip()


@pytest.mark.skipif(shutil.which("tmux") is None, reason="tmux not installed")
def test_real_tmux_refuses_shell_permission_prompt_and_draft_without_typing(
    tmp_path: Path,
    short_socket_dir: Path,
):
    socket = short_socket_dir / "guard-test.sock"
    try:
        # 1. Shell prompt: expected_commands=["claude"] refuses with nothing typed
        shell_out = tmp_path / "shell.txt"
        subprocess.run(
            ["tmux", "-S", str(socket), "new-session", "-d", "-s", "sh", "sh"],
            check=True,
        )
        sh_pane = subprocess.check_output(
            [
                "tmux",
                "-S",
                str(socket),
                "display-message",
                "-p",
                "-t",
                "sh:0.0",
                "#{pane_id}",
            ],
            text=True,
        ).strip()
        time.sleep(0.2)
        sh_surface = PaneSurface(
            TmuxPaneDriver(expected_commands=["claude"], socket=str(socket))
        )
        res_sh = sh_surface.deliver(
            SessionRef("w", client="claude", pane=sh_pane), [_item("touch-nope")]
        )
        assert res_sh.state == "refused"
        assert "unexpected-pane-command" in (res_sh.cause or "")
        assert not shell_out.exists()

        # 2. Permission prompt open: refused with nothing typed
        perm_received = tmp_path / "perm.txt"
        perm_script = tmp_path / "perm.py"
        perm_script.write_text(
            "import sys, select\n"
            "print('Do you want to proceed?')\n"
            "print('❯ 1. Allow once')\n"
            "print('2. Deny')\n"
            "print('Esc to cancel', flush=True)\n"
            "if select.select([sys.stdin], [], [], 2.0)[0]:\n"
            f"    open({str(perm_received)!r}, 'w').write(sys.stdin.readline())\n",
            encoding="utf-8",
        )
        perm_pane = _start_fake_pane(socket, perm_script, "perm")
        time.sleep(0.3)
        cmd_name = _pane_command(socket, perm_pane)
        perm_surface = PaneSurface(
            TmuxPaneDriver(expected_commands=[cmd_name], socket=str(socket))
        )
        res_perm = perm_surface.deliver(
            SessionRef("w", client="claude", pane=perm_pane), [_item("nope")]
        )
        assert res_perm.state == "refused"
        assert not perm_received.exists()

        # 3. Existing draft in input box: refused with nothing typed
        draft_received = tmp_path / "draft.txt"
        draft_script = tmp_path / "draft.py"
        draft_script.write_text(
            "import sys, select\n"
            "print('──────────')\n"
            "print('❯ user draft in progress')\n"
            "print('──────────', flush=True)\n"
            "if select.select([sys.stdin], [], [], 2.0)[0]:\n"
            f"    open({str(draft_received)!r}, 'w').write(sys.stdin.readline())\n",
            encoding="utf-8",
        )
        draft_pane = _start_fake_pane(socket, draft_script, "draft")
        time.sleep(0.3)
        draft_cmd = _pane_command(socket, draft_pane)
        draft_surface = PaneSurface(
            TmuxPaneDriver(expected_commands=[draft_cmd], socket=str(socket))
        )
        res_draft = draft_surface.deliver(
            SessionRef("w", client="claude", pane=draft_pane), [_item("nope")]
        )
        assert res_draft.state == "refused"
        assert "composer-has-draft" in (res_draft.cause or "")
        assert not draft_received.exists()

        # 4. Clean empty composer: stages, verifies, presses Enter, delivers
        ok_received = tmp_path / "ok.txt"
        ok_script = tmp_path / "ok.py"
        ok_script.write_text(
            "import sys\n"
            "print('──────────')\n"
            "print('❯ ', end='', flush=True)\n"
            "line = sys.stdin.readline()\n"
            "import pathlib\n"
            f"pathlib.Path({str(ok_received)!r}).write_text(line, encoding='utf-8')\n",
            encoding="utf-8",
        )
        ok_pane = _start_fake_pane(socket, ok_script, "okpane")
        time.sleep(0.3)
        ok_cmd = _pane_command(socket, ok_pane)
        ok_surface = PaneSurface(
            TmuxPaneDriver(expected_commands=[ok_cmd], socket=str(socket))
        )
        res_ok = ok_surface.deliver(
            SessionRef("w", client="claude", pane=ok_pane), [_item("wake-nonce-ok")]
        )
        assert res_ok.state == "delivered"
        deadline = time.time() + 5.0
        while (
            not ok_received.exists()
            or "wake-nonce-ok" not in ok_received.read_text(encoding="utf-8")
        ) and time.time() < deadline:
            time.sleep(0.05)
        assert ok_received.exists()
        assert "wake-nonce-ok" in ok_received.read_text(encoding="utf-8")
    finally:
        subprocess.run(["tmux", "-S", str(socket), "kill-server"], check=False)


def test_unverified_stage_clears_only_exact_own_text_and_leaves_foreign_draft():
    sent: list[list[str]] = []
    capture_text = ["Do you want to proceed?\n──────────\n❯ line one\n──────────\n"]

    def runner(argv, _timeout):
        if "display-message" in argv:
            return subprocess.CompletedProcess(
                list(argv), 0, stdout="0\t0\tclaude\t/dev/pts/1\n", stderr=""
            )
        if "capture-pane" in argv:
            return subprocess.CompletedProcess(
                list(argv), 0, stdout=capture_text[0], stderr=""
            )
        sent.append(list(argv))
        return subprocess.CompletedProcess(list(argv), 0, stdout="", stderr="")

    driver = TmuxPaneDriver(
        expected_commands=["claude"],
        verify_timeout_s=0.05,
        runner=runner,
    )
    session = SessionRef("w", client="claude", pane="%5")

    # Case 1: box holds exact own text when dialog aborted verify -> clears with C-u
    assert driver.send(session, "line one") is False
    assert driver.last_send_cause == "pane-stage-unverified-cleared"
    assert any(cmd[-1] == "C-u" for cmd in sent)

    # Case 2: box holds foreign draft -> does NOT send C-u, reports foreign draft left
    sent.clear()
    capture_text[0] = "──────────\n❯ user typed something else\n──────────\n"
    assert driver.send(session, "line one") is False
    assert driver.last_send_cause == "pane-stage-unverified-foreign-draft-left"
    assert not any(cmd[-1] == "C-u" for cmd in sent)
    assert not any(cmd[-1] == "Enter" for cmd in sent)


@pytest.mark.skipif(shutil.which("tmux") is None, reason="tmux not installed")
def test_real_tmux_wrapped_client_foreground_pgrp_and_80_col_midword_wrap(
    tmp_path: Path,
    short_socket_dir: Path,
):
    socket = short_socket_dir / "wrap-test.sock"
    out_file = tmp_path / "wrapped-ok.txt"
    wrapper_script = tmp_path / "client_in_wrapper.py"
    wrapper_script.write_text(
        "import pathlib, sys\n"
        "print('──────────')\n"
        "print('❯ ', end='', flush=True)\n"
        "line = sys.stdin.readline()\n"
        f"pathlib.Path({str(out_file)!r}).write_text(line, encoding='utf-8')\n",
        encoding="utf-8",
    )
    # Launch through a shell wrapper (`sh -c "python ...; exec sh"`) in an 80-col pane
    shell_cmd = f"{sys.executable} {wrapper_script}; exec sh"
    subprocess.run(
        [
            "tmux",
            "-S",
            str(socket),
            "new-session",
            "-d",
            "-x",
            "80",
            "-y",
            "24",
            "-s",
            "wrap",
            "sh",
            "-c",
            shell_cmd,
        ],
        check=True,
    )
    try:
        pane_id = subprocess.check_output(
            [
                "tmux",
                "-S",
                str(socket),
                "display-message",
                "-p",
                "-t",
                "wrap:0.0",
                "#{pane_id}",
            ],
            text=True,
        ).strip()
        time.sleep(0.4)
        tty = subprocess.check_output(
            [
                "tmux",
                "-S",
                str(socket),
                "display-message",
                "-p",
                "-t",
                pane_id,
                "#{pane_tty}",
            ],
            text=True,
        ).strip()
        ps_out = subprocess.check_output(
            ["ps", "-t", tty.removeprefix("/dev/"), "-o", "stat=,comm="],
            text=True,
        )
        fg_comms = [
            line.split(None, 1)[1].strip()
            for line in ps_out.splitlines()
            if len(line.split(None, 1)) == 2 and "+" in line.split(None, 1)[0]
        ]
        py_comm = next(c for c in fg_comms if "python" in c)
        driver = TmuxPaneDriver(expected_commands=[py_comm], socket=str(socket))
        session = SessionRef("w", client="claude", pane=pane_id)

        # Ready while wrapped client is in foreground process group
        assert driver.ready(session).ready is True

        # Deliver an unspaced 95-char token that wraps mid-word at 80 columns
        long_payload = "wrapcheck-" + ("a" * 85)
        surface = PaneSurface(driver, name="claude-pane")
        outcome = surface.deliver(session, [_item(long_payload)])
        assert outcome.state == "delivered"
        deadline = time.time() + 5.0
        while (
            not out_file.exists()
            or long_payload not in out_file.read_text(encoding="utf-8")
        ) and time.time() < deadline:
            time.sleep(0.05)
        assert long_payload in out_file.read_text(encoding="utf-8")

        # After client exits back to bare sh, ready() must refuse
        time.sleep(0.3)
        after = driver.ready(session)
        assert after.ready is False
        assert "unexpected-pane-command" in (after.cause or "")
    finally:
        subprocess.run(["tmux", "-S", str(socket), "kill-server"], check=False)


def test_verify_staged_requires_exact_match_and_refuses_concurrent_human_typing():
    sent: list[list[str]] = []

    def runner(argv, _timeout):
        if "capture-pane" in argv:
            return subprocess.CompletedProcess(
                list(argv),
                0,
                stdout="──────────\n❯ line one plus human text\n──────────\n",
                stderr="",
            )
        sent.append(list(argv))
        return subprocess.CompletedProcess(list(argv), 0, stdout="", stderr="")

    driver = TmuxPaneDriver(
        expected_commands=["claude"],
        verify_timeout_s=0.05,
        runner=runner,
    )
    session = SessionRef("w", client="claude", pane="%5")
    assert driver.send(session, "line one") is False
    assert driver.last_send_cause == "pane-stage-unverified-foreign-draft-left"
    assert not any(cmd[-1] == "Enter" for cmd in sent)
    assert not any(cmd[-1] == "C-u" for cmd in sent)


@pytest.mark.skipif(shutil.which("tmux") is None, reason="tmux not installed")
def test_given_a_slow_redraw_when_delivering_then_waits_for_pane_output(
    tmp_path: Path, short_socket_dir: Path
):
    socket = short_socket_dir / "slow.sock"
    received = tmp_path / "received.txt"
    script = tmp_path / "slow.py"
    script.write_text(
        "import os, pathlib, sys, time, tty\n"
        "tty.setraw(0)\n"
        "frame = '\\033[H\\033[2J' + '─' * 20 + '\\r\\n❯ {}\\r\\n' + '─' * 20 + '\\r\\n'\n"
        "os.write(1, frame.format('').encode())\n"
        "typed = b''\n"
        "while not typed.endswith(b'\\r'):\n"
        "    typed += os.read(0, 4096)\n"
        "    if not typed.endswith(b'\\r'):\n"
        "        time.sleep(0.4)\n"
        "        os.write(1, frame.format(typed.decode()).encode())\n"
        f"part = pathlib.Path({str(received) + '.part'!r})\n"
        "part.write_bytes(typed)\n"
        f"part.rename({str(received)!r})\n"
        "time.sleep(30)\n",
        encoding="utf-8",
    )
    try:
        pane = _start_fake_pane(socket, script, "slow")
        time.sleep(0.3)
        driver = TmuxPaneDriver(
            expected_commands=[_pane_command(socket, pane)],
            socket=str(socket),
            verify_timeout_s=30.0,
        )
        started = time.monotonic()
        outcome = PaneSurface(driver).deliver(
            SessionRef("w", client="claude", pane=pane), [_item("slow-nonce")]
        )
        assert outcome.state == "delivered", outcome.cause
        # Woken by the redraw, not by the verify timeout running out.
        assert time.monotonic() - started < 10
        deadline = time.time() + 5.0
        while not received.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert b"slow-nonce" in received.read_bytes()
        clients = subprocess.check_output(
            ["tmux", "-S", str(socket), "list-clients"], text=True
        )
        assert clients == ""
    finally:
        subprocess.run(["tmux", "-S", str(socket), "kill-server"], check=False)
