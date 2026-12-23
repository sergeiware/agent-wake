"""Tests for the Antigravity (agy) client adapter and expiring receipt store."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

from agent_wake import cli
from agent_wake.clients.agy import (
    AgyAdapter,
    AgyCommandSurface,
    AgyPaneSurface,
    AgyReceiptStore,
)
from agent_wake.clients.tmux import TmuxPaneDriver
from agent_wake.targets import SessionRef


def _item(item_id: str = "m1", rev: str = "r1") -> dict:
    return {
        "source": "mail",
        "item_id": item_id,
        "revision": rev,
        "observed_at": "2026-01-01T00:00:00Z",
    }


def test_agy_adapter_detect_and_command_idempotency(tmp_path: Path):
    empty = AgyAdapter({}, tmp_path)
    info_none = empty.detect(SessionRef("worker", client="agy"))
    assert info_none.cause == "no-agy-surface"
    assert empty.surfaces(info_none) == ()

    calls_file = tmp_path / "calls.log"
    script = tmp_path / "deliver.py"
    script.write_text(
        f"open({str(calls_file)!r}, 'a', encoding='utf-8').write('1' + chr(10))\n"
        "print('sent-1')\n",
        encoding="utf-8",
    )
    adapter = AgyAdapter({"deliver_command": [sys.executable, str(script)]}, tmp_path)
    session = SessionRef("worker", session_id="sid-agy", client="agy", pane="%4")
    info = adapter.detect(session)
    assert info.capabilities == frozenset({"command", "pane"})
    surfaces = adapter.surfaces(info)
    assert [s.name for s in surfaces] == ["agy-command", "agy-pane"]

    first = surfaces[0].deliver(session, [_item("msg-1")])
    assert first.state == "delivered"
    assert first.ref == "sent-1"

    second = surfaces[0].deliver(session, [_item("msg-1")])
    assert second.state == "delivered"
    assert second.ref == "receipt-cached"
    assert calls_file.read_text(encoding="utf-8").splitlines() == ["1"]


def test_agy_receipt_store_expires_and_prunes_old_receipts(tmp_path: Path):
    now = [1000.0]
    store = AgyReceiptStore(tmp_path, ttl_seconds=60.0, clock=lambda: now[0])
    session = SessionRef("worker", session_id="sid-ttl", client="agy")
    items = [_item("m-ttl")]

    store.record_delivered(session, items)
    assert store.already_delivered(session, items) is True

    now[0] = 1070.0
    assert store.already_delivered(session, items) is False
    assert store.prune_expired() == 1
    assert list((tmp_path / "agy-wake-receipts").glob("*.json")) == []


def test_agy_pane_surface_records_receipt_and_skips_duplicate_send(tmp_path: Path):
    sends: list[list[str]] = []
    staged = [False]

    def runner(argv, _timeout):
        if "display-message" in argv:
            return subprocess.CompletedProcess(
                list(argv), 0, stdout="0\t0\tagy\n", stderr=""
            )
        if "capture-pane" in argv:
            if staged[0]:
                out = '──────────\n> Pending items for this session: - "mail": "m-dup"\n──────────\n'
            else:
                out = (
                    "──────────\n> Auto mode: edits (shift+tab to cycle)\n──────────\n"
                )
            return subprocess.CompletedProcess(list(argv), 0, stdout=out, stderr="")
        if "-l" in argv:
            staged[0] = True
        sends.append(list(argv))
        return subprocess.CompletedProcess(list(argv), 0, stdout="", stderr="")

    driver = TmuxPaneDriver(
        expected_commands=["agy"],
        client_kind="agy",
        verify_timeout_s=0.1,
        runner=runner,
    )
    receipts = AgyReceiptStore(tmp_path)
    surface = AgyPaneSurface(driver, receipts=receipts)
    session = SessionRef("worker", session_id="sid-2", client="agy", pane="%8")

    d1 = surface.deliver(session, [_item("m-dup")])
    assert d1.state == "delivered"
    assert len(sends) == 2

    d2 = surface.deliver(session, [_item("m-dup")])
    assert d2.state == "delivered"
    assert d2.ref == "receipt-cached"
    assert len(sends) == 2


def test_fallback_status_discovers_agy_entry_point(tmp_path: Path, capsys):
    cfg = tmp_path / "agent-wake.toml"
    cfg.write_text(
        '[fallback]\n[fallback.sessions.agy-worker]\nclient = "agy"\npane = "%2"\n',
        encoding="utf-8",
    )
    rc = cli.main(
        ["fallback", "status", "--root", str(tmp_path / "state"), "--config", str(cfg)]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    by_slug = {item["slug"]: item for item in payload["sessions"]}
    assert by_slug["agy-worker"]["surfaces"] == ["agy-pane"]


@pytest.mark.skipif(shutil.which("tmux") is None, reason="tmux not installed")
def test_agy_pane_surface_real_tmux_delivery(tmp_path: Path, short_socket_dir: Path):
    socket = short_socket_dir / "agy-wake-test.sock"
    out_file = tmp_path / "received.txt"
    script = tmp_path / "agy_fake.py"
    script.write_text(
        "import pathlib, sys\n"
        "print('──────────')\n"
        "print('> ', end='', flush=True)\n"
        "line = sys.stdin.readline()\n"
        f"pathlib.Path({str(out_file)!r}).write_text(line, encoding='utf-8')\n",
        encoding="utf-8",
    )
    subprocess.run(
        [
            "tmux",
            "-S",
            str(socket),
            "new-session",
            "-d",
            "-s",
            "agywake",
            sys.executable,
            str(script),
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
                "agywake:0.0",
                "#{pane_id}",
            ],
            text=True,
        ).strip()
        time.sleep(0.3)
        cmd_name = subprocess.check_output(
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
        adapter = AgyAdapter(
            {"tmux_socket": str(socket), "expected_commands": [cmd_name]}, tmp_path
        )
        session = SessionRef(
            "agy-worker", session_id="sid-real", client="agy", pane=pane_id
        )
        info = adapter.detect(session)
        surface = adapter.surfaces(info)[0]
        outcome = surface.deliver(session, [_item("agy-nonce-99")])
        assert outcome.state == "delivered"
        deadline = time.time() + 5.0
        while not out_file.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert out_file.exists()
        assert "agy-nonce-99" in out_file.read_text(encoding="utf-8")
    finally:
        subprocess.run(["tmux", "-S", str(socket), "kill-server"], check=False)


def test_agy_command_surface_delivers_standard_item_without_revision(
    tmp_path: Path,
) -> None:
    store = AgyReceiptStore(tmp_path)
    surface = AgyCommandSurface([sys.executable, "-c", "print('ok')"], receipts=store)
    session = SessionRef("worker", client="agy")
    item = {
        "schema": "agent-wake/item/1",
        "source": "git-inbox",
        "item_id": "msg-1",
        "created_at": None,
        "observed_at": "2026-12-23T01:00:00+00:00",
        "deadline": "2026-12-23T01:05:00+00:00",
    }
    first = surface.deliver(session, [item])
    assert first.state == "delivered"
    assert first.ref == "ok"
    second = surface.deliver(session, [item])
    assert second.state == "delivered"
    assert second.ref == "receipt-cached"
