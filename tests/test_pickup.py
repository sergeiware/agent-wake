"""Tests for idle-agent backlog pickup cadence, provider, observer, and CLI."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from agent_wake import cli
from agent_wake.events import Event
from agent_wake.pickup import (
    DEFAULTS,
    DUE,
    OBSERVE,
    PickupChannelProvider,
    PickupObserver,
    delay,
    due_identity,
    load_pickup_settings,
    read_pickup_state,
)
from agent_wake.targets import SessionRef, SessionTarget


def test_delay_exponential_backoff_and_cap():
    cfg = {
        "first_after_seconds": 120.0,
        "repeat_minutes": 15.0,
        "backoff_cap_minutes": 60.0,
    }
    assert delay(0, cfg) == 120.0
    assert delay(1, cfg) == 900.0
    assert delay(2, cfg) == 1800.0
    assert delay(3, cfg) == 3600.0
    assert delay(4, cfg) == 3600.0


def test_load_pickup_settings_reads_toml_and_falls_back_on_invalid(tmp_path: Path):
    cfg = tmp_path / "pickup.toml"
    cfg.write_text(
        "[pickup]\n"
        "first_after_seconds = 45\n"
        "repeat_minutes = -5\n"
        "backoff_cap_minutes = 30\n",
        encoding="utf-8",
    )
    loaded = load_pickup_settings(cfg)
    assert loaded["first_after_seconds"] == 45.0
    assert loaded["repeat_minutes"] == DEFAULTS["repeat_minutes"]
    assert loaded["backoff_cap_minutes"] == 30.0


def test_read_pickup_state_fail_closed_and_valid_json(tmp_path: Path):
    empty = read_pickup_state("worker", "local", "cli", state_command=())
    assert empty["admitted"] is False

    bad = read_pickup_state(
        "worker", "local", "cli", state_command=[sys.executable, "-c", "print('not json')"]
    )
    assert bad["admitted"] is False

    script = tmp_path / "state.py"
    script.write_text(
        "import json\n"
        "print(json.dumps({'admitted': True, 'workable': {'state': 'ready', 'count': 2, 'top': {'id': 'TASK-1'}}}))\n",
        encoding="utf-8",
    )
    ok = read_pickup_state("worker", "local", "cli", state_command=[sys.executable, str(script)])
    assert ok["admitted"] is True
    assert ok["workable"]["count"] == 2


def test_pickup_channel_provider_backoff_and_reset(tmp_path: Path):
    mode = tmp_path / "mode.txt"
    mode.write_text("ready", encoding="utf-8")
    script = tmp_path / "state.py"
    script.write_text(
        "import json, pathlib\n"
        f"m = pathlib.Path({str(mode)!r}).read_text().strip()\n"
        "if m == 'ready':\n"
        "    print(json.dumps({'admitted': True, 'workable': {'count': 1, 'top': {'id': 'T-9'}}}))\n"
        "else:\n"
        "    print(json.dumps({'admitted': False, 'workable': {'count': 0, 'top': None}}))\n",
        encoding="utf-8",
    )
    now = [1000.0]
    provider = PickupChannelProvider(
        {
            "state_command": [sys.executable, str(script)],
            "first_after_seconds": 60,
            "repeat_minutes": 10,
            "backoff_cap_minutes": 30,
        },
        clock=lambda: now[0],
    )

    r0 = provider.pending("worker", None)
    assert r0.items == ()
    assert r0.next_cursor["next_due_at"] == 1060.0

    now[0] = 1050.0
    r1 = provider.pending("worker", r0.next_cursor)
    assert r1.items == ()

    now[0] = 1060.0
    r2 = provider.pending("worker", r1.next_cursor)
    assert len(r2.items) == 1
    assert r2.items[0]["source"] == "pickup"
    assert r2.items[0]["item_id"] == "pickup:1000-1:T-9:1"
    assert r2.next_cursor["deliveries"] == 1
    assert r2.next_cursor["next_due_at"] == 1060.0 + 600.0

    mode.write_text("empty", encoding="utf-8")
    now[0] = 2000.0
    r3 = provider.pending("worker", r2.next_cursor)
    assert r3.items == ()
    assert r3.next_cursor == {"deliveries": 0, "next_due_at": None, "episode": None, "episode_seq": 1}


def test_pickup_observer_and_due_identity():
    accepted = []

    class FakeDispatcher:
        def clock(self):
            return 300.0

        def accept(self, events):
            accepted.extend(events)

    obs = PickupObserver(
        FakeDispatcher(),
        live=lambda: [SessionRef("worker", session_id="sid-1")],
        config=lambda: {"observe_every_seconds": 300.0},
    )
    obs.step((), 300.0)
    assert len(accepted) == 1
    assert accepted[0].source == OBSERVE
    assert obs.next_due() == 600.0

    ev = Event(DUE, "worker", "1", SessionTarget("worker", "sid-1"))
    assert due_identity({"events": [ev.as_record()], "deadlines": [ev.identity]}) == ev.identity
    assert due_identity({"events": [ev.as_record()], "deadlines": []}) is None


def test_pickup_cli_check_json(tmp_path: Path, capsys):
    script = tmp_path / "state.py"
    script.write_text(
        "import json\n"
        "print(json.dumps({'admitted': True, 'workable': {'count': 3, 'top': {'id': 'B-1'}}}))\n",
        encoding="utf-8",
    )
    cfg = tmp_path / "agent-wake.toml"
    cfg.write_text(
        "[pickup]\n"
        f"state_command = [{json.dumps(sys.executable)}, {json.dumps(str(script))}]\n"
        "first_after_seconds = 30\n",
        encoding="utf-8",
    )
    rc = cli.main(["pickup", "check", "--session", "worker", "--config", str(cfg), "--json"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["session"] == "worker@local"
    assert out["settings"]["first_after_seconds"] == 30.0
    assert out["reading"]["admitted"] is True
    assert out["reading"]["workable"]["count"] == 3


def test_pickup_re_admitted_same_top_task_delivers_fresh_with_agy_receipts(tmp_path: Path):
    from agent_wake.clients.agy import AgyCommandSurface, AgyReceiptStore

    mode = tmp_path / "mode.txt"
    mode.write_text("ready", encoding="utf-8")
    state_script = tmp_path / "state.py"
    state_script.write_text(
        "import json, pathlib\n"
        f"m = pathlib.Path({str(mode)!r}).read_text().strip()\n"
        "if m == 'ready':\n"
        "    print(json.dumps({'admitted': True, 'workable': {'count': 1, 'top': {'id': 'SAME-TASK'}}}))\n"
        "else:\n"
        "    print(json.dumps({'admitted': False, 'workable': {'count': 0, 'top': None}}))\n",
        encoding="utf-8",
    )
    deliver_log = tmp_path / "deliver.log"
    deliver_script = tmp_path / "deliver.py"
    deliver_script.write_text(
        f"open({str(deliver_log)!r}, 'a', encoding='utf-8').write('delivered' + chr(10))\n"
        "print('ok')\n",
        encoding="utf-8",
    )
    now = [1000.0]
    provider = PickupChannelProvider(
        {"state_command": [sys.executable, str(state_script)], "first_after_seconds": 30},
        clock=lambda: now[0],
    )
    receipts = AgyReceiptStore(tmp_path, clock=lambda: now[0])
    surface = AgyCommandSurface([sys.executable, str(deliver_script)], receipts=receipts)
    session = SessionRef("worker", session_id="sid-agy", client="agy")

    # Episode 1: admitted -> fires at t=1030
    c = provider.pending("worker", None).next_cursor
    now[0] = 1030.0
    r1 = provider.pending("worker", c)
    assert len(r1.items) == 1
    d1 = surface.deliver(session, r1.items)
    assert d1.state == "delivered" and d1.ref == "ok"

    # Not admitted -> resets episode
    mode.write_text("busy", encoding="utf-8")
    now[0] = 1040.0
    c = provider.pending("worker", r1.next_cursor).next_cursor

    # Episode 2: re-admitted with the SAME top task -> unique identity, delivers again
    mode.write_text("ready", encoding="utf-8")
    now[0] = 1050.0
    c = provider.pending("worker", c).next_cursor
    now[0] = 1080.0
    r2 = provider.pending("worker", c)
    assert len(r2.items) == 1
    assert r2.items[0]["item_id"] != r1.items[0]["item_id"]
    d2 = surface.deliver(session, r2.items)
    assert d2.state == "delivered" and d2.ref == "ok"
    assert len(deliver_log.read_text(encoding="utf-8").splitlines()) == 2
