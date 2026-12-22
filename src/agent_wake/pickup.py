"""Idle-agent backlog pickup cadence, state reader, channel provider, and CLI."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

from .config import _read_toml
from .events import Event
from .fallback import ChannelRead
from .items import _stamp
from .targets import SessionTarget, safe_identity

DEFAULTS: dict[str, float] = {
    "first_after_seconds": 120.0,
    "repeat_minutes": 15.0,
    "backoff_cap_minutes": 60.0,
    "observe_every_seconds": 300.0,
    "read_timeout_seconds": 180.0,
}
DUE = "pickup-due"
OBSERVE = "pickup-observe"


def load_pickup_settings(config_path: Path | None = None) -> dict[str, float]:
    """Read pickup cadence and timeout settings; invalid values fall back to DEFAULTS."""
    data: dict[str, Any] = {}
    if config_path is not None:
        try:
            data = _read_toml(config_path)
        except (OSError, ValueError):
            data = {}
    found: dict[str, Any] = {}
    for section in ("nudge", "snapshot", "pickup"):
        part = data.get(section)
        if isinstance(part, Mapping):
            found.update(part)
    result: dict[str, float] = {}
    for key, default in DEFAULTS.items():
        value = found.get(key, default)
        valid = type(value) in (int, float) and value > 0
        result[key] = float(value) if valid else float(default)
    return result


def delay(deliveries: int, config: Mapping[str, float]) -> float:
    """Seconds before the next pickup prompt after ``deliveries`` prior prompts."""
    if deliveries <= 0:
        return float(config.get("first_after_seconds", DEFAULTS["first_after_seconds"]))
    repeat_min = float(config.get("repeat_minutes", DEFAULTS["repeat_minutes"]))
    cap_min = float(config.get("backoff_cap_minutes", DEFAULTS["backoff_cap_minutes"]))
    step = repeat_min * 60.0 * (2 ** (deliveries - 1))
    return min(step, cap_min * 60.0)


def unknown_reading(reason: str) -> dict[str, Any]:
    """Fail-closed reading returned when the backlog state command cannot be read."""
    return {
        "workable": {"state": "unknown", "count": 0, "top": None, "reasons": [reason]},
        "settled": {"state": "unknown", "items": [reason], "kinds": ["error"]},
        "gates": {"allowed": False, "reason": reason},
        "own_work": False,
        "pending_release": False,
        "next_action": None,
        "admitted": False,
    }


def read_pickup_state(
    slug: str,
    host: str,
    snapshot: str,
    *,
    state_command: Sequence[str],
    timeout_s: float = DEFAULTS["read_timeout_seconds"],
) -> dict[str, Any]:
    """Invoke ``state_command`` to inspect workable backlog for ``slug@host``."""
    if not state_command:
        return unknown_reading("pickup state_command not configured")
    argv = [
        *state_command,
        "--session",
        f"{slug}@{host}",
        "--snapshot",
        snapshot,
        "--json",
    ]
    try:
        completed = subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return unknown_reading(f"pickup reading timed out after {timeout_s:g}s")
    except (OSError, ValueError) as exc:
        return unknown_reading(f"pickup reading: {exc}")
    try:
        reading = json.loads(completed.stdout or "")
    except ValueError:
        reading = None
    if not isinstance(reading, dict) or not isinstance(reading.get("workable"), dict):
        return unknown_reading(
            f"pickup reading: exit {completed.returncode}: no reading printed"
        )
    return reading


def due_identity(record: Mapping[str, Any]) -> str | None:
    """Return the pending ``pickup-due`` event identity held by ``record``, if any."""
    deadlines = record.get("deadlines", [])
    for row in record.get("events", []):
        if row.get("source") == DUE:
            identity = Event.from_record(row).identity
            if identity in deadlines:
                return identity
    return None


class PickupObserver:
    """Dispatcher job emitting one ``pickup-observe`` event per live session per observation period."""

    name = "pickup-observer"
    child = None
    bound = None

    def __init__(
        self,
        dispatcher: Any,
        *,
        live: Callable[[], Sequence[Any]],
        config: Callable[[], Mapping[str, float]] = load_pickup_settings,
    ) -> None:
        self.dispatcher = dispatcher
        self.live = live
        self.config = config
        self.at = dispatcher.clock()

    def next_due(self):
        return self.at

    def readable_handles(self):
        return ()

    def close(self) -> None:
        pass

    def step(self, _ready, now: float) -> None:
        if self.at is None or now < self.at:
            return
        every = float(
            self.config().get(
                "observe_every_seconds", DEFAULTS["observe_every_seconds"]
            )
        )
        bucket = str(int(now // every))
        events = [
            Event(
                OBSERVE,
                f"{ref.slug}:{ref.session_id}",
                bucket,
                SessionTarget(ref.slug, ref.session_id),
                deadline=now,
                observed_at=now,
            )
            for ref in self.live()
            if ref.session_id
        ]
        if events:
            self.dispatcher.accept(events)
        self.at = now + every


class PickupChannelProvider:
    """Fallback channel provider that prompts idle sessions with ready backlog work."""

    name = "pickup"

    def __init__(
        self,
        config: Mapping[str, Any],
        _root: Path | None = None,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        raw_cmd = config.get("state_command")
        if raw_cmd is not None and (
            not isinstance(raw_cmd, list)
            or not raw_cmd
            or not all(
                isinstance(arg, str) and arg and "\0" not in arg for arg in raw_cmd
            )
        ):
            raise ValueError("invalid pickup state_command")
        self.state_command: tuple[str, ...] = tuple(raw_cmd) if raw_cmd else ()
        host = config.get("host", "local")
        if not isinstance(host, str) or not host:
            raise ValueError("invalid pickup host")
        self.host = host
        self.settings: dict[str, float] = {}
        for key, default in DEFAULTS.items():
            val = config.get(key, default)
            valid = type(val) in (int, float) and val > 0
            self.settings[key] = float(val) if valid else float(default)
        self._clock = clock

    def pending(self, slug: str, cursor: Any) -> ChannelRead:
        now = float(self._clock())
        state = dict(cursor) if isinstance(cursor, Mapping) else {}
        reading = read_pickup_state(
            slug,
            self.host,
            "fallback",
            state_command=self.state_command,
            timeout_s=self.settings["read_timeout_seconds"],
        )
        workable = reading.get("workable", {})
        admitted = (
            reading.get("admitted") is True and int(workable.get("count") or 0) > 0
        )
        episode_seq = int(state.get("episode_seq") or 0)
        if not admitted:
            return ChannelRead(
                items=(),
                next_cursor={
                    "deliveries": 0,
                    "next_due_at": None,
                    "episode": None,
                    "episode_seq": episode_seq,
                },
            )
        deliveries = int(state.get("deliveries") or 0)
        next_due = state.get("next_due_at")
        episode = state.get("episode")
        if next_due is None or not episode:
            episode_seq += 1
            episode = f"{int(now)}-{episode_seq}"
            next_due = now + delay(0, self.settings)
            return ChannelRead(
                items=(),
                next_cursor={
                    "deliveries": 0,
                    "next_due_at": next_due,
                    "episode": episode,
                    "episode_seq": episode_seq,
                },
            )
        if now < float(next_due):
            return ChannelRead(
                items=(),
                next_cursor={
                    "deliveries": deliveries,
                    "next_due_at": float(next_due),
                    "episode": episode,
                    "episode_seq": episode_seq,
                },
            )
        top = workable.get("top")
        top_id = (
            str(top.get("id"))
            if isinstance(top, Mapping) and top.get("id")
            else "ready"
        )
        new_deliveries = deliveries + 1
        item = {
            "source": "pickup",
            "item_id": f"pickup:{episode}:{top_id}:{new_deliveries}",
            "revision": str(new_deliveries),
            "observed_at": _stamp(now),
        }
        return ChannelRead(
            items=(item,),
            next_cursor={
                "deliveries": new_deliveries,
                "next_due_at": now + delay(new_deliveries, self.settings),
                "episode": episode,
                "episode_seq": episode_seq,
            },
        )


def add_parser(subparsers) -> None:
    pickup = subparsers.add_parser(
        "pickup", help="inspect ready backlog pickup state for an idle session"
    )
    actions = pickup.add_subparsers(dest="pickup_action", metavar="ACTION")
    check = actions.add_parser(
        "check", help="read pickup eligibility and backoff cadence for a session"
    )
    check.add_argument("--session", required=True, help="session slug")
    check.add_argument("--host", default="local", help="host name (default: local)")
    check.add_argument("--config", type=Path, default=None, help="optional TOML config")
    check.add_argument("--json", action="store_true", dest="as_json", help="print JSON")


def run(args) -> int:
    if args.pickup_action != "check":
        sys.stderr.write("agent-wake pickup: expected subcommand 'check'\n")
        return 2
    try:
        safe_identity(args.session)
    except ValueError:
        sys.stderr.write("agent-wake: invalid session slug\n")
        return 2
    cfg_data: dict[str, Any] = {}
    if args.config is not None:
        try:
            cfg_data = _read_toml(args.config)
        except (OSError, ValueError) as exc:
            sys.stderr.write(f"agent-wake pickup: cannot read config: {exc}\n")
            return 2
    section = cfg_data.get("pickup", {})
    raw_cmd = section.get("state_command") if isinstance(section, Mapping) else None
    settings = load_pickup_settings(args.config)
    reading = read_pickup_state(
        args.session,
        args.host,
        "cli",
        state_command=raw_cmd if isinstance(raw_cmd, list) else (),
        timeout_s=settings["read_timeout_seconds"],
    )
    payload = {
        "session": f"{args.session}@{args.host}",
        "settings": settings,
        "reading": reading,
    }
    if args.as_json:
        print(json.dumps(payload, sort_keys=True))
    else:
        admitted = reading.get("admitted") is True
        count = reading.get("workable", {}).get("count", 0)
        print(f"{args.session}@{args.host}: admitted={admitted} workable={count}")
    return 0
