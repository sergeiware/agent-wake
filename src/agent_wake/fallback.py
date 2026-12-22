"""Per-host fallback driven by readiness and deadlines derived from its journal."""

import errno
import json
import math
import os
import sys
import time
from collections.abc import Sequence
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, Protocol, TypedDict

from . import service
from .clients import Delivery
from .config import _read_toml
from .deadlines import _deadline_timeout
from .events import write_record
from .items import Item, _stamp, _timestamp, _validate
from .journal import Journal
from .sources.watch import native_watch
from .targets import SessionRef
from .waiting import wait_readable


@dataclass(frozen=True)
class ChannelRead:
    """A provider snapshot and its opaque, JSON-serializable continuation."""

    items: Sequence[Item]
    next_cursor: object
    state: Literal["ok", "unreadable", "skewed"] = "ok"
    cursor_gap: bool = False


class ChannelProvider(Protocol):
    name: str

    def pending(self, slug: str, cursor) -> ChannelRead: ...


class EventPathReader(Protocol):
    def state(
        self, slug: str
    ) -> Literal["healthy", "degraded", "faulted", "unknown"]: ...


class Pause(TypedDict):
    owner: str
    reason: str
    until: str


_STATES = {"healthy", "degraded", "faulted", "unknown"}
_GROUPS = ("clients", "channel_providers", "health_readers")
_SOURCE_RETRY_S = 30
_HEALTH_MAX_AGE_S = 300
_clock = time.time
_health_clock = time.time


def _read_json(path):
    return json.loads(path.read_bytes())


class FileEventPathReader:
    """Read the host's per-session event-path verdict."""

    def __init__(self, _config, root):
        self.root = root

    def expires_in(self, slug):
        path = Journal(self.root, slug).path.with_name("health.json")
        try:
            age = _health_clock() - path.stat().st_mtime
        except OSError:
            return 0
        return self._remaining(age)

    @staticmethod
    def _remaining(age):
        return max(0, _HEALTH_MAX_AGE_S - age) if age >= 0 else 0

    def state(self, slug):
        path = Journal(self.root, slug).path.with_name("health.json")
        try:
            with path.open("rb") as handle:
                record = json.load(handle)
                age = _health_clock() - os.fstat(handle.fileno()).st_mtime
            if record["schema"] == "agent-wake/health/1" and self._remaining(age) > 0:
                state = record["event_path"]["state"]
                if state in _STATES:
                    return state
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return "unknown"


@contextmanager
def _host_lock(root):
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(root / "fallback.lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in {errno.EACCES, errno.EAGAIN}:
                raise
            yield False
        else:
            yield True
    finally:
        # Keep the rendezvous inode in place, including after a crash.
        os.close(fd)


def _table(value, name):
    if not isinstance(value, dict):
        raise ValueError(f"invalid fallback.{name}")
    return value


def _parse_pause(table):
    if table is None:
        return None
    try:
        values = _table(table, "pause")
        if not all(
            isinstance(values[k], str) and values[k].strip()
            for k in ("owner", "reason")
        ):
            raise ValueError
        until = _timestamp(values["until"])
    except (KeyError, ValueError, OverflowError, OSError):
        raise ValueError(
            "invalid fallback.pause (requires owner, reason and until)"
        ) from None
    return Pause(owner=values["owner"], reason=values["reason"], until=_stamp(until))


def _read_settings(path):
    try:
        document = _read_toml(path)
    except (OSError, ValueError):
        raise ValueError("config-unreadable") from None
    table = _table(document.get("fallback", {}), "settings")
    queued_max_s = table.get("queued_max_s", 60)
    if (
        type(queued_max_s) not in {int, float}
        or not math.isfinite(queued_max_s)
        or queued_max_s <= 0
    ):
        raise ValueError("invalid fallback.queued_max_s")
    sessions = []
    for slug, entry in _table(table.get("sessions", {}), "sessions").items():
        entry = _table(entry, "sessions")
        client = entry.get("client")
        thread = entry.get("thread_id", "")
        pane = entry.get("pane", "")
        if (
            not isinstance(client, str)
            or not client
            or not isinstance(thread, str)
            or "\0" in thread
            or not isinstance(pane, str)
            or "\0" in pane
        ):
            raise ValueError(
                "invalid fallback.sessions (requires client and optional thread_id, pane)"
            )
        sessions.append(SessionRef(slug, session_id=thread, client=client, pane=pane))
    return table, sessions, queued_max_s, _parse_pause(table.get("pause"))


def _load(point, options, root):
    try:
        return point.load()(options, root)
    except Exception:
        raise ValueError(f"cannot load {point.group}:{point.name}") from None


def _ports(root, table, sessions, points, *, with_providers):
    reader = table.get("health_reader", "file")
    if not isinstance(reader, str) or reader not in points["health_readers"]:
        raise ValueError("unregistered fallback.health_reader")
    reader_options = _table(table.get("health_readers", {}), "health_readers")
    health = _load(
        points["health_readers"][reader],
        _table(reader_options.get(reader, {}), "health_readers"),
        root,
    )

    client_points = points["clients"]
    options = _table(table.get("clients", {}), "clients")
    adapters = {}

    def adapter(name):
        if name in client_points and name not in adapters:
            adapters[name] = _load(
                client_points[name], _table(options.get(name, {}), "clients"), root
            )
        return adapters.get(name)

    ladders = {}
    for session in sessions:
        primary = adapter(session.client)
        chain = [primary]
        extra = options.get(session.client, {}).get("next_adapter") if primary else None
        if extra is not None:
            if (
                not isinstance(extra, str)
                or extra not in client_points
                or extra == session.client
            ):
                raise ValueError("invalid fallback.clients next_adapter")
            chain.append(adapter(extra))
        ladders[session.slug] = chain

    providers = {}
    names = table.get("providers", [])
    if not isinstance(names, list) or any(
        not isinstance(name, str) or name not in points["channel_providers"]
        for name in names
    ):
        raise ValueError("invalid or unregistered fallback.providers")
    if with_providers:
        options = _table(table.get("channel_providers", {}), "channel_providers")
        for name in dict.fromkeys(names):
            providers[name] = _load(
                points["channel_providers"][name],
                _table(options.get(name, {}), "channel_providers"),
                root,
            )
    return health, ladders, providers


@dataclass
class _Work:
    item: Item | None = None
    terminal: bool = False
    queue: dict | None = None
    attempted: set[str] = field(default_factory=set)
    resume_after: str | None = None


class _Replay:
    def __init__(self, journal):
        self.journal = journal
        self.offset = 0
        self.active = False
        self.work = {}

    def refresh(self):
        rows, self.offset = self.journal._read_from(self.offset)
        for row in rows:
            event, detail = row["event"], row["detail"]
            if event in {"fallback-on", "fallback-off"}:
                self.active = event == "fallback-on"
            if not all(isinstance(detail.get(k), str) for k in ("source", "item_id")):
                continue
            key = detail["source"], detail["item_id"]
            work = self.work.setdefault(key, _Work())
            if event == "item-observed" and "item" in detail:
                work.item = detail["item"]
            elif event == "delivered" or (
                event == "rung-succeeded" and detail.get("result") == "delivered"
            ):
                work.terminal = True
            elif event == "rung-started" and detail.get("at_most_once"):
                work.attempted.add(detail["surface"])
                work.queue = row
            elif event == "queued" or (
                event == "rung-succeeded" and detail.get("result") == "queued"
            ):
                work.queue = row
            elif event == "queue-expired":
                work.queue = None
                work.resume_after = detail["surface"]
            elif event == "rung-failed" and detail.get("result") == "refused":
                if work.queue and work.queue["detail"]["surface"] == detail["surface"]:
                    work.queue = None
                if detail.get("cause") == "queue-command-unavailable":
                    work.attempted.discard(detail["surface"])
            elif (
                event == "rung-failed"
                and detail.get("result") == "unknown"
                and work.queue is None
            ):
                # External delivery might have happened. Never escalate an ambiguous send.
                work.terminal = True

    def record(self, event, now, **detail):
        self.journal.append(event, detail, at=_stamp(now))
        self.refresh()


def _surfaces(chain, session):
    if chain[0] is None:
        return (), "no-adapter"
    surfaces = []
    cause = None
    for adapter in chain:
        try:
            info = adapter.detect(session)
            surfaces.extend(tuple(adapter.surfaces(info)))
            cause = cause or info.cause
        except Exception:
            cause = cause or "adapter-unavailable"
    names = [surface.name for surface in surfaces]
    if len(names) != len(set(names)):
        raise ValueError("duplicate fallback surface name")
    return surfaces, cause or (None if surfaces else "no-surface")


class _Loop:
    def __init__(
        self,
        root,
        sessions,
        health,
        ladders,
        providers,
        queued_max_s,
        pause,
        *,
        providers_configured,
    ):
        self.root, self.sessions = root, sessions
        self.health, self.ladders, self.providers = health, ladders, providers
        self.providers_configured = providers_configured
        self.queued_max_s, self.pause = queued_max_s, pause
        self.pause_due = _timestamp(pause["until"]) if pause else None
        self.replays = {s.slug: _Replay(Journal(root, s.slug)) for s in sessions}
        self.next_due = None
        self.wait = wait_readable

    def paused(self, now):
        return self.pause_due is not None and now < self.pause_due

    def _arm(self, due):
        self.next_due = due if self.next_due is None else min(self.next_due, due)

    def status(self):
        now = _clock()
        rows = []
        for session in self.sessions:
            state, _ = self._health(session.slug)
            surfaces, cause = _surfaces(self.ladders[session.slug], session)
            if surfaces and not self.providers_configured:
                cause = "no-provider"
            rows.append(
                dict(
                    slug=session.slug,
                    event_path=state,
                    active=state != "healthy" and not self.paused(now),
                    coverage="covered"
                    if surfaces and self.providers_configured
                    else "uncovered",
                    cause=cause,
                    surfaces=[surface.name for surface in surfaces],
                )
            )
        return {"pause": self.pause if self.paused(now) else None, "sessions": rows}

    def _health(self, slug):
        try:
            state = self.health.state(slug)
            if state not in _STATES:
                return "unknown", None
            expiry = getattr(self.health, "expires_in", None)
            if state == "healthy" and expiry is not None:
                remaining = expiry(slug)
                if not math.isfinite(remaining):
                    raise ValueError("invalid health expiry")
                return state, max(0, remaining)
            return state, None
        except Exception:
            return "unknown", None

    def _observe(self, replay, session, surfaces, cause, now):
        cursors_path = replay.journal.path.with_name("fallback-cursors.json")
        try:
            cursors = _read_json(cursors_path)
            if not isinstance(cursors, dict):
                cursors = {}
        except (FileNotFoundError, ValueError, UnicodeDecodeError):
            cursors = {}
        updated = dict(cursors)
        for name, provider in self.providers.items():
            try:
                read = provider.pending(session.slug, cursors.get(name))
                state = (
                    read.state
                    if read.state in {"ok", "unreadable", "skewed"}
                    else "unreadable"
                )
                items = (
                    [_validate(item) for item in read.items] if state == "ok" else []
                )
                cursor = None if read.cursor_gap else read.next_cursor
                json.dumps(cursor, allow_nan=False)
            except Exception:
                state, items, cursor = "unreadable", [], None
            if state != "ok":
                replay.record("source-state", now, provider=name, state=state)
                # A transient failure may recover without a filesystem doorbell.
                self._arm(now + _SOURCE_RETRY_S)
                continue
            if read.cursor_gap:
                replay.record(
                    "source-state", now, provider=name, state="ok", cursor_gap=True
                )
                # Rescan from the reset cursor even if no new event arrives.
                self._arm(now + _SOURCE_RETRY_S)
            for item in items:
                key = item["source"], item["item_id"]
                work = replay.work.get(key)
                if work and (work.item is not None or work.terminal):
                    continue
                detail = dict(item=item, source=key[0], item_id=key[1])
                if not surfaces:
                    detail.update(result="no-surface", cause=cause)
                replay.record("item-observed", now, **detail)
            updated[name] = cursor
        # The journal durably holds observed items before the provider cursor advances.
        if updated != cursors:
            write_record(cursors_path, updated)

    def _deliver(self, replay, session, surfaces, key, work, now):
        detail = dict(source=key[0], item_id=key[1])
        if work.queue:
            queued = work.queue
            expiry = _timestamp(queued["at"]) + self.queued_max_s
            if expiry > now:
                self._arm(expiry)
                return
            replay.record(
                "queue-expired", now, **detail, surface=queued["detail"]["surface"]
            )
        if _timestamp(work.item["deadline"]) <= now:
            return
        if work.resume_after is not None:
            for index, surface in enumerate(surfaces):
                if surface.name == work.resume_after:
                    surfaces = surfaces[index + 1 :]
                    break
        for surface in surfaces:
            replay.refresh()
            if work.terminal:
                return
            if surface.name in work.attempted:
                continue
            rung = dict(detail, surface=surface.name)
            once = getattr(surface, "at_most_once", False)
            # A durable intent before the command survives process death. A missing
            # result receives the same grace as a queue acceptance, then advances.
            replay.record("rung-started", _clock(), **rung, at_most_once=once)
            if work.terminal:
                return
            try:
                result = surface.deliver(session, [work.item])
            except Exception:
                result = Delivery("unknown", cause="surface-error")
            self._result(replay, rung, result)
            if result.state != "refused":
                return

    def _result(self, replay, detail, result):
        now = _clock()
        if result.state in {"queued", "delivered"}:
            # Replay recognizes this receipt even if interrupted before the outcome line.
            replay.record("rung-succeeded", now, **detail, result=result.state)
            if result.state == "queued":
                replay.record("queued", now, **detail, ref=result.ref)
                self._arm(now + self.queued_max_s)
            else:
                replay.record("delivered", now, **detail)
        else:
            replay.record(
                "rung-failed", now, **detail, result=result.state, cause=result.cause
            )
            if (
                result.state == "unknown"
                and (work := replay.work[detail["source"], detail["item_id"]]).queue
            ):
                self._arm(_timestamp(work.queue["at"]) + self.queued_max_s)

    def round(self):
        now = _clock()
        paused = self.paused(now)
        self.next_due = None
        for session in self.sessions:
            state, remaining = self._health(session.slug)
            if remaining is not None:
                self._arm(now + remaining)
            replay = self.replays[session.slug]
            replay.refresh()
            active = state != "healthy" and not paused
            if paused and state != "healthy":
                self._arm(self.pause_due)
            if active != replay.active:
                replay.record(
                    "fallback-on" if active else "fallback-off", now, state=state
                )
            if not active:
                continue
            surfaces, cause = _surfaces(self.ladders[session.slug], session)
            self._observe(replay, session, surfaces, cause, now)
            for key, work in list(replay.work.items()):
                if work.item is not None and not work.terminal:
                    self._deliver(replay, session, surfaces, key, work, _clock())
            if self.providers:
                self._arm(_clock() + _SOURCE_RETRY_S)

    def step(self, watches):
        handles = {
            handle: watch for watch in watches for handle in watch.readable_handles()
        }
        timeout = _deadline_timeout(self.next_due, _clock())
        ready = self.wait(tuple(handles), timeout)
        changed = False
        for handle in ready:
            changed |= handles[handle].changed()
        if changed or (self.next_due is not None and self.next_due <= _clock()):
            self.round()

    def run(self, once):
        with ExitStack() as stack:
            watches = []
            if not once:
                watches.append(_WakeWatch(self.root / "fallback-notify"))
                stack.callback(watches[0].close)
                for replay in self.replays.values():
                    watch = _WakeWatch(replay.journal.path.parent, "health.json")
                    stack.callback(watch.close)
                    watches.append(watch)
            self.round()
            print(json.dumps(self.status(), sort_keys=True), flush=True)
            while watches:
                self.step(watches)


class _WakeWatch:
    def __init__(self, directory, filename=None):
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.watch = native_watch(directory, entry_changes=True)
        self.path = directory / filename if filename else None
        try:
            self.stamp = self._stamp()
        except BaseException:
            self.close()
            raise

    def _stamp(self):
        if self.path is not None:
            try:
                info = self.path.stat()
                if track := getattr(self.watch, "track", None):
                    track(self.path)
                return info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns
            except FileNotFoundError:
                pass
        return None

    def readable_handles(self):
        return self.watch.readable_handles()

    def changed(self):
        names = self.watch.drain()
        if self.path is None:
            return True
        if names is not None:
            return self.path.name in names
        stamp = self._stamp()
        changed, self.stamp = stamp != self.stamp, stamp
        return changed

    def close(self):
        self.watch.close()


def _add_parser(commands):
    parser = commands.add_parser("fallback", help="run or inspect per-host fallback")
    actions = parser.add_subparsers(
        dest="fallback_action", metavar="ACTION", required=True
    )
    for name, help_text in (
        ("run", "deliver pending items when event paths are unhealthy"),
        ("status", "show event-path health and delivery coverage"),
    ):
        action = actions.add_parser(name, help=help_text)
        action.add_argument(
            "--root", required=True, type=Path, help="wake state directory"
        )
        action.add_argument("--config", help="config file, else $AGENT_WAKE_CONFIG")
        if name == "run":
            action.add_argument(
                "--once", action="store_true", help="process one round and exit"
            )


def _run(args):
    try:
        running = args.fallback_action == "run"
        with _host_lock(args.root) if running else nullcontext(True) as acquired:
            if not acquired:
                return 0
            points = {key: service.registered(f"agent_wake.{key}") for key in _GROUPS}
            table, sessions, queued_max_s, pause = _read_settings(
                service.config_path(args.config)
            )
            health, ladders, providers = _ports(
                args.root, table, sessions, points, with_providers=running
            )
            loop = _Loop(
                args.root,
                sessions,
                health,
                ladders,
                providers,
                queued_max_s,
                pause,
                providers_configured=bool(table.get("providers", [])),
            )
            if running:
                loop.run(args.once)
            else:
                print(json.dumps(loop.status(), sort_keys=True))
    except (ValueError, service.RegistrationConflict) as exc:
        print(f"agent-wake: {exc}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(
            f"agent-wake: fallback state unavailable ({type(exc).__name__})",
            file=sys.stderr,
        )
        return 1
    except KeyboardInterrupt:
        pass
    return 0
