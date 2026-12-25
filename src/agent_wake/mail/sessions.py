"""Session records: one small file per session, written by whatever launches it.

A record says which process a name belongs to. It has no "running" field: the session runs
while the process with that id and start time does, so a crash leaves nothing to clean up.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

from ..events import write_record
from ..liveness import process_start
from .store import NAME, Refused

CLIENT = re.compile(r"[a-z0-9-]{1,32}\Z")
#: A start time is read twice, from a clock that may have been set in between.
SAME_START_S = 10
PID_MAX = 2**31 - 1


@dataclass(frozen=True)
class Session:
    name: str
    client: str
    pid: int
    pid_started: float
    #: Some launchers do not know it. A door may learn it when it hands over a message.
    session_id: str | None = None
    pane: str | None = None


def state_folder(environ=None) -> Path:
    env = os.environ if environ is None else environ
    return Path(env.get("XDG_STATE_HOME") or Path.home() / ".local/state", "agent-wake")


def running(session: Session) -> bool:
    started = process_start(session.pid)
    return started is not None and abs(started - session.pid_started) <= SAME_START_S


class Records:
    def __init__(self, folder: Path | None = None):
        self.folder = Path(folder or state_folder() / "sessions")
        #: Why the last ``read`` left a record out, by name.
        self.broken = {}

    def _path(self, name):
        if not NAME.match(name):
            raise Refused(f"{name!r} is not a session name")
        return self.folder / f"{name}.json"

    def _load(self, name) -> Session:
        """The record. Everything that any later step relies on is checked here."""
        document = json.loads(self._path(name).read_text(encoding="utf-8"))
        session = replace(Session(**document), name=name)
        if not isinstance(session.client, str) or not CLIENT.match(session.client):
            raise ValueError(f"{session.client!r} is not a client name")
        if type(session.pid) is not int or not 0 < session.pid <= PID_MAX:
            raise ValueError(f"{session.pid!r} is not a process id")
        try:
            datetime.fromtimestamp(session.pid_started, UTC)
        except (ValueError, TypeError, OverflowError, OSError):
            raise ValueError(
                f"{session.pid_started!r} is not a start time in seconds"
            ) from None
        for text in (session.session_id, session.pane):
            if not isinstance(text, str | None):
                raise ValueError(f"{text!r} is not text")
        return session

    def get(self, name) -> Session | None:
        """The record, or None when there is none or it cannot be used."""
        path = self._path(name)
        self.broken.pop(name, None)
        try:
            return self._load(name)
        except FileNotFoundError:
            return None
        except (OSError, ValueError, TypeError) as exc:
            self.broken[name] = f"{path}: {exc}"
            return None

    def read(self) -> list[Session]:
        """Every record that can be used; ``broken`` tells of the others."""
        self.broken = {}
        self.folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        names = sorted(
            path.stem for path in self.folder.glob("*.json") if NAME.match(path.stem)
        )
        return [session for name in names if (session := self.get(name))]

    def up(self, name, client, pid, *, session_id=None, pane=None) -> Session:
        """Write the record. A second call for the same process changes only what it names."""
        path = self._path(name)
        if not CLIENT.match(client):
            raise Refused(f"{client!r} is not a client name")
        started = process_start(pid)
        if started is None:
            raise Refused(f"no process {pid} is running")
        session = Session(name, client, pid, started, session_id, pane)
        earlier = self.get(name)
        if earlier and earlier.pid == pid and running(earlier):
            session = replace(
                session,
                pid_started=earlier.pid_started,
                session_id=session_id or earlier.session_id,
                pane=pane or earlier.pane,
            )
        write_record(path, asdict(session))
        return session

    def learn(self, session: Session, session_id: str) -> Session:
        """Keep a session id that a door was told, if the record is still that process's."""
        known = replace(session, session_id=session_id)
        if known != session and self.get(session.name) == session:
            write_record(self._path(session.name), asdict(known))
        return known

    def remove(self, name) -> bool:
        path = self._path(name)
        existed = path.exists()
        path.unlink(missing_ok=True)
        return existed
