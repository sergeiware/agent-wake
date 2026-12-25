"""The receiver: hands this host's waiting messages to their sessions.

Every round asks the same question, "which messages for this host are waiting?", so a
start, a reconnect and an ordinary bell take the same path. What was tried and when is in
the rows, so a receiver that is killed goes on where it stopped.
"""

from __future__ import annotations

import os
import sys
import time
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

from ..liveness import exit_handle
from ..sources.watch import WatchUnavailable, native_watch
from ..waiting import wait_readable
from .doors import Door, Look, Sent, State, same_process
from .sessions import Records, Session, running
from .store import Message, MailError, Unavailable

#: Seconds after a hand-over at which the conversation is read; then once a minute.
LOOKS = (1, 2, 5, 15, 60)
#: Seconds between attempts while a session refuses.
REFUSALS = (5, 15, 60, 300)
#: Seconds before a message that vanished is given again, by attempts. The growth limits the
#: copies when a client's new release records messages in a way that ``look`` cannot read.
VANISHED = (60, 300, 1500, 3600)
#: Claude Code drops what it is given beyond a burst, without saying so.
UNDER_WAY = 5
RECONNECT_MAX_S = 30


def next_look(age: float) -> float:
    return next((at for at in LOOKS if at > age), (age // 60 + 1) * 60)


def log(text: str):
    print(f"agent-wake: {text}", file=sys.stderr, flush=True)


class Receiver:
    """``store`` needs publish, waiting, attempt, refused, queued and delivered."""

    def __init__(
        self,
        store,
        records: Records,
        doors: dict[str, Door],
        *,
        clock=time.monotonic,
    ):
        self.store, self.records, self.doors = store, records, doors
        self.clock = clock
        #: Per message and process: its age when the conversation was last read.
        self.looked = {}
        #: Per process that refuses: how often, and when to try again.
        self.refusals = {}
        self.exits = {}

    def round(self) -> float | None:
        """Serve what is due. Returns the seconds until something is, or None."""
        records = self.records.read()
        # Watched before asked, so an exit between the two still ends the wait.
        self._watch_exits({one.pid for one in records})
        up = {one.name: one for one in records if running(one)}
        self._watch_exits({one.pid for one in up.values()})
        self.store.publish(
            [
                (
                    one.name,
                    one.client,
                    "up" if one.name in up else "down",
                    datetime.fromtimestamp(one.pid_started, UTC),
                )
                for one in records
            ]
        )
        mail = {}
        for message in self.store.waiting():
            mail.setdefault(message.to_name, []).append(message)
        waiting = {message.id for messages in mail.values() for message in messages}
        self.looked = {
            key: age for key, age in self.looked.items() if key[0] in waiting
        }
        due = [
            wait
            for name, messages in mail.items()
            if name in up
            for wait in self._serve(up[name], messages)
        ]
        return max(0, min(due)) if due else None

    def _watch_exits(self, pids):
        for pid in set(self.exits) - pids:
            self.exits.pop(pid).close()
        for pid in pids - set(self.exits):
            if handle := exit_handle(pid):
                self.exits[pid] = handle

    def close(self):
        self._watch_exits(set())

    def _serve(self, session: Session, messages: list[Message]) -> list[float]:
        door = self.doors.get(session.client)
        process = session.pid, session.pid_started
        failures, retry_at = self.refusals.get(process, (0, 0))
        due, ready, under_way = [], [], 0
        for message in messages:
            if not message.attempts or message.last_error is not None or door is None:
                ready.append(message)
                continue
            age, last = message.attempt_age, self.looked.get((message.id, process))
            if last is None or next_look(last) <= age:
                state = self._look(door, session, message)
                if state is State.SEEN:
                    continue
                self.looked[message.id, process] = age
                patience = VANISHED[min(message.attempts, len(VANISHED)) - 1]
                if state is State.ABSENT and (
                    age >= patience or not same_process(session, message)
                ):
                    ready.append(message)
                    continue
            under_way += 1
            due.append(next_look(age) - age)
        if ready and retry_at > self.clock():
            return [*due, retry_at - self.clock()]
        for message in ready:
            if under_way >= UNDER_WAY:
                break
            if message.last_error is not None and door:
                if self._look(door, session, message) is State.SEEN:
                    continue
            if not self.store.attempt(message.id):
                continue
            sent = self._hand_over(door, session, message)
            if sent.error:
                log(f"{message.id} for {session.name}: {sent.error}")
            if not sent.taken:
                # This ends the session's turn, so it costs the others one door call.
                self.store.refused(message.id, sent.error or "refused")
                wait = REFUSALS[min(failures, len(REFUSALS) - 1)]
                self.refusals[process] = failures + 1, self.clock() + wait
                return [*due, wait]
            self.refusals.pop(process, None)
            if sent.session_id:
                session = self.records.learn(session, sent.session_id)
            self.looked[message.id, process] = 0
            message = replace(
                message,
                attempts=message.attempts + 1,
                attempt_age=0.0,
                last_error=None,
                queued_at=None,
            )
            if self._look(door, session, message) is not State.SEEN:
                under_way += 1
                due.append(LOOKS[0])
        return due

    def _hand_over(self, door, session, message) -> Sent:
        if door is None:
            return Sent(False, f"no door is configured for client {session.client}")
        try:
            return door.send(session, message)
        except Exception as exc:  # noqa: BLE001 - one session's door must not stop the rest
            return Sent(False, f"the door failed: {exc!r}")

    def _look(self, door, session, message) -> State:
        """Read the conversation and note the result."""
        try:
            look = door.look(session, message)
        except Exception as exc:  # noqa: BLE001 - as above
            log(f"cannot read the conversation of {session.name}: {exc!r}")
            look = Look(State.QUEUED)  # Unknown, so never a reason to send again.
        if look.state is State.SEEN:
            self.store.delivered(message.id)
        elif look.busy != (message.queued_at is not None):
            self.store.queued(message.id, look.busy)
        return look.state


@contextmanager
def only_one(folder: Path):
    """Hold this user's receiver lock, which the kernel drops when the process ends."""
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)
    with open(folder / "receive.lock", "a+b") as lock:
        try:
            if os.name == "nt":
                import msvcrt

                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise MailError("another receiver is running on this host") from None
        yield


def serve(connect, records: Records, doors: dict[str, Door]):
    """Receive until killed. ``connect()`` opens a store; a lost one is opened again."""
    delay = 1
    while True:
        try:
            with connect() as store:
                # Listen and watch before the first read, so nothing falls between them.
                store.listen()
                records.read()
                watch = native_watch(records.folder, entry_changes=True)
                receiver = Receiver(store, records, doors)
                try:
                    log(f"receiving for {store.host}")
                    while True:
                        wait = receiver.round()
                        delay = 1
                        folder = watch.readable_handles()
                        ready = store.wait_for_change(
                            (*folder, *receiver.exits.values()), wait
                        )
                        if any(handle in folder for handle in ready):
                            watch.drain()
                finally:
                    receiver.close()
                    watch.close()
        except (Unavailable, WatchUnavailable) as exc:
            log(f"{exc}; trying again in {delay} s")
        wait_readable((), delay)
        delay = min(delay * 2, RECONNECT_MAX_S)
