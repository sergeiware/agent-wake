"""The receiver: hands this host's waiting messages to their sessions.

Every round asks the same question, "which messages for this host are waiting?", so a
start, a reconnect and an ordinary bell take the same path. What was tried and when is in
the rows, so a receiver that is killed goes on where it stopped.
"""

from __future__ import annotations

import sys
import time
from dataclasses import replace
from datetime import UTC, datetime

from ..liveness import exit_handle
from ..sources.watch import WatchUnavailable, native_watch
from ..waiting import wait_readable
from .doors import Door, Look, Sent, State, same_process
from .sessions import Records, Session, running
from .store import Message, Unavailable

#: Seconds after a hand-over at which the conversation is read; then once a minute.
LOOKS = (1, 2, 5, 15, 60)
#: Seconds between attempts while a session refuses.
REFUSALS = (5, 15, 60, 300)
#: Seconds before a message that vanished is given again, by attempts. The growth limits the
#: copies when a client's new release records messages in a way that ``look`` cannot read.
VANISHED = (60, 300, 1500, 3600)
#: How many messages a session may have without showing them: what can be lost with it.
UNDER_WAY = 5
RECONNECT_MAX_S = 30
HEARTBEAT_S = 5 * 60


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
        #: Messages that something inside their session turned away.
        self.blocked = set()
        self.broken = {}
        self.exits = {}

    def round(self) -> float | None:
        """Serve what is due. Returns the seconds until something is, or None."""
        records = self.records.read()
        for name, reason in self.records.broken.items():
            if self.broken.get(name) != reason:
                log(f"session {name} is left out, its record is wrong: {reason}")
        self.broken = self.records.broken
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
        self.blocked &= waiting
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

    def _set_aside(self, session: Session, message: Message) -> float:
        """Seconds for which the others pass a message that fails by its own fault."""
        if message.last_error is None or not same_process(session, message):
            return 0
        if message.id in self.blocked:
            waits = VANISHED
        elif message.attempts >= len(REFUSALS):
            waits = REFUSALS
        else:
            return 0
        return waits[min(message.attempts, len(waits)) - 1] - message.attempt_age

    def _look_again(self, held: list[Message], process):
        """Held back, not handed over: the next round must judge them afresh."""
        for message in held:
            self.looked.pop((message.id, process), None)

    def _serve(self, session: Session, messages: list[Message]) -> list[float]:
        door = self.doors.get(session.client)
        process = session.pid, session.pid_started
        failures, retry_at = self.refusals.get(process, (0, 0))
        due, ready, under_way = [], [], 0
        for message in messages:
            if (aside := self._set_aside(session, message)) > 0:
                due.append(aside)
                continue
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
            self._look_again(ready, process)
            return [*due, retry_at - self.clock()]
        doubted = False
        while ready and under_way < UNDER_WAY:
            if door and (pause := door.pause(session)) > 0:
                due.append(pause)
                self._look_again(ready, process)
                break
            message = ready.pop(0)
            if message.last_error is not None and door:
                if self._look(door, session, message) is State.SEEN:
                    continue
            if not self.store.attempt(message.id):
                continue
            self.blocked.discard(message.id)
            sent = self._hand_over(door, session, message)
            if sent.error:
                log(f"{message.id} for {session.name}: {sent.error}")
            if not sent.taken:
                self.store.refused(message.id, sent.error or "refused")
                if message.attempts + 1 >= len(REFUSALS) and not doubted:
                    # Is it the message or the session? The least tried one can tell.
                    doubted = True
                    due.append(REFUSALS[-1])
                    ready.sort(key=lambda one: one.attempts)
                    continue
                # This ends the session's turn, so it costs the others few door calls.
                wait = REFUSALS[min(failures, len(REFUSALS) - 1)]
                self.refusals[process] = failures + 1, self.clock() + wait
                return [*due, wait]
            self.refusals.pop(process, None)
            doubted = False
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
        elif look.blocked:
            log(f"{message.id} for {session.name}: {look.blocked}")
            self.blocked.add(message.id)
            self.store.refused(message.id, look.blocked)
        elif look.busy != (message.queued_at is not None):
            self.store.queued(message.id, look.busy)
        return look.state


def serve(connect, records: Records, doors: dict[str, Door]):
    """Receive until killed. ``connect()`` opens a store; a lost one is opened again."""
    delay = 1
    while True:
        try:
            with connect() as store:
                # Listen and watch before the first read, so nothing falls between them.
                store.listen()
                heartbeat_at = time.monotonic() + HEARTBEAT_S
                records.read()
                watch = native_watch(records.folder, entry_changes=True)
                receiver = Receiver(store, records, doors)
                try:
                    log(f"receiving for {store.host}")
                    while True:
                        wait = receiver.round()
                        now = time.monotonic()
                        if now >= heartbeat_at:
                            store.heartbeat()
                            heartbeat_at = now + HEARTBEAT_S
                        idle = heartbeat_at - now
                        wait = idle if wait is None else min(wait, idle)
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
