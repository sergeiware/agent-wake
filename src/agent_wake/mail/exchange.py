"""The exchange with another group of hosts, whose database this one cannot reach.

One exchanger per group. It acts for each far host under that host's database login: it
takes the waiting mail for it, stores the mail that comes from it, and records what the
other side reports. What has been sent is what our own branch holds, so there is no other
record of it, and a push that fails leaves everything waiting.
"""

from __future__ import annotations

import json
import re
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from .. import __version__
from ..waiting import wait_readable
from . import content_check
from .git_door import GitDoor, GitFailed
from .sessions import CLIENT, state_folder
from .store import (
    NAME,
    NO_SUCH_SESSION,
    RECEIVER,
    Message,
    PostgresStore,
    Refused,
    Unavailable,
)

PROGRAM = "agent-wake-exchange"
HOST = re.compile(r"[a-z0-9][a-z0-9-]{0,56}\Z")
HOURLY = timedelta(hours=1)
#: Days a day folder stays in the branch of the group that wrote it.
KEEP_DAYS = 30
#: Above this many of our commits in 24 hours, only messages and acks are still written.
BUSY_COMMITS = 150
ACKS_PER_SWEEP = 100
RESULT_CHARS = 8000
WITHHELD = "the result was withheld by the content check"
#: Never started: the other group does not say when its sessions began.
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
#: A sign of life counts as one only when its time is this close to now.
ALIVE_AGE = timedelta(hours=2)
ALIVE_AHEAD = timedelta(minutes=5)
MESSAGE_PATH = re.compile(r"messages/\d{4}-\d\d-\d\d/([0-9a-f-]{36})\.json\Z")
ACK_PATH = re.compile(r"acks/\d{4}-\d\d-\d\d/[0-9TZ.]{1,40}\.json\Z")
DAY_PATH = re.compile(r"(?:messages|acks)/(\d{4}-\d\d-\d\d)/")
STATE_PATH = "state.json"
MESSAGE_BYTES, ACK_BYTES, STATE_BYTES = 512 * 1024, 8 * 1024 * 1024, 1024 * 1024


def log(text: str):
    print(f"agent-wake: exchange: {text}", file=sys.stderr, flush=True)


# What may cross: the kinds, and for each exactly these fields.


def _text(value):
    if not isinstance(value, str) or "\0" in value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _match(pattern):
    return lambda value: isinstance(value, str) and bool(pattern.match(value))


def _uuid(value):
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except ValueError:
        return False


def _time(value):
    try:
        return datetime.fromisoformat(value).tzinfo is not None
    except (TypeError, ValueError):
        return False


def _address(value):
    if not isinstance(value, str):
        return False
    name, at, host = value.partition("@")
    return bool(at and NAME.match(name) and HOST.match(host))


def _optional(rule):
    return lambda value: value is None or rule(value)


ALLOWED = {
    "message": {
        "id": _uuid,
        "from": _address,
        "to": _address,
        "subject": _text,
        "body": _text,
        "reply_to": _optional(_uuid),
        "work": lambda value: isinstance(value, bool),
        "created": _time,
    },
    "ack": {
        "id": _uuid,
        "delivered": _optional(_time),
        "finished": _optional(_time),
        "result": _optional(_text),
    },
    "sessions": {
        "host": _match(HOST),
        "name": _match(NAME),
        "client": _match(CLIENT),
        "state": lambda value: value in ("up", "down"),
    },
    "alive": {"time": _time, "version": _text},
}


def allowed(kind: str, item) -> dict:
    """``item``, if its kind is listed and it has exactly that kind's fields."""
    fields = ALLOWED.get(kind)
    if fields is None:
        raise Refused(f"the kind {kind!r} does not cross")
    if not isinstance(item, dict):
        raise Refused(f"a {kind} is not an object")
    if unlisted := set(item) - set(fields):
        raise Refused(f"a {kind} has no field {sorted(unlisted)[0]!r}")
    for name, rule in fields.items():
        if name not in item or not rule(item[name]):
            raise Refused(f"the {name!r} of a {kind} is missing or wrong")
    return item


def message_item(message: Message, from_host: str, created: datetime) -> dict:
    return {
        "id": str(message.id),
        "from": f"{message.from_name}@{from_host}",
        "to": f"{message.to_name}@{message.to_host}",
        "subject": message.subject,
        "body": message.body,
        "reply_to": str(message.reply_to) if message.reply_to else None,
        "work": message.is_work,
        "created": created.isoformat(),
    }


# Config


@dataclass(frozen=True)
class Config:
    far_group: str
    far_hosts: tuple[str, ...]
    check: tuple[str, ...]
    check_timeout_s: float
    group: str | None
    repository: str | None
    logins: dict
    sweep_s: float
    look_s: float
    urgent_gap_s: float

    def judge(self, entries: list) -> list:
        """For each ``(kind, item, sender, to)``: None, or why it may not cross.

        The allowed list first; what passes it goes to the content check in one batch.
        """
        verdicts, asked = [], []
        for kind, item, sender, to in entries:
            try:
                allowed(kind, item)
            except Refused as exc:
                verdicts.append(content_check.Refusal(str(exc)))
            else:
                asked.append({"kind": kind, "from": sender, "to": to, "item": item})
                verdicts.append(None)
        answers = iter(content_check.judge(self.check, asked, self.check_timeout_s))
        return [verdict or next(answers) for verdict in verdicts]


def configure(settings: dict) -> Config | None:
    """The ``[exchange]`` table, or None when it names no far group: the exchange is off."""
    table = settings.get("exchange", {})
    if not isinstance(table, dict):
        raise Refused("the exchange setting is not a table")
    if not table.get("far_group"):
        return None
    defaults = {
        "far_group": None,
        "far_hosts": [],
        "check": [],
        "check_timeout_s": content_check.TIMEOUT_S,
        "group": None,
        "repository": None,
        "logins": {},
        "sweep_s": 15 * 60,
        "look_s": 5 * 60,
        "urgent_gap_s": 60,
    }
    if unknown := set(table) - set(defaults):
        raise Refused(f"unknown exchange keys: {', '.join(sorted(unknown))}")
    given = {**defaults, **table}

    def require(ok, name):
        if not ok:
            raise Refused(f"the exchange setting {name!r} is wrong")

    for name in ("far_group", "group"):
        require(given[name] is None or _match(HOST)(given[name]), name)
    require(given["group"] != given["far_group"], "group")
    hosts = given["far_hosts"]
    require(isinstance(hosts, list) and all(map(_match(HOST), hosts)), "far_hosts")
    check = given["check"]
    require(isinstance(check, list) and all(map(_text, check)), "check")
    repository = given["repository"]
    require(repository is None or _text(repository), "repository")
    logins = given["logins"]
    require(isinstance(logins, dict) and all(map(_text, logins.values())), "logins")
    for name in ("check_timeout_s", "sweep_s", "look_s", "urgent_gap_s"):
        value = given[name]
        require(type(value) in (int, float) and 0 < value < 86400 * 7, name)
    given["far_hosts"] = tuple(sorted({*hosts, *logins}))
    given["check"] = tuple(check)
    require(given["far_hosts"], "far_hosts")
    return Config(**given)


# The sweep


class Exchange:
    """One group's exchanger. ``open`` waits until no other copy runs."""

    def __init__(self, config: Config, own, far: dict, *, now=None):
        self.config, self.own, self.far = config, own, far
        self.now = now or (lambda: datetime.now(UTC))
        #: Final answers on acks, so that one that may never go is judged once.
        self._never = {}
        folder = state_folder() / "exchange" / f"{config.group}-{config.far_group}.git"
        self.door = GitDoor(folder, config.repository, config.group, config.far_group)

    @classmethod
    def open(cls, config: Config | None, database: str, *, now=None) -> Exchange:
        if config is None:
            raise Refused("the exchange is off: the config names no far group")
        if not (config.group and config.repository and config.logins):
            raise Refused("the exchanger needs group, repository and logins")
        if set(config.logins) != set(config.far_hosts):
            raise Refused("the exchanger needs one login for every far host")
        own = PostgresStore.connect(database, program=PROGRAM)
        far = {}
        try:
            if own.host in config.far_hosts:
                raise Refused(f"{own.host} is this host, so it is not a far host")
            own.claim_exchange(config.far_group)
            for host, login in sorted(config.logins.items()):
                # A far host counts as received for while its exchanger is connected.
                far[host] = PostgresStore.connect(login, program=RECEIVER)
                far[host].own_activity = False
                if far[host].host != host:
                    raise Refused(f"the login for {host} belongs to {far[host].host}")
            exchange = cls(config, own, far, now=now)
            exchange.door.prepare()
            return exchange
        except BaseException:
            for store in (own, *far.values()):
                store.connection.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        for store in (self.own, *self.far.values()):
            store.connection.close()

    def moved(self) -> bool:
        """Whether the other branch holds something that was not taken in."""
        tip = self.door.far_tip()
        return tip is not None and tip != self.door.processed()

    def sweep(self):
        self.own.ping()
        own_tip, far_tip = self.door.fetch()
        ours = self.door.files(own_tip)
        acks_sent, state = self._already_sent(ours)
        refused = self._take_in(far_tip)
        writes = {}
        messages = self._outgoing_messages(ours, writes)
        acks, held_back = self._outgoing_acks(acks_sent, refused, writes)
        self._outgoing_state(own_tip, state, writes)
        oldest = (self.now() - timedelta(days=KEEP_DAYS)).date().isoformat()
        old = [
            path
            for path in ours
            if (day := DAY_PATH.match(path)) and day.group(1) < oldest
        ]
        if writes or old:
            self.door.push(
                own_tip, writes, old, f"exchange: {messages} messages, {acks} acks"
            )
        # Only now: an ack for mail refused on arrival exists nowhere but in this sweep.
        if far_tip and not held_back:
            self.door.mark_processed(far_tip)

    def _already_sent(self, ours):
        """The acks and the state that our own branch already holds."""
        wanted = {
            path: entry.sha
            for path, entry in ours.items()
            if path == STATE_PATH or ACK_PATH.match(path)
        }
        blobs = self.door.blobs(wanted.values())
        acks, state = {}, {}
        for path, sha in sorted(wanted.items()):
            document = json.loads(blobs[sha])
            if path == STATE_PATH:
                state = document
            else:
                acks.update({one["id"]: one for one in document["acks"]})
        return acks, state

    # Taking in

    def _take_in(self, far_tip) -> list:
        """Everything new on the other branch; the acks owed for mail refused on arrival."""
        now, before = (
            self.door.files(far_tip),
            self.door.files(self.door.processed()),
        )
        new = {path: e for path, e in now.items() if before.get(path) != e}
        usable = {}
        for path, entry in sorted(new.items()):
            if path == STATE_PATH:
                limit = STATE_BYTES
            elif ACK_PATH.match(path):
                limit = ACK_BYTES
            elif MESSAGE_PATH.match(path):
                limit = MESSAGE_BYTES
            else:
                log(f"skipped {path!r}: not a file of the exchange")
                continue
            if (entry.mode, entry.kind) != ("100644", "blob") or entry.size > limit:
                log(f"skipped {path!r}: not an ordinary file within {limit} bytes")
                continue
            usable[path] = entry.sha
        blobs = self.door.blobs(usable.values())
        refused = []
        # State first: mail for a session needs the session's row.
        for path in sorted(usable, key=lambda one: (one != STATE_PATH, one)):
            try:
                document = json.loads(blobs[usable[path]])
                if path == STATE_PATH:
                    self._take_state(document)
                elif ack := ACK_PATH.match(path):
                    self._take_acks(document)
                else:
                    ack = self._take_message(document, MESSAGE_PATH.match(path)[1])
                    refused.extend(ack)
            except Unavailable:
                raise
            except (
                AttributeError,
                KeyError,
                RecursionError,
                Refused,
                TypeError,
                ValueError,
            ) as exc:
                log(f"skipped {path!r}: {str(exc)[:200]!r}")
        return refused

    def _far_host(self, address: str):
        name, _, host = address.partition("@")
        if host not in self.far:
            raise Refused(f"{address} is not on a host of the other group")
        return name, host

    def _take_message(self, document, file_id) -> list:
        item = allowed("message", document)
        if item["id"] != file_id:
            raise Refused("the id is not the file's name")
        from_name, from_host = self._far_host(item["from"])
        to_name, _, to_host = item["to"].partition("@")
        if to_host in self.far:
            raise Refused(f"{item['to']} is not a host of this group")
        message = Message(
            id=UUID(item["id"]),
            from_name=from_name,
            to_host=to_host,
            to_name=to_name,
            subject=item["subject"],
            body=item["body"],
            reply_to=UUID(item["reply_to"]) if item["reply_to"] else None,
            is_work=item["work"],
        )
        try:
            self.far[from_host].send([message])
        except Refused as exc:
            cause = getattr(exc.__cause__, "diag", None)
            # No such session, or the check_violation that a retired one raises.
            gone = cause and (
                cause.constraint_name == NO_SUCH_SESSION
                or (cause.sqlstate, cause.constraint_name) == ("23514", None)
            )
            if not gone:
                raise
            log(f"{item['id']} for {item['to']} is refused: {exc}")
            ack = {
                "id": item["id"],
                "delivered": None,
                "finished": self.now().isoformat(),
                "result": f"refused on arrival: {exc}",
            }
            return [(ack, item["to"], item["from"])]
        return []

    def _take_acks(self, document):
        for one in document["acks"]:
            try:
                ack = allowed("ack", one)
                times = [
                    datetime.fromisoformat(ack[name]) if ack[name] else None
                    for name in ("delivered", "finished")
                ]
                # Only the login of the addressed host can mark the row.
                for store in self.far.values():
                    if store.acknowledge(UUID(ack["id"]), *times, ack["result"]):
                        break
            except Unavailable:
                raise
            except Refused as exc:
                log(f"skipped an ack: {str(exc)[:200]!r}")

    def _take_state(self, document):
        entries = {host: [] for host in self.far}
        for one in document.get("sessions", {}).get("list", []):
            try:
                entry = allowed("sessions", one)
                entries[entry["host"]].append(
                    (entry["name"], entry["client"], entry["state"], EPOCH)
                )
            except (Refused, KeyError) as exc:
                log(f"skipped a session: {str(exc)[:200]!r}")
        for host, sessions in entries.items():
            if "sessions" in document:
                self.far[host].publish(sessions)
        if "alive" in document:
            alive = allowed("alive", document["alive"])
            age = self.now() - datetime.fromisoformat(alive["time"])
            if -ALIVE_AHEAD <= age <= ALIVE_AGE:
                for store in self.far.values():
                    store.seen()

    # Sending

    def _outgoing_messages(self, ours, writes) -> int:
        sent = {m[1] for path in ours if (m := MESSAGE_PATH.match(path))}
        waiting = [
            (
                store,
                message,
                message_item(message, message.from_host, message.created_at),
            )
            for store in self.far.values()
            for message in store.waiting()
            if str(message.id) not in sent and message.from_host not in self.far
        ]
        verdicts = self.config.judge(
            [("message", item, item["from"], [item["to"]]) for *_, item in waiting]
        )
        day, count = self.now().date().isoformat(), 0
        for (store, message, item), refusal in zip(waiting, verdicts, strict=True):
            if refusal is None:
                writes[f"messages/{day}/{message.id}.json"] = _json(item)
                count += 1
                continue
            reason = f"not sent: {refusal.reason}"
            log(f"{message.id} is {reason}")
            store.refused(message.id, reason)
            if refusal.final:
                # It can never go, so the sender's row ends here, with the reason.
                store.finish(message.id, reason, delivered=False)
        return count

    def _outgoing_acks(self, sent, refused, writes) -> tuple[int, bool]:
        since = self.now() - timedelta(days=KEEP_DAYS - 1)
        owed_on_arrival = [entry for entry in refused if entry[0]["id"] not in sent]
        owed = list(owed_on_arrival)
        for store in self.far.values():
            for row in store.reported(list(self.far), since):
                ack = {
                    "id": str(row.id),
                    "delivered": row.delivered_at and row.delivered_at.isoformat(),
                    "finished": row.finished_at and row.finished_at.isoformat(),
                    "result": row.result and row.result[:RESULT_CHARS],
                }
                earlier = sent.get(ack["id"], {})
                if all(earlier.get(k) == ack[k] for k in ("delivered", "finished")):
                    continue
                recipient = f"{row.to_name}@{row.to_host}"
                owed.append((ack, recipient, f"{row.from_name}@{row.from_host}"))
        # A refusal on arrival is owed by this sweep alone, so the limit never cuts one.
        # The limit counts what passes: acks that may never go do not take its places.
        on_arrival = len(owed_on_arrival)
        limit = max(ACKS_PER_SWEEP, on_arrival)
        passed, held_back = [], False
        for start in range(0, len(owed), ACKS_PER_SWEEP):
            if len(passed) >= limit:
                break
            chunk = owed[start : start + ACKS_PER_SWEEP]
            for index, (ack, refusal) in enumerate(self._cleared(chunk), start):
                if refusal is None:
                    passed.append(ack)
                    continue
                log(f"the ack of {ack['id']} is not sent: {refusal.reason}")
                held_back |= index < on_arrival and not refusal.final
        passed = passed[:limit]
        if passed:
            now = self.now()
            path = f"acks/{now.date().isoformat()}/{now:%Y%m%dT%H%M%S.%fZ}.json"
            writes[path] = _json({"acks": passed})
        return len(passed), held_back

    def _cleared(self, owed) -> list:
        """For each ``(ack, sender, to)``: the ack as it may go, and None or why not."""
        verdicts = self._judge_acks(owed)
        # That it arrived still has to be told; a text that may never leave stays here.
        stripped = [
            index
            for index, (entry, refusal) in enumerate(zip(owed, verdicts, strict=True))
            if refusal and refusal.final and entry[0]["result"] is not None
        ]
        bare = self._judge_acks(
            [({**owed[i][0], "result": None}, *owed[i][1:]) for i in stripped]
        )
        acks = [ack for ack, *_ in owed]
        for index, refusal in zip(stripped, bare, strict=True):
            log(
                f"the result of {acks[index]['id']} is not sent: {verdicts[index].reason}"
            )
            acks[index] = {**acks[index], "result": WITHHELD}
            verdicts[index] = refusal
        return list(zip(acks, verdicts, strict=True))

    def _judge_acks(self, owed) -> list:
        entries = [("ack", ack, sender, [to]) for ack, sender, to in owed]
        keys = [json.dumps(entry, sort_keys=True) for entry in entries]
        asked = [
            (k, e) for k, e in zip(keys, entries, strict=True) if k not in self._never
        ]
        answers = dict(
            zip(
                (k for k, _ in asked),
                self.config.judge([e for _, e in asked]),
                strict=True,
            )
        )
        self._never.update({k: a for k, a in answers.items() if a and a.final})
        return [answers[k] if k in answers else self._never[k] for k in keys]

    def _outgoing_state(self, own_tip, state, writes):
        """The session list and the sign of life, each at most once an hour."""

        def due(part):
            written = state.get(part, {}).get("time")
            return not written or self.now() - datetime.fromisoformat(written) >= HOURLY

        if not (due("sessions") or due("alive")):
            return
        day_ago = time.time() - 86400
        if (commits := self.door.commits_since(own_tip, day_ago)) > BUSY_COMMITS:
            log(f"{commits} commits in 24 hours: no session list and no sign of life")
            return
        changed = {}
        if due("sessions"):
            listed = self._sessions_to_tell()
            if listed not in (None, state.get("sessions", {}).get("list")):
                changed["sessions"] = {"time": self.now().isoformat(), "list": listed}
        if due("alive"):
            alive = {"time": self.now().isoformat(), "version": __version__}
            sender = f"exchange@{self.own.host}"
            to = [f"exchange@{host}" for host in self.far]
            [refusal] = self.config.judge([("alive", alive, sender, to)])
            if refusal:
                log(f"the sign of life is not sent: {refusal.reason}")
            else:
                changed["alive"] = alive
        if changed:
            writes[STATE_PATH] = _json({**state, **changed})

    def _sessions_to_tell(self) -> list[dict] | None:
        """The list to write, or None when the check could not judge every session."""
        to = [f"exchange@{host}" for host in self.far]
        entries = [
            {key: row[key] for key in ("host", "name", "client", "state")}
            for row in self.own.sessions()
            if row["host"] not in self.far and row["state"] != "retired"
        ]
        verdicts = self.config.judge(
            [("sessions", e, f"{e['name']}@{e['host']}", to) for e in entries]
        )
        listed = []
        for entry, refusal in zip(entries, verdicts, strict=True):
            if refusal is None:
                listed.append(entry)
                continue
            log(f"session {entry['name']} is not told: {refusal.reason}")
            if not refusal.final:
                return None
        return listed

    # The schedule

    def run(self):
        """Sweep on time, when the other branch moved and when an urgent message rings."""
        next_sweep = next_look = time.monotonic()
        urgent_at, urgent_last = None, float("-inf")
        while True:
            now = time.monotonic()
            urgent = urgent_at is not None and now >= urgent_at
            due = urgent or now >= next_sweep
            try:
                if not due and now >= next_look:
                    next_look = now + self.config.look_s
                    due = self.moved()
                if due:
                    if urgent:
                        urgent_at, urgent_last = None, now
                    next_sweep = now + self.config.sweep_s
                    next_look = now + self.config.look_s
                    self.sweep()
            except GitFailed as exc:
                log(str(exc))
            wake = min(next_sweep, next_look, urgent_at or next_sweep)
            self.own.wait_for_change((), max(0, wake - time.monotonic()))
            if self.own.rang() and urgent_at is None:
                gap_ends = urgent_last + self.config.urgent_gap_s
                urgent_at = max(time.monotonic(), gap_ends)


def _json(document) -> bytes:
    return json.dumps(document, ensure_ascii=False, indent=1).encode("utf-8")


def serve(config: Config | None, database: str):
    """Exchange until killed; a lost database is connected again."""
    delay = 1
    while True:
        try:
            with Exchange.open(config, database) as exchange:
                log(f"exchanging with {exchange.config.far_group}")
                delay = 1
                exchange.run()
        except (Unavailable, GitFailed) as exc:
            log(f"{exc}; trying again in {delay} s")
        wait_readable((), delay)
        delay = min(delay * 2, 30)
