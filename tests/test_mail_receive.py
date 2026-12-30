"""The receiver: what it hands over, when, and how it survives a kill or a lost server."""

import os
import signal
import socket
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest
from mail_stand_ins import (
    Claude,
    age_attempts,
    command_environment,
    eventually,
)

from agent_wake.events import write_record
from agent_wake.liveness import _ps_start, exit_handle, process_start
from agent_wake.mail import doors, receive
from agent_wake.mail.doors import ClaudeDoor, Look, Sent, State
from agent_wake.mail.receive import Receiver, next_look, serve
from agent_wake.mail.store import (
    SERVER_LIMITS,
    Address,
    Message,
    PostgresStore,
    Unavailable,
)
from agent_wake.waiting import wait_readable

pytest.importorskip("psycopg")


class FakeDoor:
    """Takes every message unless told to refuse, and shows it unless told not to."""

    keeps_queue = False

    def __init__(self):
        self.sent, self.refuse, self.shows = [], set(), True
        #: The ids in each text; ``sent`` names each text by its first one.
        self.texts = []
        self.otherwise = Look(State.QUEUED)
        self.seen, self.learned = set(), None
        self.refuse_ids = set()

    def pause(self, _session):
        return 0

    def send(self, session, *messages):
        ids = [one.id for one in messages]
        self.sent.append((session.name, ids[0]))
        self.texts.append(ids)
        if session.name in self.refuse or self.refuse_ids.intersection(ids):
            return Sent(False, "no thanks")
        if self.shows:
            self.seen.update(ids)
        return Sent(True, session_id=self.learned)

    def look(self, _session, message):
        return Look(State.SEEN) if message.id in self.seen else self.otherwise

    def unseen(self):
        return {one for _, one in self.sent} - self.seen


class Clock:
    ahead = 0

    def __call__(self):
        return self.ahead


@pytest.fixture
def host(database, records, process):
    """Host b with a receiver that the test runs round by round."""

    class Host:
        door, clock = FakeDoor(), Clock()

        def __init__(self):
            self.database = database
            self.store = database.store("host-b")
            self.restart()

        def restart(self):
            self.receiver = Receiver(
                self.store, records, {"claude": self.door}, clock=self.clock
            )

        def session(self, name):
            child = process()
            records.up(name, "claude", child.pid)
            return child

        def send(self, *names, subject="s", body="b", work=False):
            rows = [
                Message(uuid4(), "bob", "host-b", name, subject, body, is_work=work)
                for name in names
            ]
            return [one.id for one in self.store.send(rows)]

        def round(self):
            return self.receiver.round()

        def state(self, name):
            query = "SELECT state FROM mail.sessions WHERE name = %s"
            [(state,)] = database.admin(query, name)
            return state

        def age(self, seconds):
            age_attempts(database, seconds)

        def delivered(self):
            rows = database.admin(
                "SELECT id FROM mail.messages WHERE delivered_at IS NOT NULL ORDER BY seq"
            )
            return [one for (one,) in rows]

    built = Host()
    yield built
    built.receiver.close()
    built.store.connection.close()


class Stopped(BaseException):
    pass


@contextmanager
def serving(cluster, records, door, before_first_read=lambda: None):
    """The real loop in a thread, on its own connections."""
    stores, stopping = [], threading.Event()

    def connect():
        if stopping.is_set():
            raise Stopped
        store = cluster.store("host-b")
        listen = store.listen

        def listen_then():
            listen()
            before_first_read()

        store.listen = listen_then
        stores.append(store)
        return store

    def run():
        with pytest.raises(Stopped):
            serve(connect, records, {"claude": door})

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stopping.set()
        for store in stores:
            if not store.connection.closed:
                with socket.socket(fileno=os.dup(store.connection.fileno())) as wire:
                    wire.shutdown(socket.SHUT_RDWR)
        thread.join(40)
        assert not thread.is_alive()


def test_given_mail_sent_between_listen_and_the_first_read_when_serving_then_delivered(
    host,
    records,
    database,
):
    host.session("bob")
    host.round()

    with serving(database, records, host.door, lambda: host.send("bob")):
        eventually(host.delivered)


def test_given_mail_sent_while_the_waiting_rows_are_read_when_waiting_then_no_bell_is_lost(
    host, monkeypatch
):
    host.session("bob")
    host.round()
    host.store.listen()
    read = host.store._rows

    def read_then_mail(*arguments):
        rows = read(*arguments)
        monkeypatch.setattr(host.store, "_rows", read)
        host.send("bob")  # On the same connection, so its bell comes with the answer.
        return rows

    monkeypatch.setattr(host.store, "_rows", read_then_mail)
    assert host.round() is None

    begin = time.monotonic()
    host.store.wait_for_change([], 10)

    assert time.monotonic() - begin < 5


def test_given_a_server_restart_when_mail_follows_then_the_same_receiver_delivers_it(
    host,
    records,
    database,
):
    host.session("bob")
    host.round()
    with serving(database, records, host.door):
        [first] = host.send("bob")
        eventually(lambda: host.delivered() == [first])

        database.stop()
        database.start()
        with database.store("host-b") as store:
            row = Message(uuid4(), "bob", "host-b", "bob", "s", "b")
            store.send([row])
            eventually(lambda: host.delivered() == [first, row.id])


def test_given_a_stopped_session_when_its_record_appears_then_its_mail_arrives(
    host,
    records,
    database,
):
    first = host.session("bob")
    host.round()
    with serving(database, records, host.door):
        [earlier] = host.send("bob")
        eventually(lambda: host.delivered() == [earlier])
        # The end of a process rings nothing, so the receiver watches for it.
        first.kill()
        first.wait()
        eventually(lambda: host.state("bob") == "down")
        [message] = host.send("bob")
        assert len(host.door.sent) == 1

        host.session("bob")

        eventually(lambda: host.delivered() == [earlier, message])


def test_given_a_reused_process_id_when_a_round_runs_then_it_is_not_the_session(
    host,
    records,
):
    host.session("bob")
    host.round()
    [message] = host.send("bob")
    session = records.get("bob")
    stale = {**vars(session), "pid_started": session.pid_started - 1000}
    write_record(records.folder / "bob.json", stale)
    host.round()

    assert host.door.sent == [] and host.state("bob") == "down"
    write_record(records.folder / "bob.json", vars(session))
    host.round()
    assert host.delivered() == [message]


@pytest.mark.parametrize(
    "wrong",
    [
        {"client": "Claude"},
        {"client": None},
        {"pid": 2**40},
        {"pid": -1},
        {"pid": "x"},
        {"pid_started": float("nan")},
        {"pid_started": 1_798_000_000_000},
        {"session_id": 5},
        {"more": 1},
        [],
    ],
    ids=str,
)
def test_given_a_record_that_is_wrong_when_a_round_runs_then_the_others_get_their_mail(
    host, records, capsys, wrong
):
    host.session("ann")
    host.session("bob")
    host.round()
    path = records.folder / "ann.json"
    write_record(path, {**vars(records.get("ann")), **wrong} if wrong else wrong)
    [_, message] = host.send("ann", "bob")

    host.round()
    host.round()

    assert host.delivered() == [message]
    assert host.state("ann") == "down"
    assert capsys.readouterr().err.count(str(path)) == 1


def test_given_a_reason_the_table_cannot_hold_when_refused_then_it_is_cleaned(host):
    host.session("ann")
    host.round()
    [message] = host.send("ann")

    host.store.refused(message, "a\0b\ud800")

    [row] = host.store.waiting()
    assert row.last_error == "ab?"


def test_given_a_receiver_is_connected_when_another_listens_then_it_must_wait(
    host, database
):
    host.store.listen()
    with database.store("host-b") as second, database.store("host-a") as elsewhere:
        with pytest.raises(Unavailable, match="another receiver is connected"):
            second.listen()
        elsewhere.listen()
        host.store.connection.close()
        eventually(lambda: listens(second))


def test_given_a_receiver_over_tcp_when_it_listens_then_the_server_notices_its_loss_soon(
    database,
):
    """With its defaults the server keeps the lock of a vanished host for hours."""
    dsn = database.dsn("login_c", "127.0.0.1")
    with PostgresStore.connect(dsn) as store:
        store.listen()
        for name, value in SERVER_LIMITS.items():
            query = "SELECT setting FROM pg_settings WHERE name = %s"
            if name == "tcp_user_timeout" and sys.platform == "darwin":
                value = "0"
            assert store.connection.execute(query, (name,)).fetchone() == (value,)


def listens(store):
    try:
        store.listen()
    except Unavailable:
        return False
    return True


def test_given_a_door_that_refuses_when_others_have_mail_then_it_costs_them_one_call(
    host,
):
    host.session("ann")
    host.session("bob")
    host.round()
    host.door.refuse = {"ann"}
    held = host.send(*["ann"] * 40)
    [other] = host.send("bob")

    wait = host.round()

    assert host.door.sent == [("ann", held[0]), ("bob", other)]
    assert host.delivered() == [other]
    # From the fourth time on, a second message shows whether the first is at fault.
    for expected, cost in ((5, 1), (15, 1), (60, 2), (300, 2), (300, 2)):
        assert wait == pytest.approx(expected, abs=1)
        calls = len(host.door.sent)
        host.round()
        assert len(host.door.sent) == calls, "the whole session waits, not one message"
        host.clock.ahead += expected
        host.age(expected)
        wait = host.round()
        assert len(host.door.sent) == calls + cost
    host.door.refuse, host.door.sent = set(), []
    host.clock.ahead += 300
    host.age(300)
    while len(host.delivered()) < 41:
        host.round()
    assert host.door.sent == [("ann", one) for one in held], "in order"


def test_given_messages_that_are_always_refused_when_others_wait_then_the_others_pass(
    host,
):
    host.session("ann")
    host.round()
    sent = host.send(*["ann"] * 9)
    bad = {sent[0], sent[1], sent[4]}
    host.door.refuse_ids = bad

    for _ in range(12):
        host.round()
        host.clock.ahead += 300
        host.age(300)

    assert host.delivered() == [one for one in sent if one not in bad]
    [late] = host.send("ann")
    calls = len(host.door.sent)
    host.age(-1000)  # The bad ones were just tried, so they cost nothing now.
    host.round()
    assert host.delivered()[-1] == late and len(host.door.sent) == calls + 1


def test_given_a_message_that_a_hook_blocks_when_others_wait_then_it_is_named_and_passed(
    host,
):
    host.session("ann")
    host.round()
    host.door.shows = False
    [blocked] = host.send("ann")
    host.round()
    host.door.otherwise = Look(State.ABSENT, blocked="a prompt hook blocked it: no")
    host.age(1)
    host.round()

    [row] = host.store.waiting()
    assert row.last_error == "a prompt hook blocked it: no"
    host.door.shows = True
    [other] = host.send("ann")
    host.round()
    assert host.door.sent == [("ann", blocked), ("ann", other)]
    host.age(60)
    host.round()
    assert host.door.sent[2:] == [("ann", blocked)] and len(host.delivered()) == 2


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="needs Unix sockets")
def test_given_sixty_messages_when_claude_limits_the_rate_then_none_is_dropped(
    host, tmp_path, short_socket_dir, monkeypatch
):
    monkeypatch.setattr(receive, "BATCH_MAX", 1)  # Sixty texts, not two.
    clock = Clock()
    door_time = SimpleNamespace(time=time.time, monotonic=clock)
    monkeypatch.setattr(doors, "time", door_time)
    claude = Claude(short_socket_dir, tmp_path / "claude", host.session("ann").pid)
    claude.clock = clock
    host.door = ClaudeDoor(claude.home)
    host.restart()
    host.round()
    messages = host.send(*["ann"] * 60)

    def second():
        host.round()
        eventually(lambda: len(claude.lines) == len(handed()))
        clock.ahead += 1
        host.age(1)

    def handed():
        return [one for one in host.store.waiting() if one.attempts] + host.delivered()

    second()
    assert len(claude.lines) == 1, "after a start the allowance is not known"
    clock.ahead += 100  # Now a full burst has built up, and then the receiver restarts.
    for _ in range(4):
        second()
    assert len(claude.lines) > 10
    host.door = ClaudeDoor(claude.home)
    host.restart()
    while len(host.delivered()) < 60:
        assert clock.ahead < 400
        second()
    claude.close()

    assert claude.dropped == []
    assert len(claude.lines) == 60 and host.delivered() == messages


def test_given_a_lost_message_when_the_door_pauses_then_it_goes_as_soon_as_allowed(
    host,
):
    host.session("ann")
    host.round()
    host.door.shows = False
    [lost] = host.send("ann")
    host.round()
    host.door.otherwise = Look(State.ABSENT)
    pauses = [1]
    host.door.pause = lambda _session: pauses.pop() if pauses else 0
    host.age(60)

    host.round()
    assert host.door.sent == [("ann", lost)]
    host.door.shows = True
    host.round()

    assert host.door.sent == [("ann", lost)] * 2


def test_given_forty_messages_when_a_session_shows_none_then_five_are_under_way(
    host, monkeypatch
):
    monkeypatch.setattr(receive, "BATCH_MAX", 1)  # Forty texts, not one.
    host.session("ann")
    host.round()
    host.door.shows = False
    messages = host.send(*["ann"] * 40)

    host.round()
    assert [one for _, one in host.door.sent] == messages[:5]
    while len(host.delivered()) < 40:
        host.door.seen.update(sorted(host.door.unseen(), key=str)[:2])
        host.age(60)
        host.round()
        assert len(host.door.unseen()) <= 5

    assert [one for _, one in host.door.sent] == messages, "each went out exactly once"


def test_given_a_session_busy_for_two_hours_when_mailed_then_handed_over_once(
    host, database, monkeypatch
):
    host.session("ann")
    host.round()
    host.door.shows, host.door.otherwise = False, Look(State.QUEUED, busy=True)
    [message] = host.send("ann")
    host.round()
    # Two hours pass for the message and for the process alike.
    hours = 7200
    now = time.time()
    monkeypatch.setattr(doors.time, "time", lambda: now + hours)
    database.admin("UPDATE mail.messages SET created_at = now() - interval '2 hours'")
    host.age(hours)
    host.round()

    assert host.door.sent == [("ann", message)]
    [row] = [one for one in host.store.health() if one.host == "host-b"]
    assert (row.waiting_for, row.held_for) == (None, "ann")

    host.door.otherwise = Look(State.ABSENT)
    host.age(60)
    host.round()
    assert host.door.sent == [("ann", message)] * 2


def test_given_messages_that_always_vanish_when_hours_pass_then_the_copies_grow_rare(
    host, monkeypatch
):
    """A client's new release may record messages in a way that no door can read."""
    host.session("ann")
    host.round()
    host.door.shows, host.door.otherwise = False, Look(State.ABSENT)
    host.send("ann")
    clock = [time.time()]
    monkeypatch.setattr(doors.time, "time", lambda: clock[0])

    host.round()
    for _ in range(120):
        clock[0] += 60
        host.age(60)
        host.round()

    assert len(host.door.sent) == 5  # After 0, 1, 6, 31 and 91 minutes.


def test_given_a_conversation_that_cannot_be_read_when_time_passes_then_nothing_is_resent(
    host, monkeypatch
):
    host.session("ann")
    host.round()
    host.door.shows = False
    host.send("ann")
    host.round()

    def broken(*_):
        raise OSError("unreadable")

    host.door.look = broken
    now = time.time()
    monkeypatch.setattr(doors.time, "time", lambda: now + 7200)
    host.age(7200)
    host.round()

    assert len(host.door.sent) == 1


def test_given_a_session_restarts_with_a_taken_message_when_seen_nowhere_then_resent(
    host,
):
    host.session("ann")
    host.round()
    host.door.shows = False
    [message] = host.send("ann")
    host.round()

    host.age(30)
    host.session("ann")
    host.door.shows, host.door.otherwise = True, Look(State.ABSENT)
    host.round()

    assert host.door.sent == [("ann", message)] * 2
    assert host.delivered() == [message]


def test_given_a_door_that_learns_the_session_id_when_sent_then_the_record_keeps_it(
    host,
    records,
):
    host.session("ann")
    assert records.get("ann").session_id is None
    host.door.learned = "abc"
    host.round()
    host.send("ann")
    host.round()

    assert records.get("ann").session_id == "abc"
    records.up("ann", "claude", records.get("ann").pid, pane="%1")
    assert (records.get("ann").session_id, records.get("ann").pane) == ("abc", "%1")


def test_given_a_client_without_a_door_when_mailed_then_the_reason_is_on_the_message(
    host,
    records,
    process,
):
    records.up("ann", "other", process().pid)
    host.round()
    host.send("ann")
    host.round()

    [message] = host.store.waiting()
    assert message.last_error == "no door is configured for client other"


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="needs Unix sockets")
@pytest.mark.parametrize("shown", [True, False], ids=["shown", "not-shown"])
def test_given_the_receiver_is_killed_after_handing_over_when_restarted_then_no_loss(
    database,
    records,
    process,
    short_socket_dir,
    tmp_path,
    shown,
):
    child = process()
    claude = Claude(short_socket_dir, tmp_path / "claude", child.pid)
    claude.reads = shown
    records.up("bob", "claude", child.pid)
    environment = command_environment(
        tmp_path, database.dsn("login_b"), f'[claude]\nhome = "{claude.home}"\n'
    )

    def receive():
        return subprocess.Popen(
            [sys.executable, "-m", "agent_wake", "receive"], env=environment
        )

    receiver = receive()
    claude.on_line = lambda: os.kill(receiver.pid, signal.SIGKILL)
    try:
        eventually(lambda: database.admin("SELECT 1 FROM mail.sessions"))
        with database.store("host-b") as store:
            store.send([Message(uuid4(), "bob", "host-b", "bob", "s", "b")])
        receiver.wait(20)
        assert len(claude.lines) == 1
        done = "SELECT count(*) FROM mail.messages WHERE delivered_at IS NOT NULL"
        assert database.admin(done) == [(0,)] or shown

        claude.on_line, claude.reads = None, True
        # The first attempt now belongs to the time before this process: a lost queue.
        age_attempts(database, 700)
        receiver = receive()
        eventually(lambda: database.admin(done) == [(1,)])
        second = subprocess.Popen(
            [sys.executable, "-m", "agent_wake", "receive"],
            env=environment | {"XDG_STATE_HOME": str(tmp_path / "elsewhere")},
            stderr=subprocess.PIPE,
            text=True,
        )
        with second:
            assert "another receiver is connected" in second.stderr.readline()
            second.kill()
    finally:
        receiver.kill()
        receiver.wait()
        claude.close()

    assert len(claude.lines) == (1 if shown else 2)
    if not shown:
        assert claude.lines[0] == claude.lines[1]


def test_given_a_running_process_when_it_ends_then_its_start_and_exit_are_known(
    process,
):
    child = process()
    assert abs(process_start(child.pid) - datetime.now(UTC).timestamp()) < 10
    if os.name != "nt":  # The way macOS is asked works on Linux as well.
        assert abs(_ps_start(child.pid) - process_start(child.pid)) < 5
    handle = exit_handle(child.pid)
    if handle is None:
        pytest.skip("this OS has no descriptor for a process exit")
    assert wait_readable([handle], 0) == []
    child.kill()
    assert wait_readable([handle], 10) == [handle]
    assert process_start(child.pid) is None  # A zombie does not run.
    handle.close()
    child.wait()
    assert process_start(child.pid) is None and exit_handle(child.pid) is None


def test_given_an_attempt_when_it_ages_then_the_looks_thin_out_to_one_a_minute():
    ages, age = [], 0
    while len(ages) < 8:
        age = next_look(age)
        ages.append(age)

    assert ages == [1, 2, 5, 15, 60, 120, 180, 240]


def test_given_an_address_when_parsed_then_only_name_at_host_is_one():
    assert Address.parse("bob@host-b") == Address("bob", "host-b")
    for text in ("bob", "@host", "bob@", "a@b@c", "../x@h"):
        with pytest.raises(ValueError):
            Address.parse(text)


def test_given_a_text_of_many_messages_when_seen_then_one_write_marks_them_all(host):
    host.session("ann")
    host.round()
    messages, writes = host.send(*["ann"] * 50), []
    mark = host.store.delivered
    host.store.delivered = lambda *ids: (writes.append(ids), mark(*ids))

    host.round()

    assert [len(ids) for ids in writes] == [50]
    assert host.delivered() == messages


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="needs Unix sockets")
def test_given_a_hundred_waiting_messages_when_delivered_then_at_most_three_texts(
    host, tmp_path, short_socket_dir
):
    claude = Claude(short_socket_dir, tmp_path / "claude", host.session("ann").pid)
    host.door = ClaudeDoor(claude.home)
    host.restart()
    host.round()
    messages = host.send(*["ann"] * 100)

    def all_seen():
        host.round()
        host.age(3)
        return len(host.delivered()) == 100

    eventually(all_seen)
    claude.close()

    assert len(claude.lines) <= 3
    assert host.delivered() == messages
    attempts = "SELECT attempts, count(*) FROM mail.messages GROUP BY attempts"
    assert host.database.admin(attempts) == [(1, 100)]


def test_given_work_and_other_mail_when_batched_then_work_goes_first_oldest_first(host):
    host.session("ann")
    host.round()
    [a] = host.send("ann")
    [b] = host.send("ann", work=True)
    [c] = host.send("ann")
    [d] = host.send("ann", work=True)

    host.round()

    assert host.door.texts == [[b, d, a, c]]


def test_given_more_than_fifty_messages_when_batched_then_fifty_to_a_text(host):
    host.session("ann")
    host.round()
    messages = host.send(*["ann"] * 120)

    host.round()

    assert [len(one) for one in host.door.texts] == [50, 50, 20]
    assert sum(host.door.texts, []) == messages == host.delivered()


def test_given_large_messages_when_batched_then_a_text_stays_within_its_size(host):
    host.session("ann")
    host.round()
    messages = host.send(*["ann"] * 5, body="x" * 50_000)

    host.round()

    assert [len(one) for one in host.door.texts] == [2, 2, 1]
    assert sum(host.door.texts, []) == messages


@pytest.mark.parametrize("fault", ["refused", "blocked", "lost"])
def test_given_a_text_of_several_that_fails_when_retried_then_one_by_one(host, fault):
    host.session("ann")
    host.round()
    host.door.shows = False
    messages = host.send(*["ann"] * 8)
    if fault == "refused":
        host.door.refuse_ids = {messages[0]}
    host.round()
    assert host.door.texts == [messages]
    if fault == "blocked":
        host.door.otherwise = Look(State.ABSENT, blocked="a prompt hook blocked it: no")
    elif fault == "lost":
        host.door.otherwise = Look(State.ABSENT)
    host.door.shows, host.door.refuse_ids = True, set()

    for _ in range(3):
        host.age(60 if fault == "lost" else 5)
        host.clock.ahead += 5
        host.round()
        host.door.otherwise = Look(State.QUEUED)

    assert host.door.texts[1:] == [[one] for one in messages]
    assert sorted(host.delivered(), key=messages.index) == messages


def test_given_one_bad_message_in_a_text_when_refused_then_the_others_pass(host):
    host.session("ann")
    host.round()
    messages = host.send(*["ann"] * 8)
    host.door.refuse_ids = {messages[3]}

    for _ in range(12):
        host.round()
        host.clock.ahead += 300
        host.age(300)

    assert host.delivered() == [one for one in messages if one != messages[3]]


def test_given_a_client_that_keeps_its_queue_when_a_text_is_lost_then_it_goes_whole(
    host,
):
    host.session("ann")
    host.round()
    host.door.keeps_queue, host.door.shows = True, False
    messages = host.send(*["ann"] * 8)
    host.round()
    host.door.otherwise, host.door.shows = Look(State.ABSENT), True
    [fresh] = host.send("ann")
    host.age(60)

    host.round()

    assert sorted(host.door.texts[1:], key=len) == [[fresh], messages]


def test_given_the_receiver_restarts_after_a_text_of_several_then_nothing_goes_twice(
    host,
):
    host.session("ann")
    host.round()
    host.door.shows = False
    messages = host.send(*["ann"] * 8)
    host.round()

    host.restart()
    host.round()
    host.door.seen.update(messages)
    host.age(5)
    host.round()

    assert host.door.texts == [messages] and host.delivered() == messages


def test_given_an_unseen_text_of_several_when_more_mail_comes_then_it_goes_at_once(
    host,
):
    host.session("ann")
    host.round()
    host.door.shows = False
    messages = host.send(*["ann"] * 8)
    host.round()
    [more] = host.send("ann")

    host.round()

    assert host.door.texts == [messages, [more]], (
        "eight messages are one text under way"
    )


def test_given_more_lost_messages_than_may_be_under_way_then_the_rest_follow_at_once(
    host,
):
    host.session("ann")
    host.round()
    host.door.shows = False
    messages = host.send(*["ann"] * 12)
    host.round()
    host.door.otherwise = Look(State.ABSENT)
    host.age(60)
    host.round()
    assert host.door.texts[1:] == [[one] for one in messages[:5]]

    host.door.seen.update(messages[:5])
    host.age(1)
    host.round()

    assert host.door.texts[6:] == [[one] for one in messages[5:10]]


def test_given_five_unseen_texts_when_more_mail_comes_then_it_goes_as_one_text(host):
    host.session("ann")
    host.round()
    host.door.shows = False
    first = []
    for _ in range(5):
        first += host.send("ann")
        host.round()
    later = host.send(*["ann"] * 3)
    host.round()
    assert host.door.texts == [[one] for one in first]

    host.restart()
    host.round()
    assert len(host.door.texts) == 5, "the count of texts is in the rows"
    host.door.seen.add(first[0])
    host.age(60)
    host.round()

    assert host.door.texts[5:] == [later]
