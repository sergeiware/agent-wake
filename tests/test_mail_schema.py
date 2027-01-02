"""What each host's login can and cannot do with the message table."""

from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from uuid import uuid4

import pytest
from mail_stand_ins import (
    HOSTS,
    SCHEMA,
    eventually,
)

from agent_wake.mail.store import RECEIVER, PostgresStore, Unavailable

psycopg = pytest.importorskip("psycopg")

SEND = """INSERT INTO mail.messages (id, from_name, to_host, to_name, subject, body)
          VALUES (%s, 'ann', %s, %s, %s, %s)"""


@pytest.fixture
def login(database):
    """``login(host_letter)`` runs one statement as that host and returns its rows."""
    opened = {}

    def run(who, query, *values):
        if who not in opened:
            name = who if who == "stranger" else f"login_{who}"
            opened[who] = psycopg.connect(database.dsn(name), autocommit=True)
        cursor = opened[who].execute(query, values or None)
        return cursor.fetchall() if cursor.description else cursor.rowcount

    for who, name, state in (
        ("a", "ann", "up"),
        ("b", "bob", "up"),
        ("c", "cat", "down"),
    ):
        run(
            who,
            "INSERT INTO mail.sessions (name, client, state, started_at)"
            " VALUES (%s, 'claude', %s, now())",
            name,
            state,
        )
    yield run
    for connection in opened.values():
        connection.close()


@pytest.fixture
def sent(login):
    message = uuid4()
    login("a", SEND, message, "host-b", "bob", "hi", "text")
    return message


def denied():
    return pytest.raises(psycopg.errors.InsufficientPrivilege)


def test_given_a_sent_message_when_hosts_read_then_only_its_two_hosts_see_it(
    login, sent
):
    query = "SELECT id, from_host FROM mail.messages"

    assert login("b", query) == [(sent, "host-a")]
    assert login("a", query) == [(sent, "host-a")]
    assert login("c", query) == []


@pytest.mark.parametrize(
    "column, value", [("from_host", "'host-b'"), ("delivered_at", "now()")]
)
def test_given_a_sender_when_it_supplies_its_host_or_a_time_then_it_is_denied(
    login, column, value
):
    with denied():
        login(
            "a",
            f"INSERT INTO mail.messages (from_name, to_host, to_name, subject, body, {column})"
            f" VALUES ('x', 'host-b', 'bob', 's', 'b', {value})",
        )


def test_given_a_sent_message_when_marked_then_only_the_receiving_host_can(login, sent):
    mark = "UPDATE mail.messages SET delivered_at = now() WHERE delivered_at IS NULL"
    finish = "UPDATE mail.messages SET finished_at = now(), result = 'done'"

    assert login("a", mark) == 0
    assert login("c", mark) == 0
    assert login("b", mark) == 1
    assert login("b", finish) == 1


@pytest.mark.parametrize(
    "who, query",
    [
        ("b", "UPDATE mail.messages SET body = 'x'"),
        ("b", "DELETE FROM mail.messages"),
        ("a", "SELECT * FROM mail.hosts"),
        ("a", "SET ROLE mail_owner"),
        ("a", "CREATE TABLE mail.x ()"),
        ("a", "CREATE TEMP TABLE x ()"),
    ],
)
def test_given_a_host_login_when_it_reaches_beyond_its_mail_then_it_is_denied(
    login, sent, who, query
):
    with denied():
        login(who, query)


def test_given_a_host_login_when_it_takes_the_shared_role_then_it_stays_its_own_host(
    login,
):
    login("a", "SET ROLE mail_host")

    assert login("a", "SELECT mail.my_host()") == [("host-a",)]


def test_given_another_hosts_session_when_updated_then_nothing_changes(login):
    query = "UPDATE mail.sessions SET state = 'down' WHERE host = 'host-b'"

    assert login("a", query) == 0


def test_given_a_login_that_is_no_host_when_it_connects_then_it_is_shut_out(login):
    with pytest.raises(psycopg.OperationalError, match="permission denied"):
        login("stranger", "SELECT 1")


@pytest.mark.parametrize(
    "to, subject, body, reason",
    [
        ("nobody", "hi", "t", "messages_to_host_to_name_fkey"),
        ("bob", "a\nb", "t", "messages_subject_check"),
        ("bob", "hi", "x" * 65537, "messages_body_check"),
    ],
)
def test_given_a_bad_message_when_sent_then_the_reason_is_named(
    login, to, subject, body, reason
):
    with pytest.raises(psycopg.IntegrityError, match=reason):
        login("a", SEND, uuid4(), "host-b", to, subject, body)


def test_given_a_retired_session_when_mailed_then_refused_until_it_is_up_again(login):
    login("b", "UPDATE mail.sessions SET state = 'retired' WHERE host = 'host-b'")
    with pytest.raises(psycopg.IntegrityError, match="session bob@host-b is retired"):
        login("a", SEND, uuid4(), "host-b", "bob", "hi", "t")

    login("b", "UPDATE mail.sessions SET state = 'up' WHERE host = 'host-b'")

    assert login("a", SEND, uuid4(), "host-b", "bob", "hi", "t") == 1


HEALTH = """SELECT receiver, waiting_for, waiting_seconds / 60, held_for, held_seconds / 60, late
            FROM mail.health() WHERE host = %s"""


@pytest.fixture
def old_mail(login, sent, database):
    """Ten-minute-old mail for bob, who runs, and for cat, who is stopped."""
    login("a", SEND, uuid4(), "host-c", "cat", "later", "t")
    database.admin(
        "UPDATE mail.messages SET created_at = now() - interval '10 minutes'"
    )
    database.admin("UPDATE mail.sessions SET started_at = now() - interval '9 days'")


@pytest.fixture
def receiver(database):
    opened = []

    def connect(host):
        store = PostgresStore.connect(database.dsn(HOSTS[host]), program=RECEIVER)
        store.listen()
        opened.append(store)

    yield connect
    for store in opened:
        store.connection.close()


def test_given_undelivered_mail_when_health_is_read_then_every_message_is_accounted_for(
    login, old_mail, receiver
):
    assert login("a", HEALTH, "host-b") == [(False, "bob", 10, None, 0, True)]
    receiver("host-b")
    receiver("host-c")

    assert login("a", HEALTH, "host-b") == [(True, "bob", 10, None, 0, True)]
    assert login("a", HEALTH, "host-c") == [(True, None, 0, "cat", 10, False)]


def test_given_mail_in_a_busy_sessions_queue_when_a_day_passes_then_it_is_late(
    login,
    old_mail,
    receiver,
    database,
):
    receiver("host-b")
    login("b", "UPDATE mail.messages SET queued_at = now()")
    assert login("a", HEALTH, "host-b") == [(True, None, 0, "bob", 10, False)]

    database.admin("UPDATE mail.messages SET created_at = now() - interval '25 hours'")

    assert login("a", HEALTH, "host-b") == [(True, None, 0, "bob", 1500, True)]


def test_given_a_host_without_a_receiver_when_nothing_waits_then_only_a_laptop_is_fine(
    login,
    database,
):
    database.admin("UPDATE mail.hosts SET sleeps = host = 'host-c'")
    try:
        assert login("a", HEALTH, "host-b") == [(False, None, 0, None, 0, True)]
        assert login("a", HEALTH, "host-c") == [(False, None, 0, None, 0, False)]
    finally:
        database.admin("UPDATE mail.hosts SET sleeps = false")


@pytest.mark.parametrize("winner", ["send", "retire"])
def test_given_a_send_and_a_retire_at_once_when_both_commit_then_no_mail_is_stranded(
    login,
    database,
    winner,
):
    """Whichever is first makes the other wait, and then see what it did."""

    def send(connection):
        connection.execute(SEND, (uuid4(), "host-b", "bob", "race", "t"))

    def retire(connection):
        connection.execute("UPDATE mail.sessions SET state = 'retired'")
        return connection.execute("SELECT count(*) FROM mail.messages").fetchone()

    steps = {"send": ("login_a", send), "retire": ("login_b", retire)}
    loser = "retire" if winner == "send" else "send"
    (first_login, first), (second_login, second) = steps[winner], steps[loser]
    with (
        psycopg.connect(database.dsn(first_login)) as one,
        psycopg.connect(database.dsn(second_login)) as two,
        ThreadPoolExecutor() as pool,
    ):
        first(one)
        waiting = pool.submit(second, two)
        with pytest.raises(FutureTimeout):
            waiting.result(0.5)
        one.commit()
        if winner == "send":
            assert waiting.result(5) == (1,)
        else:
            with pytest.raises(psycopg.IntegrityError, match="is retired"):
                waiting.result(5)


def test_given_a_listening_host_when_mail_arrives_then_the_bell_rings_without_content(
    login,
    database,
):
    with psycopg.connect(database.dsn("login_b"), autocommit=True) as listener:
        listener.execute('LISTEN "mail_host-b"')
        login("a", SEND, uuid4(), "host-b", "bob", "secret", "t")

        heard = eventually(lambda: list(listener.notifies(timeout=0.1)))

    assert [(one.channel, one.payload) for one in heard] == [("mail_host-b", "")]


def test_given_a_receiver_when_a_second_or_an_old_one_starts_then_it_is_refused(
    database, login
):
    first = PostgresStore.connect(database.dsn(HOSTS["host-b"]), program=RECEIVER)
    second = PostgresStore.connect(database.dsn(HOSTS["host-b"]), program=RECEIVER)
    old = (
        "SELECT pg_try_advisory_lock(hashtextextended('agent-wake-receiver host-b', 0))"
    )
    try:
        first.listen()
        with pytest.raises(Unavailable, match="another receiver"):
            second.listen()
        with denied():
            login("b", old)
    finally:
        first.connection.close()
        second.connection.close()


@pytest.mark.parametrize(
    "query",
    [
        "SELECT pg_advisory_lock(1)",
        "SELECT pg_advisory_lock_shared(1)",
        "SELECT pg_try_advisory_lock(1, 2)",
        "SELECT pg_try_advisory_lock_shared(1)",
        "SELECT pg_advisory_xact_lock(1)",
        "SELECT pg_try_advisory_xact_lock_shared(1, 2)",
    ],
)
def test_given_a_host_login_when_it_takes_an_advisory_lock_itself_then_it_is_denied(
    login, query
):
    with denied():
        login("a", query)


def test_given_an_open_lock_when_a_non_superuser_upgrades_then_the_upgrade_fails(
    database,
):
    database.admin("CREATE ROLE upgrader LOGIN IN ROLE mail_owner, mail_host")
    database.admin("GRANT EXECUTE ON FUNCTION pg_advisory_lock(bigint) TO PUBLIC")
    try:
        with (
            psycopg.connect(database.dsn("upgrader"), autocommit=True) as owner,
            pytest.raises(psycopg.errors.RaiseException, match="as a superuser"),
        ):
            owner.execute(SCHEMA.read_text(encoding="utf-8"))
    finally:
        database.admin(SCHEMA.read_text(encoding="utf-8"))
        database.admin("DROP ROLE upgrader")


def test_given_an_exchanger_when_a_second_claims_the_same_group_then_it_waits(
    database,
):
    first = PostgresStore.connect(database.dsn(HOSTS["host-a"]), program=RECEIVER)
    second = PostgresStore.connect(database.dsn(HOSTS["host-b"]), program=RECEIVER)
    with ThreadPoolExecutor() as pool:
        try:
            first.claim_exchange("far")
            waiting = pool.submit(second.claim_exchange, "far")
            with pytest.raises(FutureTimeout):
                waiting.result(0.5)
            first.connection.close()
            waiting.result(5)
        finally:
            first.connection.close()
            second.connection.close()


def test_given_named_locks_when_a_host_takes_one_then_no_receiver_key_is_held(
    database, login
):
    name = "agent-wake-receiver host-b"
    assert login("a", "SELECT mail.try_named_lock(%s)", name) == [(True,)]
    with psycopg.connect(database.dsn("login_a")) as again:
        twin = again.execute("SELECT mail.try_named_lock(%s)", (name,)).fetchall()
        assert twin == [(False,)]
    with psycopg.connect(database.dsn("login_c")) as holder:
        holder.execute("SELECT mail.named_xact_lock(%s)", (name,))
        held = holder.execute(
            "SELECT objsubid FROM pg_locks"
            " WHERE locktype = 'advisory' AND pid = pg_backend_pid()"
        ).fetchall()
        assert held == [(2,)]
        with pytest.raises(psycopg.errors.QueryCanceled):
            login(
                "a",
                "SET statement_timeout = 500; SELECT mail.named_xact_lock('%s')" % name,
            )
    login("a", "SET statement_timeout = 0")
    assert login("b", "SELECT mail.try_named_lock(%s)", name) == [(True,)]
    store = PostgresStore.connect(database.dsn(HOSTS["host-b"]), program=RECEIVER)
    try:
        store.listen()
    finally:
        store.connection.close()
