"""Session inventory and receiver activity through the mail entry points."""

import json
import os
import signal
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from mail_stand_ins import (
    SCHEMA,
    Cluster,
    agent_wake,
    command_environment,
    eventually,
    server_binaries,
)

from agent_wake.mail.store import Message

psycopg = pytest.importorskip("psycopg")


@contextmanager
def receiving(env, *arguments):
    receiver = subprocess.Popen(
        [sys.executable, *arguments],
        env=env,
        start_new_session=True,
        stderr=subprocess.DEVNULL,
    )
    try:
        yield
    finally:
        if receiver.poll() is None:
            os.killpg(receiver.pid, signal.SIGTERM)
            try:
                receiver.wait(timeout=2)
            except subprocess.TimeoutExpired:
                os.killpg(receiver.pid, signal.SIGKILL)
                receiver.wait(timeout=5)


def wait_until_receiving(database):
    eventually(
        lambda: database.admin("""
        SELECT 1 FROM pg_stat_activity WHERE application_name = 'agent-wake-receiver'
          AND query LIKE 'SELECT id, from_host%'
    """)
    )


def test_sessions_lists_every_host_without_changing_activity(database, tmp_path):
    start = datetime(2026, 1, 1, tzinfo=UTC)
    expected = []
    for host, name, client, state in (
        ("host-a", "alpha", "codex", "up"),
        ("host-b", "beta", "claude", "down"),
        ("host-c", "gamma", "agy", "retired"),
    ):
        seen = start if host == "host-a" else None
        with database.store(host) as store:
            store.publish([(name, client, state, start)])
        database.admin(
            "UPDATE mail.hosts SET last_seen = %s WHERE host = %s", seen, host
        )
        expected.append(
            dict(
                host=host,
                name=name,
                client=client,
                state=state,
                started_at=start,
                last_seen=seen,
            )
        )
    with database.store("host-b") as store:
        store.send([Message(uuid4(), "beta", "host-b", "beta", "s", "b")])
    env = command_environment(tmp_path, database.dsn("login_a"))

    for _ in range(2):
        result = agent_wake(env, "sessions", "--json")
        assert result.returncode == 0, result.stderr
        rows = json.loads(result.stdout)
        for row in rows:
            row["started_at"] = datetime.fromisoformat(row["started_at"])
            if row["last_seen"] is not None:
                row["last_seen"] = datetime.fromisoformat(row["last_seen"])
        assert rows == expected

    with database.store("host-a") as store:
        assert (
            store.connection.execute("SELECT body FROM mail.messages").fetchall() == []
        )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            store.connection.execute("SELECT login FROM mail.hosts")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            store.connection.execute("UPDATE mail.hosts SET last_seen = now()")


@pytest.mark.parametrize("listening", [False, True], ids=["refused", "silent"])
def test_sessions_fails_quickly_with_a_reason_when_the_server_is_unreachable(
    tmp_path, listening
):
    with socket.socket() as stalled:
        stalled.bind(("127.0.0.1", 0))
        if listening:
            stalled.listen()
        port = stalled.getsockname()[1]
        env = command_environment(tmp_path, f"host=127.0.0.1 port={port} dbname=mail")
        started = time.monotonic()
        result = subprocess.run(
            [sys.executable, "-m", "agent_wake", "sessions", "--json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )

    assert time.monotonic() - started < 5
    assert result.returncode != 0 and result.stdout == ""
    assert "cannot reach the message database" in result.stderr


def test_schema_upgrades_existing_hosts_and_can_be_reapplied(request):
    binaries = server_binaries()
    if binaries is None or os.name == "nt":
        pytest.skip("no PostgreSQL server binaries on this machine")
    database = Cluster(request.getfixturevalue("short_socket_dir"), binaries)
    try:
        database.admin_sql("CREATE DATABASE mail")
        database.admin("""
            CREATE ROLE mail_owner NOLOGIN;
            CREATE ROLE mail_host NOLOGIN;
            CREATE ROLE login_a LOGIN IN ROLE mail_host;
            GRANT CONNECT ON DATABASE mail TO mail_host;
            CREATE SCHEMA mail AUTHORIZATION mail_owner;
            GRANT USAGE ON SCHEMA mail TO mail_host;
            SET ROLE mail_owner;
            CREATE TABLE mail.hosts (host text PRIMARY KEY, login name UNIQUE NOT NULL,
                sleeps boolean NOT NULL DEFAULT false,
                late_after interval NOT NULL DEFAULT '5 minutes', connected_at timestamptz);
            ALTER TABLE mail.hosts ENABLE ROW LEVEL SECURITY;
            CREATE TABLE mail.sessions (host text REFERENCES mail.hosts, name text,
                client text, state text, started_at timestamptz, PRIMARY KEY (host, name));
            CREATE FUNCTION mail.my_host() RETURNS text
                LANGUAGE sql STABLE SECURITY DEFINER SET search_path = '' AS
                $$ SELECT host FROM mail.hosts WHERE login = session_user $$;
            CREATE FUNCTION mail.receiver_connected() RETURNS void
                LANGUAGE sql SECURITY DEFINER SET search_path = '' AS
                $$ UPDATE mail.hosts SET connected_at = now() WHERE login = session_user $$;
            REVOKE ALL ON FUNCTION mail.receiver_connected() FROM PUBLIC;
            GRANT EXECUTE ON FUNCTION mail.receiver_connected() TO mail_host;
            INSERT INTO mail.hosts (host, login, connected_at)
                VALUES ('host-a', 'login_a', '2026-01-01 00:00:00Z');
            INSERT INTO mail.sessions
                VALUES ('host-a', 'alpha', 'codex', 'up', '2026-01-01 00:00:00Z');
        """)
        schema = SCHEMA.read_text(encoding="utf-8")
        database.admin(schema)
        [(old_connection, old_seen)] = database.admin(
            "SELECT connected_at, last_seen FROM mail.hosts WHERE host = 'host-a'"
        )
        assert old_connection == datetime(2026, 1, 1, tzinfo=UTC)
        assert old_seen is None
        with psycopg.connect(database.dsn("login_a"), autocommit=True) as receiver:
            receiver.execute("SELECT mail.receiver_connected()")
            [first] = receiver.execute("SELECT * FROM mail.session_status").fetchall()
            locks = (
                "SELECT mail.claim_receiver(), mail.try_named_lock('n'),"
                " mail.named_xact_lock('n')"
            )
            assert receiver.execute(locks).fetchall() == [(True, True, None)]
            database.admin(schema)
            assert receiver.execute(locks).fetchall() == [(True, True, None)]
            assert receiver.execute("SELECT * FROM mail.session_status").fetchall() == [
                first
            ]
        assert first[:4] == ("host-a", "alpha", "codex", "up")
        assert first[-1] > first[-2]
    finally:
        database.stop()


def test_receiver_keeps_idle_activity_current_and_stops_when_cut_off(
    database, tmp_path
):
    env = command_environment(tmp_path, database.dsn("login_b"))
    database.admin("UPDATE mail.hosts SET last_seen = NULL WHERE host = 'host-b'")

    def activity():
        [row] = database.admin(
            "SELECT connected_at, last_seen FROM mail.hosts WHERE host = 'host-b'"
        )
        return row

    with receiving(
        env,
        "-c",
        """
from time import monotonic
from types import SimpleNamespace
from agent_wake.cli import main
from agent_wake.mail import receive, store

# Run one minute of receiver time per real second, including the readiness wait.
receive.time = SimpleNamespace(monotonic=lambda: monotonic() * 60)
wait = store.wait_readable
store.wait_readable = lambda handles, timeout: wait(
    handles, None if timeout is None else timeout / 60
)
raise SystemExit(main(['receive']))
""",
    ):
        wait_until_receiving(database)
        connection_start, connected = activity()
        assert connected >= connection_start

        def next_heartbeat():
            _, seen = activity()
            return seen if seen > connected else None

        heartbeat = eventually(next_heartbeat)
        assert activity()[0] == connection_start
        assert 4.5 <= (heartbeat - connection_start).total_seconds() < 6
    stopped = activity()
    time.sleep(0.4)
    assert activity() == stopped


def test_receiver_writes_refresh_the_host_between_heartbeats(database, tmp_path):
    env = command_environment(tmp_path, database.dsn("login_b"))

    def seen():
        [(last_seen,)] = database.admin(
            "SELECT last_seen FROM mail.hosts WHERE host = 'host-b'"
        )
        return last_seen

    with receiving(env, "-m", "agent_wake", "receive"):
        wait_until_receiving(database)
        before_publish = seen()
        result = agent_wake(
            env, "session", "up", "beta", "--client", "other", "--pid", str(os.getpid())
        )
        assert result.returncode == 0, result.stderr
        eventually(
            lambda: database.admin("SELECT 1 FROM mail.sessions WHERE name = 'beta'")
        )
        after_publish = seen()
        assert after_publish > before_publish

        with database.store("host-a") as store:
            store.send([Message(uuid4(), "alpha", "host-b", "beta", "s", "b")])
        eventually(
            lambda: database.admin(
                "SELECT 1 FROM mail.messages WHERE last_error IS NOT NULL"
            )
        )
        assert seen() > after_publish
