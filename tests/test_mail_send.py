"""Sending: what is stored, what is refused, and what a sender is told in between."""

import argparse
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from mail_stand_ins import (
    agent_wake,
    command_environment,
)

from agent_wake import mail
from agent_wake.mail import store as store_module
from agent_wake.mail.cli import add_parsers
from agent_wake.mail.store import (
    RECEIVER,
    Address,
    PostgresStore,
    Refused,
    Unavailable,
)

pytest.importorskip("psycopg")

BOB = Address("bob", "host-b")


@pytest.fixture
def bob(database):
    with database.store("host-b") as store:
        store.publish([("bob", "claude", "up", datetime.now(UTC))])
    return BOB


@pytest.fixture
def as_host(database, tmp_path, monkeypatch):
    def use(login, dsn=None):
        environment = command_environment(tmp_path, dsn or database.dsn(login))
        monkeypatch.setenv(
            "AGENT_WAKE_MAIL_CONFIG", environment["AGENT_WAKE_MAIL_CONFIG"]
        )
        return environment

    return use


def test_given_a_message_when_sent_answered_and_done_then_both_sides_see_its_fate(
    bob, as_host
):
    ann = as_host("login_a")
    first = agent_wake(
        ann, "send", "--to", "bob@host-b", "--subject", "hi", "--work", body="text"
    )
    assert (first.returncode, first.stderr) == (0, "")
    message_id, to = first.stdout.split()
    assert to == "bob@host-b"

    host_b = {**as_host("login_b"), "AGENT_WAKE_SESSION": "bob"}
    [waiting] = json.loads(agent_wake(host_b, "inbox", "--json").stdout)
    assert (waiting["id"], waiting["from_name"], waiting["body"]) == (
        message_id,
        "ann",
        "text",
    )
    assert agent_wake(host_b, "done", message_id, "--result", "ok").returncode == 0
    assert agent_wake(host_b, "inbox").stdout == ""

    as_host("login_a")
    [mine] = json.loads(agent_wake(ann, "sent", "--json").stdout)
    assert (mine["result"], bool(mine["delivered_at"]), bool(mine["finished_at"])) == (
        "ok",
        True,
        True,
    )
    for json_wanted in ([], ["--json"]):
        health = agent_wake(ann, "health", *json_wanted)
        assert health.returncode == 1, "a script has to notice a late host"
    assert "host-b  LATE  NO RECEIVER\n" in agent_wake(ann, "health").stdout


def test_given_every_host_has_a_receiver_when_health_is_read_then_exit_0(
    database, as_host
):
    environment = as_host("login_a")
    receivers = [
        PostgresStore.connect(database.dsn(login), program=RECEIVER)
        for login in ("login_a", "login_b", "login_c")
    ]
    try:
        health = agent_wake(environment, "health")
    finally:
        for store in receivers:
            store.connection.close()

    assert health.returncode == 0 and "LATE" not in health.stdout


@pytest.mark.parametrize(
    "command",
    "send done close inbox sent health receive session,up session,retire".split(),
)
def test_given_a_command_when_help_is_asked_then_every_argument_is_explained(command):
    parser = argparse.ArgumentParser()
    add_parsers(parser.add_subparsers())
    for word in command.split(","):
        [choices] = [a.choices for a in parser._actions if a.choices]
        parser = choices[word]

    assert [one.dest for one in parser._actions if not one.help] == []


def test_given_an_unknown_session_when_mailed_then_exit_2_names_the_known_ones(
    bob, as_host
):
    result = agent_wake(
        as_host("login_a"), "send", "--to", "bot@host-b", "--subject", "x"
    )

    assert result.returncode == 2
    assert "there is no such session" in result.stderr
    assert "known session: bob@host-b" in result.stderr

    wrong = ("send", "--to", "bob@host-b", "--subject", "x", "--origin", "far")
    result = agent_wake(as_host("login_a"), *wrong)
    assert "the origin is not NAME@HOST" in result.stderr
    assert "known session" not in result.stderr


def test_given_two_addresses_and_one_is_unknown_when_sent_then_neither_is_stored(
    bob,
    as_host,
    database,
):
    as_host("login_a")
    with pytest.raises(Refused):
        mail.send([bob, Address("nobody", "host-b")], "s", "b", sender="ann")

    assert database.admin("SELECT count(*) FROM mail.messages") == [(0,)]


def test_given_a_used_id_when_sent_again_then_only_the_same_message_is_accepted(
    bob,
    as_host,
    database,
):
    message_id = uuid4()
    as_host("login_a")
    for _ in range(2):
        [stored] = mail.send([bob], "s", "b", sender="ann", id=message_id)
        assert (stored.id, stored.running) == (message_id, True)

    with pytest.raises(Refused, match="already belongs to another message"):
        mail.send([bob], "s", "other text", sender="ann", id=message_id)
    as_host("login_c")
    with pytest.raises(Refused, match="already belongs to another message"):
        mail.send([bob], "s", "b", sender="ann", id=message_id)

    assert database.admin("SELECT count(*) FROM mail.messages") == [(1,)]


def test_given_several_addresses_and_one_id_when_repeated_then_one_row_each(
    bob,
    as_host,
    database,
):
    as_host("login_a")
    with database.store("host-c") as store:
        store.publish([("cat", "claude", "down", datetime.now(UTC))])
    both = [bob, Address("cat", "host-c")]
    message_id = uuid4()

    first = mail.send(both, "s", "b", sender="ann", id=message_id)
    again = mail.send(both, "s", "b", sender="ann", id=message_id)

    assert first == again
    assert [one.running for one in first] == [True, False]
    assert database.admin("SELECT count(DISTINCT id) FROM mail.messages") == [(2,)]


def test_given_a_message_passed_on_when_read_then_its_true_sender_is_kept(bob, as_host):
    ann = as_host("login_a")
    send = ("send", "--to", "bob@host-b", "--subject", "x", "--origin")

    assert agent_wake(ann, *send, "eve").returncode == 2
    assert agent_wake(ann, *send, "eve@far").returncode == 0

    as_host("login_b")
    [message] = mail.inbox("bob")
    assert (message.origin, message.from_name) == ("eve@far", "ann")


def test_given_an_undelivered_message_when_done_without_a_result_then_it_is_delivered(
    bob, as_host
):
    as_host("login_a")
    [stored] = mail.send([bob], "s", "b", sender="ann")
    as_host("login_b")

    mail.done(stored.id)
    mail.done(stored.id)

    [message] = mail.inbox("bob", open_only=False)
    assert message.delivered_at and message.finished_at
    with pytest.raises(Refused, match="was sent to this host"):
        mail.done(uuid4())


VANISHING_PEER = """
import subprocess, sys, threading, time
from mail_stand_ins import Cluster, server_binaries
from agent_wake.mail import store as store_module
from agent_wake.mail.store import PostgresStore, Unavailable

subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
server = Cluster(sys.argv[1], server_binaries())
try:
    dsn = server.dsn("admin", "127.0.0.1").replace("dbname=mail", "dbname=postgres")
    server.admin_sql("CREATE SCHEMA mail; CREATE FUNCTION mail.my_host() RETURNS text"
                     " LANGUAGE sql AS $$ SELECT 'host-a'::text $$")
    with PostgresStore.connect(dsn + " " + sys.argv[2]) as store:
        cut = ["ip", "link", "set", "lo", "down"]
        threading.Timer(1, subprocess.run, [cut]).start()
        begin = time.monotonic()
        try:
            with store_module._database():
                store.connection.execute("SELECT pg_sleep(300)")
        except Unavailable:
            pass
        print(round(time.monotonic() - begin))
finally:
    server.stop()
"""


@pytest.mark.skipif(sys.platform != "linux", reason="needs a network namespace")
def test_given_a_server_that_vanishes_in_a_query_when_waited_for_then_it_ends_in_time(
    cluster, short_socket_dir
):
    alone = ["unshare", "--user", "--net", "--map-current-user", "--keep-caps"]
    if subprocess.run([*alone, "true"], check=False, capture_output=True).returncode:
        pytest.skip("this machine allows no network namespace")
    root = Path(__file__).parents[1]
    example = (root / "examples/pg_service.conf").read_text(encoding="utf-8")
    limits = re.findall(r"^(?:keepalives|tcp_user_timeout).*$", example, re.M)
    assert len(limits) == 4

    result = subprocess.run(
        [
            *alone,
            sys.executable,
            "-c",
            VANISHING_PEER,
            short_socket_dir,
            " ".join(limits),
        ],
        env={**os.environ, "PYTHONPATH": str(root / "tests")},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert 25 <= int(result.stdout) <= 65


def test_given_a_host_that_never_answers_when_connecting_then_it_gives_up_in_time(
    monkeypatch,
):
    monkeypatch.setattr(store_module, "CONNECT_S", 2)
    with socket.socket() as deaf:
        deaf.bind(("127.0.0.1", 0))
        deaf.listen()
        port = deaf.getsockname()[1]
        begin = time.monotonic()
        with pytest.raises(Unavailable):
            PostgresStore.connect(f"host=127.0.0.1 port={port} dbname=mail user=x")

    assert time.monotonic() - begin < 10


@pytest.mark.skipif(os.name == "nt", reason="names a socket folder")
def test_given_no_server_when_sent_then_exit_3_after_half_a_minute_says_not_sent(
    tmp_path,
):
    environment = command_environment(tmp_path, f"host={tmp_path} dbname=mail user=x")
    message_id = str(uuid4())
    begin = time.monotonic()

    result = agent_wake(
        environment, "send", "--to", "bob@host-b", "--subject", "x", "--id", message_id
    )

    assert result.returncode == 3
    assert "not sent" in result.stderr and message_id in result.stderr
    assert 15 < time.monotonic() - begin < 45


class CommitCutter:
    """Sits before the server and cuts the connection at COMMIT, ``cuts`` times."""

    def __init__(self, folder, server, *, cuts, forward):
        self.server, self.cuts, self.forward = server, cuts, forward
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(str(folder / f".s.PGSQL.{server.port}"))
        self.listener.listen()
        self.dsn = f"host={folder} port={server.port} dbname=mail user=login_a"
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._relay, args=(client,), daemon=True).start()

    def _relay(self, client):
        upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        upstream.connect(str(self.server.folder / f".s.PGSQL.{self.server.port}"))

        def back():
            while data := upstream.recv(65536):
                try:
                    client.sendall(data)
                except OSError:
                    return

        threading.Thread(target=back, daemon=True).start()
        while data := client.recv(65536):
            if b"COMMIT" in data and self.cuts:
                self.cuts -= 1
                client.shutdown(socket.SHUT_RDWR)
                if self.forward:
                    upstream.sendall(data)
                    time.sleep(0.5)
                break
            upstream.sendall(data)
        upstream.shutdown(socket.SHUT_RDWR)
        upstream.close()
        client.close()


@pytest.mark.parametrize("forward", [True, False], ids=["stored", "not-stored"])
def test_given_a_connection_that_dies_in_the_commit_when_retried_then_one_row(
    bob,
    as_host,
    database,
    short_socket_dir,
    forward,
):
    cutter = CommitCutter(short_socket_dir, database, cuts=1, forward=forward)
    as_host("login_a", cutter.dsn)

    [stored] = mail.send([bob], "s", "b", sender="ann")

    assert cutter.cuts == 0
    assert database.admin("SELECT id FROM mail.messages") == [(stored.id,)]
    cutter.listener.close()


def test_given_every_commit_dies_when_sent_then_the_sender_hears_it_may_be_stored(
    bob,
    as_host,
    database,
    short_socket_dir,
):
    cutter = CommitCutter(short_socket_dir, database, cuts=99, forward=True)

    result = agent_wake(
        as_host("login_a", cutter.dsn), "send", "--to", "bob@host-b", "--subject", "x"
    )

    assert result.returncode == 3
    assert "it may be stored" in result.stderr
    cutter.listener.close()


def test_given_waiting_mail_when_a_session_retires_then_refused_until_it_is_closed(
    database,
    as_host,
    process,
    tmp_path,
):
    as_host("login_b")
    environment = {**as_host("login_b"), "AGENT_WAKE_SESSION": "bob"}
    up = ("session", "up", "bob", "--client", "claude", "--pid", str(process().pid))
    assert agent_wake(environment, *up).returncode == 0
    with database.store("host-b") as store:
        store.publish([("bob", "claude", "up", datetime.now(UTC))])
    [stored] = mail.send([BOB], "left over", "b", sender="bob")

    refused = agent_wake(environment, "session", "retire", "bob")
    assert refused.returncode == 2
    assert str(stored.id) in refused.stderr and "left over" in refused.stderr

    closed = agent_wake(environment, "close", str(stored.id), "--reason", "obsolete")
    assert closed.returncode == 0
    fate = agent_wake(environment, "sent").stdout
    assert "closed, not delivered (obsolete)" in fate and "finished" not in fate
    assert agent_wake(environment, "session", "retire", "bob").returncode == 0
    assert not (tmp_path / "state/agent-wake/sessions/bob.json").exists()
    with pytest.raises(Refused, match="bob@host-b is retired"):
        mail.send([BOB], "s", "b", sender="bob")


def test_given_a_config_with_a_password_when_it_is_wrong_then_the_password_is_not_shown(
    tmp_path,
):
    environment = command_environment(tmp_path, "host=x password hunter2")

    result = agent_wake(environment, "health")

    assert result.returncode == 2
    assert "hunter2" not in result.stdout + result.stderr


def test_given_the_package_when_its_source_lines_are_counted_then_it_stays_small():
    folder = Path(mail.__file__).parent
    sources = [*folder.rglob("*.py"), *folder.rglob("*.sql")]

    assert sum(len(p.read_text(encoding="utf-8").splitlines()) for p in sources) <= 3360


def test_given_a_message_that_replaces_older_ones_when_read_by_the_receiver_then_only_the_senders_own_are_closed(
    bob, as_host, database
):
    as_host("login_a")
    [old] = mail.send([bob], "old", "b", sender="ann", work=True)
    [other] = mail.send([bob], "other", "b", sender="cat", work=True)
    [new] = mail.send(
        [bob], "new", "b", sender="ann", work=True, replaces=[old.id, other.id]
    )

    with database.store("host-b") as store:
        waiting = [message.id for message in store.waiting()]
    as_host("login_b")
    closed = {m.id: m.result for m in mail.inbox("bob", open_only=False)}

    assert waiting == [other.id, new.id]
    assert closed == {old.id: f"replaced by {new.id}", other.id: None, new.id: None}
