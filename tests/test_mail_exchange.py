"""The exchange between two groups: two temporary servers and one bare git repository."""

import json
import os
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from mail_stand_ins import (
    HOSTS,
    agent_wake,
    command_environment,
    eventually,
    running_cluster,
)

from agent_wake import mail
from agent_wake.mail import exchange as exchange_module
from agent_wake.mail.git_door import GitFailed
from agent_wake.mail.store import Message

pytest.importorskip("psycopg")

MARKER = "RESTRICTED"
CHECK = f"""
import json, sys
refused = {{"allowed": False, "reason": "marked as not to leave", "final": True}}
print(json.dumps([
    refused if {MARKER!r} in json.dumps(one["item"]) else {{"allowed": True}}
    for one in json.load(sys.stdin)
]))
"""
START = datetime(2026, 1, 1, tzinfo=UTC)


def git(folder, *arguments, input=None):
    return subprocess.run(
        ["git", f"--git-dir={folder}", *arguments],
        input=input,
        capture_output=True,
        check=True,
        timeout=60,
    ).stdout


def every_object(folder):
    return git(folder, "cat-file", "--batch-all-objects", "--batch")


@pytest.fixture(scope="module")
def second_cluster():
    with running_cluster() as server:
        yield server


@pytest.fixture
def remote(tmp_path):
    folder = tmp_path / "exchange.git"
    subprocess.run(["git", "init", "-q", "--bare", folder], check=True, timeout=60)
    return folder


class Side:
    """One group: its database, the host that carries the exchange, and the far host."""

    def __init__(self, folder, server, group, host, far_group, far_host, remote):
        self.folder, self.server = folder, server
        self.group, self.host, self.far_group, self.far_host = (
            group,
            host,
            far_group,
            far_host,
        )
        self.remote = remote
        folder.mkdir()
        self.check = folder / "check.py"
        self.check.write_text(CHECK)
        self.configure()

    def configure(self, *, check=None, **more):
        table = {
            "far_group": self.far_group,
            "group": self.group,
            "repository": str(self.remote),
            "check": check or [sys.executable, str(self.check)],
            **more,
        }
        lines = [f"{key} = {json.dumps(value)}" for key, value in table.items()]
        lines += [
            "[exchange.logins]",
            f'{self.far_host} = "{self.server.dsn(HOSTS[self.far_host])}"',
        ]
        self.environment = command_environment(
            self.folder,
            self.server.dsn(HOSTS[self.host]),
            "[exchange]\n" + "\n".join(lines) + "\n",
        )

    def use(self, monkeypatch):
        for key in ("HOME", "XDG_STATE_HOME", "AGENT_WAKE_MAIL_CONFIG"):
            monkeypatch.setenv(key, self.environment[key])

    def open(self, monkeypatch, now=None):
        self.use(monkeypatch)
        settings = mail.settings()
        return exchange_module.Exchange.open(
            exchange_module.configure(settings), settings["database"], now=now
        )

    def sweep(self, monkeypatch, now=None):
        with self.open(monkeypatch, now) as exchange:
            exchange.sweep()

    def session(self, name, host=None, state="up"):
        with self.server.store(host or self.host) as store:
            store.publish([(name, "claude", state, START)])

    def message(self, to, body="hello", subject="news", id=None):
        """Stored as the database takes it, without the check that ``send`` runs."""
        name, _, host = to.partition("@")
        sender = "ann" if self.host == "host-a" else "bob"
        row = Message(id or uuid4(), sender, host, name, subject, body)
        with self.server.store(self.host) as store:
            store.send([row])
        return row.id

    def rows(self, query="id::text, delivered_at, finished_at, result, last_error"):
        return self.server.admin(f"SELECT {query} FROM mail.messages ORDER BY seq")

    def send(self, to, body="hello", *more):
        return agent_wake(
            self.environment,
            "send",
            "--to",
            to,
            "--subject",
            "news",
            *more,
            body=body,
        )

    @property
    def clone(self):
        return (
            self.folder
            / "state/agent-wake/exchange"
            / f"{self.group}-{self.far_group}.git"
        )

    @contextmanager
    def running(self):
        log = self.folder / f"exchange-{uuid4().hex}.log"
        with log.open("w") as errors:
            process = subprocess.Popen(
                [sys.executable, "-m", "agent_wake", "exchange"],
                env=self.environment,
                stderr=errors,
                start_new_session=True,
            )
        process.log = log
        try:
            yield process
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=10)


@pytest.fixture
def sides(database, second_cluster, tmp_path, remote):
    second_cluster.admin("TRUNCATE mail.messages, mail.sessions")
    for server in (database, second_cluster):
        server.admin("UPDATE mail.hosts SET late_after = '5 minutes'")
    a = Side(tmp_path / "a", database, "group-a", "host-a", "group-b", "host-c", remote)
    b = Side(
        tmp_path / "b",
        second_cluster,
        "group-b",
        "host-c",
        "group-a",
        "host-a",
        remote,
    )
    a.session("ann")
    b.session("bob")
    return a, b


@pytest.fixture
def met(sides, monkeypatch):
    """Both groups know each other's sessions."""
    a, b = sides
    for side in (a, b, a):
        side.sweep(monkeypatch)
    return a, b


def branch(remote, group, *arguments):
    return git(remote, *arguments, f"refs/heads/from/{group}").decode()


def commits(remote, group):
    return int(git(remote, "rev-list", "--count", f"refs/heads/from/{group}"))


def paths(remote, group):
    return branch(remote, group, "ls-tree", "-r", "--name-only").split()


def state(remote, group):
    return json.loads(git(remote, "show", f"refs/heads/from/{group}:state.json"))


def test_given_two_running_exchangers_when_each_side_sends_then_both_arrive_and_are_acked(
    sides,
):
    a, b = sides
    a.configure(sweep_s=0.4, look_s=0.2)
    b.configure(sweep_s=0.4, look_s=0.2)

    with a.running(), b.running():
        known = "SELECT 1 FROM mail.sessions WHERE name = %s AND host = %s"
        eventually(lambda: a.server.admin(known, "bob", "host-c"), 30)
        eventually(lambda: b.server.admin(known, "ann", "host-a"), 30)
        there = a.send("bob@host-c", "question")
        back = b.send("ann@host-a", "answer")
        assert there.returncode == 0, there.stderr
        assert back.returncode == 0, back.stderr
        check_round_trip(a, b, there, "question")
        check_round_trip(b, a, back, "answer")


def check_round_trip(sender, receiver, sent, body):
    """The message is there; delivery and completion come back to the sender's row."""
    id = sent.stdout.split()[0]
    arrived = "SELECT from_host, body FROM mail.messages WHERE id = %s"
    [row] = eventually(lambda: receiver.server.admin(arrived, id), 30)
    assert row == (sender.host, body)
    own = "SELECT delivered_at, finished_at, result FROM mail.messages WHERE id = %s"
    assert sender.server.admin(own, id) == [(None, None, None)]
    with receiver.server.store(receiver.host) as store:
        store.delivered(id)
    eventually(lambda: sender.server.admin(own, id)[0][0], 30)
    done = agent_wake(receiver.environment, "done", id, "--result", "handled")
    assert done.returncode == 0, done.stderr
    eventually(lambda: sender.server.admin(own, id)[0][1], 30)
    assert sender.server.admin(own, id)[0][2] == "handled"


def test_given_a_carried_message_when_it_is_read_again_then_no_second_row_or_commit(
    met, monkeypatch, remote
):
    a, b = met
    a.message("bob@host-c")
    a.sweep(monkeypatch)
    b.sweep(monkeypatch)
    ours = commits(remote, "group-a")

    a.sweep(monkeypatch)
    # A lost clone reads the whole other branch again.
    b.clone.rename(b.folder / "lost")
    b.sweep(monkeypatch)

    assert len(b.rows()) == 1
    assert commits(remote, "group-a") == ours
    assert len([p for p in paths(remote, "group-a") if p.startswith("messages/")]) == 1


def test_given_a_push_that_fails_when_the_next_sweep_runs_then_nothing_is_lost(
    met, monkeypatch, remote
):
    a, b = met
    b.session("gone")
    a.sweep(monkeypatch)
    id = a.message("bob@host-c")
    hook = remote / "hooks/pre-receive"
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o755)

    with pytest.raises(GitFailed):
        a.sweep(monkeypatch)
    assert a.rows() == [(str(id), None, None, None, None)]
    assert not [p for p in paths(remote, "group-a") if p.startswith("messages/")]
    hook.unlink()
    a.sweep(monkeypatch)
    b.sweep(monkeypatch)

    assert [row[0] for row in b.rows()] == [str(id)]


def test_given_a_retired_addressee_when_the_ack_push_fails_then_the_sender_still_hears(
    met, monkeypatch, remote
):
    a, b = met
    id = a.message("bob@host-c")
    a.sweep(monkeypatch)
    b.server.admin("UPDATE mail.sessions SET state = 'retired' WHERE name = 'bob'")
    hook = remote / "hooks/pre-receive"
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o755)
    with pytest.raises(GitFailed):
        b.sweep(monkeypatch)
    hook.unlink()

    b.sweep(monkeypatch)
    a.sweep(monkeypatch)

    [(stored, delivered, finished, result, _)] = a.rows()
    assert stored == str(id) and delivered is None and finished
    assert result.startswith("refused on arrival") and "retired" in result


def test_given_a_restricted_item_when_it_is_sent_then_it_is_refused_and_in_no_commit(
    met, monkeypatch, remote
):
    a, b = met

    refused = a.send("bob@host-c", f"the {MARKER} plan")

    assert refused.returncode == 2 and "marked as not to leave" in refused.stderr
    assert a.rows() == []

    a.message("bob@host-c", f"the {MARKER} plan")
    a.sweep(monkeypatch)
    b.sweep(monkeypatch)

    [(_, delivered, finished, result, last_error)] = a.rows()
    assert delivered is None and finished
    assert result == last_error == "not sent: marked as not to leave"
    assert b.rows() == []
    for repository in (remote, a.clone, b.clone):
        assert MARKER.encode() not in every_object(repository)
    sent = agent_wake(a.environment, "sent")
    assert "closed, not delivered (not sent: marked as not to leave)" in sent.stdout
    finished_first = finished
    a.sweep(monkeypatch)
    assert a.rows()[0][2] == finished_first


def test_given_a_restricted_result_when_it_is_acked_then_only_the_delivery_crosses(
    met, monkeypatch, remote
):
    a, b = met
    id = a.message("bob@host-c")
    a.sweep(monkeypatch)
    b.sweep(monkeypatch)
    with b.server.store("host-c") as store:
        store.finish(id, f"{MARKER} detail", delivered=True)

    b.sweep(monkeypatch)
    a.sweep(monkeypatch)

    [(_, delivered, finished, result, _)] = a.rows()
    assert delivered and finished and result == exchange_module.WITHHELD
    assert MARKER.encode() not in every_object(remote)


@pytest.mark.parametrize(
    "script",
    [
        None,
        "raise SystemExit(3)",
        "raise RuntimeError('bug')",
        "import os, signal; os.kill(os.getpid(), signal.SIGKILL)",
        "print('[{\"allowed\": true}]'); raise SystemExit(1)",
        "",
        "print('yes')",
        "print('[]')",
        "print('{\"allowed\": true}')",
        "print('[{}]')",
        "print('[null]')",
        'print(\'[{"allowed": "yes"}]\')',
        "print('[{\"allowed\": 1}]')",
        "import time; time.sleep(5); print('[{\"allowed\": true}]')",
    ],
    ids=[
        "missing",
        "failing",
        "uncaught",
        "killed",
        "yes and exit 1",
        "empty",
        "not JSON",
        "too few",
        "no list",
        "no allowed",
        "null",
        "a word",
        "a number",
        "slow",
    ],
)
def test_given_a_check_without_a_clear_yes_when_mail_waits_then_nothing_is_sent(
    met, monkeypatch, remote, script
):
    a, _ = met
    command = ["no-such-command"]
    if script is not None:
        a.check.write_text(script)
        command = [sys.executable, str(a.check)]
    a.configure(check=command, check_timeout_s=1)
    a.message("bob@host-c", "private text")

    sent = a.send("bob@host-c", "private text")
    a.sweep(monkeypatch)

    assert sent.returncode == 2 and "content check" in sent.stderr
    [(_, delivered, finished, _, last_error)] = a.rows()
    assert delivered is None and finished is None and "content check" in last_error
    assert not [p for p in paths(remote, "group-a") if p.startswith("messages/")]
    assert b"private text" not in every_object(remote)


def test_given_a_check_that_was_broken_when_it_works_again_then_the_mail_goes(
    met, monkeypatch, remote
):
    a, b = met
    id = a.message("bob@host-c")
    a.check.write_text("raise SystemExit(3)")
    a.sweep(monkeypatch)
    a.server.admin("UPDATE mail.hosts SET late_after = '0 seconds'")
    with a.open(monkeypatch):
        health = agent_wake(a.environment, "health")
    assert health.returncode == 1 and "host-c  LATE" in health.stdout

    a.check.write_text(CHECK)
    a.sweep(monkeypatch)
    b.sweep(monkeypatch)

    assert [row[0] for row in b.rows()] == [str(id)]


def test_given_a_message_the_check_cannot_judge_when_closed_then_it_ends(
    met, monkeypatch
):
    a, _ = met
    id = a.message("bob@host-c")
    a.check.write_text("raise SystemExit(3)")
    a.sweep(monkeypatch)

    closed = agent_wake(a.environment, "close", str(id), "--reason", "kept here")

    assert closed.returncode == 0, closed.stderr
    assert a.rows()[0][3] == "kept here"


def test_given_a_broken_check_when_a_refusal_on_arrival_is_owed_then_it_is_told_later(
    met, monkeypatch
):
    a, b = met
    a.message("bob@host-c")
    a.sweep(monkeypatch)
    b.server.admin("UPDATE mail.sessions SET state = 'retired' WHERE name = 'bob'")
    b.check.write_text("raise SystemExit(3)")
    b.sweep(monkeypatch)
    b.check.write_text(CHECK)

    b.sweep(monkeypatch)
    a.sweep(monkeypatch)

    assert a.rows()[0][3].startswith("refused on arrival")


def test_given_several_messages_when_swept_then_the_check_starts_once(met, monkeypatch):
    a, _ = met
    starts = a.folder / "starts"
    a.check.write_text(f"open({str(starts)!r}, 'a').write('x')\n" + CHECK)
    for _ in range(3):
        a.message("bob@host-c")

    a.sweep(monkeypatch)

    assert starts.read_text() == "x"


@pytest.mark.parametrize(
    ("kind", "item", "reason"),
    [
        ("task", {}, "does not cross"),
        ("alive", {"time": START.isoformat(), "version": "1", "load": 3}, "no field"),
        ("alive", {"time": START.isoformat()}, "missing"),
    ],
)
def test_given_something_unlisted_when_it_is_about_to_cross_then_it_is_refused(
    sides, monkeypatch, kind, item, reason
):
    a, _ = sides
    a.use(monkeypatch)
    config = exchange_module.configure(mail.settings())

    [refusal] = config.judge([(kind, item, "ann@host-a", ["bob@host-c"])])

    assert reason in refusal.reason and not refusal.final


def test_given_an_exchanger_when_a_second_starts_then_it_waits_for_the_first(sides):
    a, _ = sides
    started = "exchanging with group-b"
    blocked = """SELECT 1 FROM pg_locks l JOIN pg_stat_activity s USING (pid)
        WHERE l.locktype = 'advisory' AND NOT l.granted
          AND s.application_name = 'agent-wake-exchange'"""

    with a.running() as first:
        eventually(lambda: started in first.log.read_text(), 30)
        with a.running() as second:
            eventually(lambda: a.server.admin(blocked), 30)
            assert started not in second.log.read_text()
            os.killpg(first.pid, signal.SIGKILL)
            eventually(lambda: started in second.log.read_text(), 30)


def commit_as_the_other_group(remote, entries):
    """``entries`` of (mode, path, content) as the next commit of the other branch."""
    index = remote.parent / f"index-{uuid4().hex}"
    environment = {**os.environ, "GIT_INDEX_FILE": str(index)}

    def run(*arguments, input=None):
        return (
            subprocess.run(
                ["git", f"--git-dir={remote}", *arguments],
                env=environment,
                input=input,
                capture_output=True,
                check=True,
                timeout=60,
            )
            .stdout.decode()
            .strip()
        )

    ref = "refs/heads/from/group-b"
    tip = run("rev-parse", ref)
    run("read-tree", tip)
    for mode, path, content in entries:
        sha = run("hash-object", "-w", "--stdin", input=content)
        run("update-index", "--add", "--cacheinfo", f"{mode},{sha},{path}")
    who = ["-c", "user.name=other", "-c", "user.email=other@localhost"]
    commit = run(*who, "commit-tree", run("write-tree"), "-p", tip, "-m", "x")
    run("update-ref", ref, commit)


def test_given_hostile_files_on_the_other_branch_when_swept_then_each_is_skipped(
    met, monkeypatch, remote, capsys
):
    a, _ = met

    def item(**changes):
        id = str(uuid4())
        document = {
            "id": id,
            "from": "bob@host-c",
            "to": "ann@host-a",
            "subject": "s",
            "body": "b",
            "reply_to": None,
            "work": False,
            "created": START.isoformat(),
            **changes,
        }
        return f"messages/2026-01-01/{id}.json", json.dumps(document).encode()

    good = item(body="the good one")
    # Each is a good message in all but one respect, so only that rule can stop it.
    long_path, long_message = item()
    bad = {
        "a link": ("120000", *item()),
        "too large": ("100644", long_path, long_message + b" " * 600_000),
        "not JSON": ("100644", f"messages/2026-01-01/{uuid4()}.json", b"{"),
        "too deep": ("100644", f"messages/2026-01-01/{uuid4()}.json", b"[" * 100_000),
        "a field": ("100644", *item(run="rm -r ~")),
        "a type": ("100644", *item(work="yes")),
        "not our host": ("100644", *item(**{"from": "ann@host-a"})),
        "no host of ours": ("100644", *item(to="bob@host-c")),
        "a NUL": ("100644", *item(subject="a\0b")),
        "another id": ("100644", f"messages/2026-01-01/{uuid4()}.json", good[1]),
        "a path": ("100644", "hooks/post-checkout", b"#!/bin/sh"),
        "an ack": ("100644", "acks/2026-01-01/1.json", b'{"acks": 5}'),
    }
    commit_as_the_other_group(remote, [*bad.values(), ("100644", *good)])

    a.sweep(monkeypatch)

    assert [row[0] for row in a.rows("body")] == ["the good one"]
    skipped = capsys.readouterr().err
    for why, (_, path, _) in bad.items():
        assert path in skipped, why


@pytest.mark.parametrize(
    "document",
    [
        [],
        {"sessions": 5},
        {"sessions": {"list": 5}},
        {
            "sessions": {
                "list": [
                    {"host": "host-a", "name": "ann", "client": "x", "state": "down"}
                ]
            }
        },
    ],
    ids=["a list", "no table", "no list", "our own host"],
)
def test_given_a_hostile_state_file_when_swept_then_the_sweep_goes_on(
    met, monkeypatch, remote, document
):
    a, b = met
    id = b.message("ann@host-a")
    b.sweep(monkeypatch)
    content = json.dumps(document).encode()
    commit_as_the_other_group(remote, [("100644", "state.json", content)])

    a.sweep(monkeypatch)

    assert [row[0] for row in a.rows()] == [str(id)]
    states = "SELECT state FROM mail.sessions WHERE host = 'host-a'"
    assert a.server.admin(states) == [("up",)]


def test_given_an_unknown_addressee_when_it_arrives_then_the_sender_is_told(
    met, monkeypatch
):
    a, b = met
    a.server.admin(
        "INSERT INTO mail.sessions (host, name, client, state, started_at)"
        " VALUES ('host-c', 'nobody', 'x', 'up', now())"
    )
    a.message("nobody@host-c")

    for side in (a, b, a):
        side.sweep(monkeypatch)

    [(_, delivered, finished, result, _)] = a.rows()
    assert delivered is None and finished and "no such session" in result


def test_given_more_blocked_acks_than_the_limit_when_swept_then_a_later_ack_still_goes(
    met, monkeypatch
):
    a, b = met
    monkeypatch.setattr(exchange_module, "ACKS_PER_SWEEP", 2)
    ids = [a.message("bob@host-c") for _ in range(4)]
    a.sweep(monkeypatch)
    b.sweep(monkeypatch)
    asked = b.folder / "asked"
    blocked = [str(id) for id in ids[:3]]
    b.check.write_text(f"""
import json, sys
requests = json.load(sys.stdin)
open({str(asked)!r}, "a").write("".join(r["item"]["id"] + "\\n" for r in requests))
never = {{"allowed": False, "reason": "no", "final": True}}
print(json.dumps([
    never if r["item"]["id"] in {blocked!r} else {{"allowed": True}} for r in requests
]))
""")
    with b.server.store("host-c") as store:
        store.delivered(*ids)

    with b.open(monkeypatch) as exchange:
        exchange.sweep()
        first = asked.read_text().split()
        exchange.sweep()
    a.sweep(monkeypatch)

    assert [bool(row[1]) for row in a.rows()] == [False, False, False, True]
    assert asked.read_text().split() == first


@pytest.mark.parametrize(
    ("age", "seen"),
    [
        (timedelta(hours=3), False),
        (-timedelta(hours=1), False),
        (timedelta(minutes=30), True),
    ],
    ids=["old", "ahead", "recent"],
)
def test_given_a_sign_of_life_when_its_time_is_taken_in_then_only_a_recent_one_counts(
    sides, monkeypatch, age, seen
):
    a, b = sides
    b.sweep(monkeypatch, lambda: datetime.now(UTC) - age)
    a.server.admin("UPDATE mail.hosts SET last_seen = NULL")

    a.sweep(monkeypatch)

    query = "SELECT last_seen FROM mail.hosts WHERE host = 'host-c'"
    assert (a.server.admin(query)[0][0] is not None) is seen


def test_given_the_lock_is_held_when_a_statement_runs_then_its_limit_is_back(
    sides, monkeypatch
):
    a, _ = sides
    with a.open(monkeypatch) as exchange:
        shown = exchange.own.connection.execute("SHOW statement_timeout").fetchone()

    assert shown == ("10s",)


def test_given_an_urgent_message_when_the_next_sweep_is_far_off_then_it_goes_at_once(
    sides,
):
    a, b = sides
    a.configure(sweep_s=600, look_s=0.2, urgent_gap_s=3)
    b.configure(sweep_s=600, look_s=0.2)
    arrived = "SELECT 1 FROM mail.messages WHERE id = %s"
    known = "SELECT 1 FROM mail.sessions WHERE name = %s AND host = %s"

    with b.running():
        eventually(lambda: paths_or_nothing(a.remote, "group-b"), 30)
        with a.running():
            eventually(lambda: a.server.admin(known, "bob", "host-c"), 30)
            eventually(lambda: b.server.admin(known, "ann", "host-a"), 30)
            plain = a.send("bob@host-c").stdout.split()[0]
            time.sleep(1.5)
            assert not b.server.admin(arrived, plain)

            first = a.send("bob@host-c", "now", "--urgent").stdout.split()[0]
            eventually(lambda: b.server.admin(arrived, first), 10)
            pushed = time.monotonic()
            second = a.send("bob@host-c", "again", "--urgent").stdout.split()[0]
            eventually(lambda: b.server.admin(arrived, second), 20)

    assert time.monotonic() - pushed > 2


def paths_or_nothing(remote, group):
    try:
        return paths(remote, group)
    except subprocess.CalledProcessError:
        return []


def test_given_the_hourly_writes_when_time_passes_then_each_goes_at_most_once_an_hour(
    sides, monkeypatch, remote
):
    a, _ = sides
    now = [datetime.now(UTC)]
    clock = lambda: now[0]  # noqa: E731
    a.sweep(monkeypatch, clock)
    first = state(remote, "group-a")
    assert [s["name"] for s in first["sessions"]["list"]] == ["ann"]

    a.session("ann", state="down")
    now[0] += timedelta(minutes=59)
    a.sweep(monkeypatch, clock)
    assert commits(remote, "group-a") == 1

    now[0] += timedelta(minutes=2)
    a.sweep(monkeypatch, clock)
    second = state(remote, "group-a")
    assert commits(remote, "group-a") == 2
    assert second["sessions"]["list"][0]["state"] == "down"
    assert second["alive"]["time"] != first["alive"]["time"]


def test_given_a_busy_day_when_swept_then_messages_go_and_the_hourly_writes_stop(
    met, monkeypatch, remote
):
    a, _ = met
    monkeypatch.setattr(exchange_module, "BUSY_COMMITS", 1)
    later = datetime.now(UTC) + timedelta(hours=2)
    a.message("bob@host-c")
    a.sweep(monkeypatch)
    assert commits(remote, "group-a") == 2
    before = state(remote, "group-a")
    a.session("ann", state="down")

    a.sweep(monkeypatch, lambda: later)
    assert commits(remote, "group-a") == 2

    a.message("bob@host-c")
    a.sweep(monkeypatch, lambda: later)
    assert commits(remote, "group-a") == 3
    assert state(remote, "group-a") == before


def test_given_day_folders_older_than_30_days_when_swept_then_a_commit_removes_them(
    met, monkeypatch, remote
):
    a, b = met
    a.message("bob@host-c")
    a.sweep(monkeypatch)
    old = [p for p in paths(remote, "group-a") if p.startswith("messages/")]
    tip = branch(remote, "group-a", "rev-parse")
    theirs = branch(remote, "group-b", "rev-parse")
    a.server.admin("UPDATE mail.messages SET delivered_at = now()")

    a.sweep(monkeypatch, lambda: datetime.now(UTC) + timedelta(days=30))
    assert set(old) <= set(paths(remote, "group-a"))
    a.sweep(monkeypatch, lambda: datetime.now(UTC) + timedelta(days=32))

    assert not set(old) & set(paths(remote, "group-a"))
    assert (
        git(remote, "merge-base", "--is-ancestor", tip.strip(), "from/group-a") == b""
    )
    assert branch(remote, "group-b", "rev-parse") == theirs


def test_given_no_far_group_when_the_exchanger_starts_then_it_is_off(
    database, tmp_path
):
    environment = command_environment(tmp_path, database.dsn("login_a"))

    result = agent_wake(environment, "exchange")

    assert result.returncode == 2 and "the exchange is off" in result.stderr


def test_given_no_exchanger_when_health_is_asked_then_the_far_host_is_late(
    sides, monkeypatch
):
    a, _ = sides
    a.server.admin("UPDATE mail.hosts SET sleeps = true WHERE host <> 'host-c'")
    try:
        assert "host-c  LATE" in agent_wake(a.environment, "health").stdout
        with a.open(monkeypatch):
            assert "host-c  ok" in agent_wake(a.environment, "health").stdout
    finally:
        a.server.admin("UPDATE mail.hosts SET sleeps = false")
