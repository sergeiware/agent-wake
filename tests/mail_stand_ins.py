"""A throwaway PostgreSQL and stand-in clients for the mail tests."""

import asyncio
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest

from agent_wake.liveness import process_start
from agent_wake.mail.sessions import Records
from agent_wake.mail.store import PostgresStore

SCHEMA = Path(__file__).parents[1] / "src/agent_wake/mail/schema.sql"
HOSTS = {"host-a": "login_a", "host-b": "login_b", "host-c": "login_c"}


def server_binaries():
    found = shutil.which("initdb")
    folders = sorted(Path("/usr/lib/postgresql").glob("*/bin"), reverse=True)
    if found:
        folders.insert(0, Path(found).resolve().parent)
    return next((folder for folder in folders if (folder / "initdb").exists()), None)


def eventually(check, seconds=15):
    """The first true value of ``check()``; fails with its last value after ``seconds``."""
    end = time.monotonic() + seconds
    while not (value := check()):
        assert time.monotonic() < end, f"still {value!r} after {seconds} s"
        time.sleep(0.02)
    return value


class Cluster:
    def __init__(self, folder, binaries):
        self.folder, self.binaries = Path(folder), binaries
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self._run("initdb", "-D", self.data, "-U", "admin", "-A", "trust", "--no-sync")
        self.start()

    @property
    def data(self):
        return self.folder / "data"

    def _run(self, tool, *arguments):
        subprocess.run(
            [self.binaries / tool, *arguments],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=60,
        )

    def start(self):
        options = f"-k {self.folder} -p {self.port} -c listen_addresses=127.0.0.1"
        log = self.folder / "log"
        self._run("pg_ctl", "-D", self.data, "-w", "-l", log, "-o", options, "start")

    def stop(self):
        self._run("pg_ctl", "-D", self.data, "-m", "fast", "-w", "stop")

    def dsn(self, login, host=None):
        return f"host={host or self.folder} port={self.port} dbname=mail user={login}"

    def admin(self, query, *values):
        import psycopg

        with psycopg.connect(self.dsn("admin"), autocommit=True) as connection:
            cursor = connection.execute(query, values or None)
            return cursor.fetchall() if cursor.description else None

    def admin_sql(self, script):
        import psycopg

        maintenance = self.dsn("admin").replace("dbname=mail", "dbname=postgres")
        with psycopg.connect(maintenance, autocommit=True) as connection:
            connection.execute(script)

    def store(self, host="host-a"):
        return PostgresStore.connect(self.dsn(HOSTS[host]))


@contextmanager
def running_cluster():
    """A temporary server with the schema and one login per host."""
    binaries = server_binaries()
    if binaries is None or os.name == "nt":
        pytest.skip("no PostgreSQL server binaries on this machine")
    with tempfile.TemporaryDirectory(prefix="aw-", dir="/tmp") as folder:
        server = Cluster(folder, binaries)
        try:
            server.admin_sql("CREATE DATABASE mail")
            server.admin(SCHEMA.read_text(encoding="utf-8"))
            for host, login in HOSTS.items():
                server.admin(f"CREATE ROLE {login} LOGIN IN ROLE mail_host")
                for limit in ("statement", "idle_in_transaction_session"):
                    server.admin(f"ALTER ROLE {login} SET {limit}_timeout = '10s'")
                server.admin(
                    "INSERT INTO mail.hosts (host, login) VALUES (%s, %s)", host, login
                )
            server.admin("CREATE ROLE stranger LOGIN")
            yield server
        finally:
            server.stop()


@pytest.fixture(scope="session")
def cluster():
    with running_cluster() as server:
        yield server


@pytest.fixture
def database(cluster):
    cluster.admin("TRUNCATE mail.messages, mail.sessions")
    return cluster


@pytest.fixture
def process():
    """Starts stand-in session processes and ends the ones that are left."""
    started = []

    def start():
        child = subprocess.Popen(
            [sys.executable, "-c", "input()"], stdin=subprocess.PIPE
        )
        started.append(child)
        return child

    yield start
    for child in started:
        child.kill()
        child.wait()
        child.stdin.close()


@pytest.fixture
def records(tmp_path):
    return Records(tmp_path / "state" / "agent-wake" / "sessions")


def age_attempts(cluster, seconds):
    cluster.admin(
        "UPDATE mail.messages SET attempted_at = attempted_at - make_interval(secs => %s)",
        seconds,
    )


class Claude:
    """A Claude Code session as the live proof recorded it: a socket and a transcript."""

    def __init__(self, folder, home, pid):
        self.home, self.pid, self.session_id = Path(home), pid, str(uuid4())
        self.path = str(Path(folder) / f"{pid}.sock")
        self.lines, self.reads, self.on_line = [], True, None
        #: The client's limit, for a test that sets ``clock``: 30, and one more per 2 s.
        self.clock, self.allowance, self.dropped = None, (30.0, 0.0), []
        self.transcript = self.home / "projects/-work" / f"{self.session_id}.jsonl"
        self.transcript.parent.mkdir(parents=True, exist_ok=True)
        self.status("idle")
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.server.bind(self.path)
        self.server.listen()
        threading.Thread(target=self._listen, daemon=True).start()

    def status(self, status, seconds_ago=0):
        path = self.home / "sessions" / f"{self.pid}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(
                {
                    "pid": self.pid,
                    "sessionId": self.session_id,
                    "messagingSocketPath": self.path,
                    "status": status,
                    "statusUpdatedAt": int((time.time() - seconds_ago) * 1000),
                }
            )
        )

    def _listen(self):
        while True:
            try:
                peer, _ = self.server.accept()
            except OSError:
                return
            with peer, peer.makefile("rb") as stream:
                raw = stream.read()
            self.lines.append(raw)
            if self.clock and not self._allows(self.clock()):
                self.dropped.append(raw)
                continue
            text = json.loads(raw)["message"]["content"]
            self.write(
                {"type": "queue-operation", "operation": "enqueue", "content": text}
            )
            if self.reads:
                self.write(self.read_row(text))
            if self.on_line:
                self.on_line()

    def _allows(self, now):
        left, at = self.allowance
        left = min(30.0, left + (now - at) / 2)
        self.allowance = (left - 1 if left >= 1 else left), now
        return left >= 1

    def clear(self):
        """/clear: a new session id and transcript in the same process."""
        self.session_id = str(uuid4())
        self.transcript = self.transcript.with_name(f"{self.session_id}.jsonl")
        self.status("idle")

    def write(self, row):
        with self.transcript.open("a", encoding="utf-8") as transcript:
            now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
            transcript.write(json.dumps({"timestamp": now, **row}) + "\n")

    @staticmethod
    def read_row(text):
        return {
            "type": "user",
            "origin": {"kind": "peer", "from": "unknown"},
            "message": {
                "role": "user",
                "content": f"Another Claude session sent a message:\n{text}\n\nThis came"
                " from another Claude session.",
            },
        }

    @staticmethod
    def blocked_row(text, reason="held"):
        """What a prompt hook that blocks leaves; positions count UTF-16 units."""
        head = f"UserPromptSubmit operation blocked by hook:\n[check]: {reason}\n\n\n"
        head += "Original prompt: "
        return {
            "type": "system",
            "subtype": "informational",
            "content": head + text,
            "promptSubmitEnding": {
                "ending": {"kind": "blocked_by_hook", "reason": reason},
                "promptKept": False,
            },
            "promptHookNotice": {
                "kind": "blocked",
                "event": "UserPromptSubmit",
                "promptAt": len(head.encode("utf-16-le")) // 2,
            },
        }

    def close(self):
        self.server.close()


class Codex:
    """A ``codex`` command and its app server, with the shapes the live proof recorded."""

    def __init__(self, folder):
        self.folder = Path(folder)
        self.calls = self.folder / "calls.jsonl"
        self.script = self.folder / "codex.py"
        self.exit(0)
        self.socket = str(self.folder / "app.sock")
        self.status, self.items, self.turns = "idle", [], []
        self.loop = asyncio.new_event_loop()
        ready = threading.Event()
        self.stopping = asyncio.Event()
        self.thread = threading.Thread(target=self._serve, args=(ready,), daemon=True)
        self.thread.start()
        assert ready.wait(10)

    @property
    def command(self):
        return [sys.executable, str(self.script)]

    def exit(self, code, said=""):
        self.script.write_text(
            "import json, sys\n"
            f"open({str(self.calls)!r}, 'a').write(json.dumps(sys.argv[1:]) + '\\n')\n"
            f"sys.stderr.write({said!r})\nsys.exit({code})\n"
        )

    def queued(self):
        if not self.calls.exists():
            return []
        return [json.loads(line) for line in self.calls.read_text().splitlines()]

    def run(self, text):
        self.items.append(
            {"type": "userMessage", "content": [{"type": "text", "text": text}]}
        )

    def _answer(self, method, params):
        if method == "thread/read":
            return {
                "thread": {"id": params["threadId"], "status": {"type": self.status}}
            }
        if method == "turn/start":
            self.turns.append(params)
            self.run(params["input"][0]["text"])
            return {"turn": {"id": "turn-1"}}
        if method == "thread/items/list":
            # Two items a page, newest first, so that a reader has to follow the cursor.
            newest = self.items[::-1]
            start = int(params.get("cursor", 0))
            more = start + 2 < len(newest)
            return {
                "data": [
                    {"turnId": "t", "item": one} for one in newest[start : start + 2]
                ],
                "nextCursor": str(start + 2) if more else None,
            }
        return {}

    def _serve(self, ready):
        from websockets.asyncio.server import unix_serve

        async def handle(peer):
            async for raw in peer:
                request = json.loads(raw)
                if "id" in request:
                    result = self._answer(request["method"], request["params"])
                    await peer.send('{"method":"thread/status/changed","params":{}}')
                    await peer.send(json.dumps({"id": request["id"], "result": result}))

        async def main():
            async with unix_serve(handle, self.socket):
                ready.set()
                await self.stopping.wait()

        self.loop.run_until_complete(main())
        self.loop.close()

    def close(self):
        self.loop.call_soon_threadsafe(self.stopping.set)
        self.thread.join(10)


def command_environment(tmp_path, dsn, extra=""):
    """What ``agent-wake`` needs to run as an installed command with its own state."""
    config = tmp_path / "mail.toml"
    config.write_text(f'database = "{dsn}"\n{extra}')
    return {
        **os.environ,
        "HOME": str(tmp_path),
        "XDG_STATE_HOME": str(tmp_path / "state"),
        "AGENT_WAKE_MAIL_CONFIG": str(config),
        "AGENT_WAKE_SESSION": "ann",
    }


def agent_wake(environment, *arguments, body=""):
    return subprocess.run(
        [sys.executable, "-m", "agent_wake", *arguments],
        env=environment,
        input=body,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )


def started(child):
    return eventually(lambda: process_start(child.pid))
