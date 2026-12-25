"""The Pi door, driven through its socket against a real Pi process and a stand-in model."""

import json
import os
import shutil
import socket
import stat
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import agent_wake.clients

DOOR = Path(agent_wake.clients.__file__).with_name("pi_door.ts")

# Loads the door with two seams a test controls through files in the working directory:
# `hold-<event>` keeps Pi inside that event until the file is removed, and pi.sendMessage fails
# while `fail-send` exists.
SEAMS = """
import * as fs from "node:fs";
import door from "DOOR";
export default function (pi) {
	const hold = (name) =>
		pi.on("agent_settled", async () => {
			if (!fs.existsSync(`hold-${name}`)) return;
			fs.writeFileSync(`in-${name}`, "");
			while (fs.existsSync(`hold-${name}`)) await new Promise((r) => setTimeout(r, 10));
			fs.unlinkSync(`in-${name}`);
		});
	hold("before");
	const sendMessage = (message, options) => {
		if (fs.existsSync("fail-send")) throw new Error("refused");
		pi.sendMessage(message, options);
	};
	door(new Proxy(pi, { get: (target, key) => (key === "sendMessage" ? sendMessage : target[key]) }));
	hold("after");
}
"""

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="the door needs Unix sockets"),
    pytest.mark.skipif(shutil.which("pi") is None, reason="pi is not installed"),
]


def wait_for(check, timeout=30.0):
    deadline = time.monotonic() + timeout
    while not (result := check()):
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.02)
    return result


class Model:
    """An OpenAI-compatible endpoint that keeps each request's last user text."""

    def __init__(self):
        self.seen = []
        self.release = threading.Event()
        self.release.set()
        model = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                content = [m for m in body["messages"] if m["role"] == "user"][-1][
                    "content"
                ]
                if not isinstance(content, str):
                    content = "".join(part.get("text", "") for part in content)
                model.seen.append(content)
                model.release.wait(30)
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                for delta, finish in (
                    ({"role": "assistant", "content": "ok"}, None),
                    ({}, "stop"),
                ):
                    chunk = {
                        "id": "x",
                        "object": "chat.completion.chunk",
                        "created": 0,
                        "model": "stub",
                        "choices": [
                            {"index": 0, "delta": delta, "finish_reason": finish}
                        ],
                    }
                    self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                self.wfile.write(b"data: [DONE]\n\n")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/v1"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


class Session:
    def __init__(self, root, model, name="session-a", terminal=False, state="state"):
        self.root = root
        self.socket = root / state / "agent-wake" / "pi" / f"{name}.sock"
        agent = root / "agent"
        agent.mkdir(exist_ok=True)
        provider = {
            "baseUrl": model.url,
            "api": "openai-completions",
            "apiKey": "none",
            "models": [{"id": "stub", "contextWindow": 100000, "maxTokens": 100}],
        }
        (agent / "models.json").write_text(
            json.dumps({"providers": {"stub": provider}})
        )
        # Lets /compact work on a session as short as these.
        (agent / "settings.json").write_text(
            json.dumps({"compaction": {"keepRecentTokens": 1}})
        )
        seams = root / "seams.ts"
        seams.write_text(SEAMS.replace("DOOR", str(DOOR)))
        self.keyboard = None
        streams = {"stdin": subprocess.PIPE, "stdout": None}
        if terminal:
            import pty  # not on Windows, where these tests skip

            self.keyboard, screen = pty.openpty()
            streams = {"stdin": screen, "stdout": screen}
        self.log = (root / f"events-{time.monotonic_ns()}.jsonl").open("w+")
        self.process = subprocess.Popen(
            ["pi", "--provider", "stub", "--model", "stub", "--no-extensions"]
            + ["--no-skills", "--extension", str(seams)]
            + ([] if terminal else ["--mode", "rpc"]),
            cwd=root,
            env={
                "PATH": os.environ["PATH"],
                "HOME": str(root),
                "TERM": "xterm",
                "PI_CODING_AGENT_DIR": str(agent),
                "PI_CODING_AGENT_SESSION_DIR": str(root / "sessions"),
                "PI_OFFLINE": "1",
                "XDG_STATE_HOME": str(root / state),
                "AGENT_WAKE_SESSION": name,
            },
            stdin=streams["stdin"],
            stdout=streams["stdout"] or self.log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        if terminal:
            os.close(screen)
            threading.Thread(target=self._drain, daemon=True).start()

    def _drain(self):
        """Keep the terminal's output moving; Pi blocks when nobody reads it."""
        try:
            while os.read(self.keyboard, 65536):
                pass
        except OSError:
            pass

    def command(self, **command):
        self.process.stdin.write(json.dumps(command).encode() + b"\n")
        self.process.stdin.flush()

    def hold(self, event):
        (self.root / f"hold-{event}").touch()

    def is_held(self, event):
        return (self.root / f"in-{event}").exists()

    def let_go(self, event):
        (self.root / f"hold-{event}").unlink()

    def events(self):
        return Path(self.log.name).read_text()

    def send(self, line, timeout=10):
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(timeout)
            client.connect(str(self.socket))
            data = line if isinstance(line, bytes) else json.dumps(line).encode()
            client.sendall(data + b"\n")
            return json.loads(client.makefile().readline())

    def is_open(self):
        try:
            return not self.send(b"null")["accepted"]
        except OSError:
            return False

    def transcript_of(self, message_id):
        """The session id in the header of the transcript holding message_id."""
        for path in (self.root / "sessions").rglob("*.jsonl"):
            header, *entries = map(json.loads, path.read_text().splitlines())
            if any(e.get("details") == {"id": message_id} for e in entries):
                return header["id"]
        return None

    def recorded_ids(self):
        return [
            entry["details"]["id"]
            for path in (self.root / "sessions").rglob("*.jsonl")
            for entry in map(json.loads, path.read_text().splitlines())
            if entry["type"] == "custom_message"
        ]

    def stop(self):
        self.process.stdin.close()
        self.process.wait(20)


@pytest.fixture
def model():
    model = Model()
    yield model
    model.release.set()
    model.server.shutdown()


@pytest.fixture
def start(short_socket_dir, model):
    sessions = []

    def launch(**options):
        sessions.append(Session(short_socket_dir, model, **options))
        return sessions[-1]

    yield launch
    model.release.set()
    for session in sessions:
        if session.process.poll() is None:
            session.process.kill()
            session.process.wait()
        session.log.close()


@pytest.fixture
def session(start):
    session = start()
    wait_for(session.is_open)
    return session


def test_idle_session_when_a_message_is_sent_then_it_reaches_the_model_once(
    session, model
):
    assert stat.S_IMODE(session.socket.stat().st_mode) == 0o600

    reply = session.send({"id": "m-1", "text": "/quit is only text"})

    session_id = reply.pop("session_id")
    assert reply == {"accepted": True, "reason": "started"}
    wait_for(lambda: "agent_settled" in session.events())
    assert session_id == session.transcript_of("m-1")
    assert session.recorded_ids() == ["m-1"]
    assert model.seen == ["/quit is only text"]

    again = session.send({"id": "m-1", "text": "/quit is only text"})

    assert again == {
        "accepted": True,
        "reason": "duplicate",
        "session_id": session_id,
    }
    assert session.send({"id": "m-2", "text": "next"})["reason"] == "started"
    wait_for(lambda: len(model.seen) == 2)
    assert model.seen == ["/quit is only text", "next"]
    assert session.recorded_ids() == ["m-1", "m-2"]


def test_running_turn_when_messages_are_sent_then_each_follows_once(session, model):
    model.release.clear()
    session.send({"id": "m-1", "text": "one"})
    wait_for(lambda: model.seen)

    # The model is still holding the first turn, so these answers did not wait for it.
    assert session.send({"id": "m-2", "text": "two"})["reason"] == "queued"
    assert session.send({"id": "m-2", "text": "two"})["reason"] == "duplicate"
    assert session.send({"id": "m-3", "text": "three"})["reason"] == "queued"
    model.release.set()

    wait_for(lambda: session.events().count('"agent_settled"') == 3)
    assert session.recorded_ids() == ["m-1", "m-2", "m-3"]
    assert model.seen == ["one", "two", "three"]


def test_restarted_session_when_a_recorded_id_returns_then_it_is_a_duplicate(
    start, session, model
):
    session.send({"id": "m-1", "text": "one"})
    wait_for(lambda: "agent_settled" in session.events())
    transcript = next((session.root / "sessions").rglob("*.jsonl"))
    session.stop()
    assert not session.socket.exists()

    resumed = start()
    wait_for(resumed.is_open)
    resumed.command(type="switch_session", sessionPath=str(transcript))
    wait_for(lambda: '"command":"switch_session","success":true' in resumed.events())
    wait_for(resumed.is_open)

    again = resumed.send({"id": "m-1", "text": "one"})
    assert again["reason"] == "duplicate"
    assert again["session_id"] == resumed.transcript_of("m-1")
    assert model.seen == ["one"]


def test_five_waiting_messages_when_another_is_sent_then_it_is_refused(session, model):
    model.release.clear()
    session.send({"id": "m-0", "text": "zero"})
    wait_for(lambda: model.seen)
    for n in range(1, 6):
        assert session.send({"id": f"m-{n}", "text": f"{n}"})["reason"] == "queued"

    refused = session.send({"id": "m-6", "text": "6"})

    assert (refused["accepted"], refused["reason"]) == (False, "full")
    assert session.send({"id": "m-5", "text": "5"})["reason"] == "duplicate"
    model.release.set()
    wait_for(lambda: session.events().count('"agent_settled"') == 6)
    assert session.send({"id": "m-6", "text": "6"})["reason"] == "started"
    wait_for(lambda: len(model.seen) == 7)
    assert model.seen == ["zero", "1", "2", "3", "4", "5", "6"]


def test_failed_send_when_pi_works_again_then_the_message_is_delivered(session, model):
    fail = session.root / "fail-send"
    fail.touch()

    failed = session.send({"id": "m-1", "text": "one"})

    assert (failed["accepted"], failed["reason"]) == (False, "pi-error")
    fail.unlink()
    model.release.clear()
    assert session.send({"id": "m-1", "text": "one"})["reason"] == "started"
    wait_for(lambda: model.seen)

    # A message that already got "queued" is kept through a failure.
    fail.touch()
    assert session.send({"id": "m-2", "text": "two"})["reason"] == "queued"
    time.sleep(0.5)
    model.release.set()
    wait_for(lambda: "agent_settled" in session.events())
    time.sleep(0.5)
    fail.unlink()
    wait_for(lambda: len(model.seen) == 2)
    assert model.seen == ["one", "two"]


@pytest.mark.parametrize("handler", ["before", "after"])
def test_settling_session_when_messages_are_repeated_then_each_arrives_once(
    session, model, handler
):
    session.hold(handler)
    session.send({"id": "m-1", "text": "one"})
    wait_for(lambda: session.is_held(handler))

    # Pi reports idle here, but starts nothing until every settled handler is done.
    for n, text in (("m-2", "two"), ("m-3", "three")):
        assert session.send({"id": n, "text": text})["accepted"]
        assert session.send({"id": n, "text": text})["reason"] == "duplicate"
    time.sleep(1)
    assert session.send({"id": "m-2", "text": "two"})["reason"] == "duplicate"
    session.let_go(handler)

    wait_for(lambda: session.events().count('"agent_settled"') == 3)
    assert session.recorded_ids() == ["m-1", "m-2", "m-3"]
    assert model.seen == ["one", "two", "three"]


@pytest.mark.parametrize("stop", ["\x1b", "/compact\r"], ids=["escape", "compact"])
def test_stopped_turn_when_a_waiting_id_is_repeated_then_it_arrives_once(
    start, model, stop
):
    session = start(terminal=True)
    wait_for(session.is_open)
    session.send({"id": "m-0", "text": "zero"})
    wait_for(lambda: session.recorded_ids() == ["m-0"])
    model.release.clear()
    wait_for(lambda: session.send({"id": "m-1", "text": "one"})["accepted"])
    wait_for(lambda: "one" in model.seen)
    session.send({"id": "m-2", "text": "two"})

    for key in stop:
        os.write(session.keyboard, key.encode())
        time.sleep(0.05)
    for _ in range(20):
        assert session.send({"id": "m-2", "text": "two"})["reason"] == "duplicate"
        time.sleep(0.05)
    model.release.set()

    wait_for(lambda: "two" in model.seen)
    session.send({"id": "m-3", "text": "three"})
    wait_for(lambda: "three" in model.seen)
    assert session.recorded_ids() == ["m-0", "m-1", "m-2", "m-3"]
    assert model.seen.count("two") == 1


def test_aborted_rpc_turn_when_a_waiting_id_is_repeated_then_it_arrives_once(
    session, model
):
    model.release.clear()
    session.send({"id": "m-1", "text": "one"})
    wait_for(lambda: model.seen)
    session.send({"id": "m-2", "text": "two"})
    session.command(type="abort")
    wait_for(lambda: "two" in model.seen)
    model.release.set()

    assert session.send({"id": "m-2", "text": "two"})["reason"] == "duplicate"
    wait_for(lambda: session.events().count('"agent_settled"') == 2)
    assert session.recorded_ids() == ["m-1", "m-2"]
    assert model.seen == ["one", "two"]


@pytest.mark.parametrize("busy", [False, True], ids=["idle", "in-a-turn"])
def test_compacting_session_when_a_message_is_sent_then_it_waits(session, model, busy):
    for n in range(2):
        session.send({"id": f"m-{n}", "text": f"text {n}"})
        wait_for(lambda n=n: session.events().count('"agent_settled"') == n + 1)
    model.release.clear()
    if busy:
        session.send({"id": "m-2", "text": "stopped"})
        wait_for(lambda: "stopped" in model.seen)
        assert session.send({"id": "m-3", "text": "waiting"})["reason"] == "queued"
    session.command(type="compact")
    wait_for(lambda: '"compaction_start"' in session.events())

    reply = session.send({"id": "m-3", "text": "waiting"})
    assert reply["reason"] == ("duplicate" if busy else "queued")
    time.sleep(1)
    assert "waiting" not in model.seen
    model.release.set()

    wait_for(lambda: model.seen[-1] == "waiting")
    assert model.seen.count("waiting") == 1
    assert '"command":"compact","success":true' in session.events()


def test_control_characters_when_sent_then_they_are_removed(session, model):
    session.send({"id": "m-1", "text": "a\x1b]0;title\x07\r\n\tb\x7f\x9b31mc é"})

    wait_for(lambda: model.seen)
    assert model.seen == ["a]0;title\n\tb31mc é"]


def test_slow_sender_when_the_line_never_ends_then_it_is_answered_in_time(session):
    started = time.monotonic()
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(0.5)
        client.connect(str(session.socket))
        reply = b""
        while not reply:
            assert time.monotonic() - started < 10
            client.sendall(b"x")
            try:
                reply = client.recv(1000)
            except TimeoutError:
                pass
    assert json.loads(reply)["reason"] == "timeout"


def test_sender_when_it_closes_without_a_newline_then_it_is_answered(session, model):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(10)
        client.connect(str(session.socket))
        client.sendall(b'{"id":"m-1","text":"one"}')
        client.shutdown(socket.SHUT_WR)
        assert json.loads(client.makefile().readline())["reason"] == "started"
    wait_for(lambda: model.seen == ["one"])


def test_long_socket_path_when_the_session_starts_then_it_opens_no_door(start):
    session = start(state="s" * 100)
    wait_for(lambda: "socket path is longer" in session.events())
    assert not list((session.root / ("s" * 100)).rglob("*"))


def test_open_connection_when_the_session_changes_then_pi_keeps_running(session, model):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(10)
        client.connect(str(session.socket))
        client.sendall(b'{"id":"m-1",')
        wait_for(session.is_open)
        session.command(type="new_session")
        wait_for(lambda: '"command":"new_session","success":true' in session.events())
        assert client.recv(100) == b""

    wait_for(session.is_open)
    assert session.send({"id": "m-2", "text": "two"})["reason"] == "started"
    wait_for(lambda: model.seen == ["two"])


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        (b"not json", "invalid-json"),
        (b"null", "invalid-id"),
        ({"text": "no id"}, "invalid-id"),
        ({"id": "m-1", "text": " "}, "invalid-text"),
        ({"id": "m-1", "text": "x" * (2 * 1024 * 1024)}, "too-large"),
    ],
)
def test_bad_line_when_sent_then_refused_and_not_recorded(session, model, line, reason):
    reply = session.send(line)
    assert (reply["accepted"], reply["reason"]) == (False, reason)
    assert reply["session_id"]
    assert session.send({"id": "good", "text": "good"})["accepted"]
    wait_for(lambda: "agent_settled" in session.events())
    assert model.seen == ["good"]


def test_name_in_use_when_a_second_session_starts_then_the_first_keeps_its_door(
    start, session, model
):
    session_id = session.send(b"null")["session_id"]
    second = start()
    wait_for(lambda: "another session already uses this name" in second.events())
    assert session.send({"id": "m-1", "text": "one"})["accepted"]
    wait_for(lambda: "agent_settled" in session.events())
    session.stop()

    wait_for(second.is_open)
    assert second.send({"id": "m-2", "text": "two"})["session_id"] != session_id


def test_killed_session_when_its_name_is_reused_then_the_door_opens_again(
    start, session, model
):
    session.process.kill()
    session.process.wait()
    assert session.socket.exists()

    resumed = start()
    wait_for(resumed.is_open)

    assert resumed.send({"id": "m-1", "text": "one"})["reason"] == "started"
