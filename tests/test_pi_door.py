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
    def __init__(self, root, model, name="session-a"):
        self.root = root
        self.socket = root / "state" / "agent-wake" / "pi" / f"{name}.sock"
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
        self.log = (root / f"events-{time.monotonic_ns()}.jsonl").open("w+")
        self.process = subprocess.Popen(
            ["pi", "--mode", "rpc", "--provider", "stub", "--model", "stub"]
            + ["--no-extensions", "--no-skills", "--extension", str(DOOR)],
            cwd=root,
            env={
                "PATH": os.environ["PATH"],
                "HOME": str(root),
                "PI_CODING_AGENT_DIR": str(agent),
                "PI_CODING_AGENT_SESSION_DIR": str(root / "sessions"),
                "PI_OFFLINE": "1",
                "XDG_STATE_HOME": str(root / "state"),
                "AGENT_WAKE_SESSION": name,
            },
            stdin=subprocess.PIPE,
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )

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

    def launch():
        sessions.append(Session(short_socket_dir, model))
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
    wait_for(lambda: len(session.recorded_ids()) == 2)
    assert model.seen == ["/quit is only text", "next"]


def test_running_turn_when_messages_are_sent_then_each_follows_once(session, model):
    model.release.clear()
    session.send({"id": "m-1", "text": "one"})
    wait_for(lambda: model.seen)

    # The model is still holding the first turn, so these answers did not wait for it.
    assert session.send({"id": "m-2", "text": "two"})["reason"] == "queued"
    assert session.send({"id": "m-2", "text": "two"})["reason"] == "duplicate"
    assert session.send({"id": "m-3", "text": "three"})["reason"] == "queued"
    model.release.set()

    wait_for(lambda: "agent_settled" in session.events())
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
    resumed.process.stdin.write(
        json.dumps({"type": "switch_session", "sessionPath": str(transcript)}).encode()
        + b"\n"
    )
    resumed.process.stdin.flush()
    wait_for(lambda: '"command":"switch_session","success":true' in resumed.events())
    wait_for(resumed.is_open)

    again = resumed.send({"id": "m-1", "text": "one"})
    assert again["reason"] == "duplicate"
    assert again["session_id"] == resumed.transcript_of("m-1")
    assert model.seen == ["one"]


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        (b"not json", "invalid-json"),
        (b"null", "invalid-id"),
        ({"text": "no id"}, "invalid-id"),
        ({"id": "m-1", "text": " "}, "invalid-text"),
        ({"id": "m-1", "text": "x" * (1024 * 1024)}, "too-large"),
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
    second = start()
    wait_for(lambda: "another session already uses this name" in second.events())
    second.stop()

    assert session.send({"id": "m-1", "text": "one"})["accepted"]
    wait_for(lambda: "agent_settled" in session.events())


def test_killed_session_when_its_name_is_reused_then_the_door_opens_again(
    start, session, model
):
    session.process.kill()
    session.process.wait()
    assert session.socket.exists()

    resumed = start()
    wait_for(resumed.is_open)

    assert resumed.send({"id": "m-1", "text": "one"})["reason"] == "started"
