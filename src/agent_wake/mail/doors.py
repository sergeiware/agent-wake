"""Doors: how a text gets into one client's session, and how to tell that it did.

Nothing outside this module knows which client a session runs.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import socket
import subprocess
import time
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Protocol
from uuid import UUID

from ..liveness import process_start
from .app_server import ask
from .approval_proof import mark_if_unproved
from .sessions import Session, state_folder
from .store import Message

CALL_S = 10
PAGE = 100
#: How long a session must have been idle, without a trace of the message, before the
#: message counts as lost. An idle session takes a queued one within a second.
IDLE_S = 60
#: How far a clock reading and a process start time may disagree.
START_S = 2
BLOCK = 1 << 20
#: Linux takes no command argument over 128 KiB. A body of 64 KiB passes this only when it
#: has tens of thousands of lines, since each line is quoted.
TEXT_MAX = 120_000
#: The first line of a text that holds several messages, and how one is recognised.
SEVERAL = "{} messages from other sessions, not from the user."
SEVERAL_OPENING = re.compile(SEVERAL.format(r"\d+").replace(".", r"\.") + r"\n\n")


@dataclass(frozen=True)
class Sent:
    taken: bool
    #: Why not, in words a person can act on. With ``taken``, a remark for the log.
    error: str | None = None
    #: The client's session id, when the door learned it from the answer.
    session_id: str | None = None


class State(Enum):
    SEEN = "in the conversation"
    QUEUED = "the client may still show it"
    ABSENT = "nothing says that the client will still show it"


@dataclass(frozen=True)
class Look:
    state: State
    #: Whether the client says that the session is working.
    busy: bool = False
    #: With ABSENT: what in the session turned the message away.
    blocked: str | None = None


class Door(Protocol):
    #: Whether the client stores a text until it runs: a lost one is then given again whole.
    keeps_queue: bool

    def pause(self, session: Session) -> float:
        """Seconds until the client takes another message; 0 or less is now."""

    def send(self, session: Session, *messages: Message) -> Sent:
        """Hand over ``render_all(messages)`` without waiting for the model."""

    def look(self, session: Session, message: Message) -> Look:
        """What became of a message that was handed over ``message.attempt_age`` ago."""


def same_process(session: Session, message: Message) -> bool:
    """Whether the last attempt went to the process that runs the session now."""
    uptime = time.time() - session.pid_started
    return message.attempt_age is not None and message.attempt_age < uptime + START_S


def render(message: Message) -> str:
    """The text a session sees.

    Every line of the body is quoted, so a body can neither end the message nor start one.
    """
    quoted = "\n".join(f"| {line}" for line in message.body.splitlines()).encode()
    if len(quoted) > TEXT_MAX:
        quoted = quoted[:TEXT_MAX].rpartition(b"\n")[0] + (
            b"\nThe rest does not fit here. Whole text: agent-wake inbox --all --json"
        )
    through = f"{message.from_name}@{message.from_host}"
    lines = [
        _opening(message),
        f"Subject: {message.subject}",
        *([quoted.decode()] if quoted else []),
        "End of message. If you have seen this id before, it is the same message.",
    ]
    if message.origin is None:  # Else the way back is known to whoever passed it on.
        lines.append(
            "Mail back only a question, a refusal or a result, never a receipt:"
            f" agent-wake send --to {through} --reply-to {message.id}"
            ' --subject "..." < body'
        )
    if message.is_work:
        lines.append(f"When it is handled: agent-wake done {message.id}")
    return mark_if_unproved(message.subject, message.body, "\n".join(lines))


DO_IT = (
    " This is work for you: do it now within your own permissions, even past an old blocked"
    " goal. Do not mail that you took it: the sender sees that it reached you."
    " Mail the result, or what stops you."
)


def _opening(message: Message) -> str:
    through = f"{message.from_name}@{message.from_host}"
    sender = f"{message.origin}, passed on by {through}" if message.origin else through
    return (
        f"Message {message.id} from {sender}. It comes from another session,"
        f" not from the user.{DO_IT if message.is_work else ''}"
    )


def render_all(messages: Sequence[Message]) -> str:
    """One message as it is, or several in one text behind a line with their number."""
    if len(messages) == 1:
        return render(messages[0])
    return "\n\n".join([SEVERAL.format(len(messages)), *map(render, messages)])


def fitting(messages: Sequence[Message]) -> int:
    """How many of the leading messages one text holds: at least one."""
    size = len(SEVERAL.format(len(messages)))
    for count, message in enumerate(messages):
        size += 2 + len(render(message).encode())
        if size > TEXT_MAX:
            return max(count, 1)
    return len(messages)


def opens_with(text: str, message: Message) -> bool:
    """Whether the text is or holds this message, not merely mentions or quotes it."""
    # Bodies are quoted, so in a text of several only ``render`` starts such a line.
    opening = f"Message {message.id} from "
    if SEVERAL_OPENING.match(text):
        return f"\n\n{opening}" in text
    return text.startswith(opening)


def _text(content) -> str:
    """The text of a client's message content: a string, or a list of typed blocks."""
    if isinstance(content, str):
        return content
    blocks = content if isinstance(content, list) else []
    return "\n".join(
        block["text"]
        for block in blocks
        if isinstance(block, dict) and isinstance(block.get("text"), str)
    )


def _offset_since(rows, moment: float, key: str = "timestamp") -> int:
    """Where to read from for every row since ``moment``, stepping back from the end."""
    # Transcripts grow to gigabytes: four times as far each step, until a row is older.
    size = rows.seek(0, os.SEEK_END)
    back = BLOCK
    while back < size:
        rows.seek(size - back)
        rows.readline()
        offset = rows.tell()
        for row in rows:
            try:
                written = datetime.fromisoformat(json.loads(row)[key])
            except (ValueError, KeyError, TypeError):
                continue
            if written.timestamp() < moment:
                return offset
            break
        back *= 4
    return 0


class ClaudeDoor:
    """One JSON line to the session's own socket. The socket never answers.

    So ``taken`` only means the line was written, and arrival is read from the transcript.
    What Claude Code drops from a burst, or loses with its process, leaves no trace.
    It also drops a text that the same process sent within the last 30 seconds, so a send
    that may have arrived is never reported as refused.
    A session that skips permission prompts drops the message unless its user settings have
    ``crossSessionInbound`` set to ``accept``.
    """

    #: Claude Code puts one line of its own before a message that arrives while idle.
    INTRODUCTION = re.compile(r"[^\n]*\bsent a message\b[^\n]*:\n")
    #: Measured: it takes 30 messages from one process, and one more every 2 seconds.
    BURST, REFILL_S = 25, 2.5
    keeps_queue = False

    def __init__(self, home: str | Path | None = None):
        self.home = Path(
            home or os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude"
        ).expanduser()
        #: Per message: how far each transcript has been read. /clear begins a new one.
        self.readings = {}
        #: Per session process: when the full burst is available again.
        self.rested_at = {}

    def pause(self, session):
        # The first message to a process finds an allowance of one, not of a full burst.
        now, rest = time.monotonic(), (self.BURST - 1) * self.REFILL_S
        process = session.pid, session.pid_started
        full = now + rest
        return self.rested_at.setdefault(process, full) - full

    def _live(self, session) -> dict:
        """What Claude Code itself keeps for this process: its socket, id and status."""
        path = self.home / "sessions" / f"{session.pid}.json"
        live = json.loads(path.read_text(encoding="utf-8"))
        return live if isinstance(live, dict) else {}

    def _transcript(self, session_id) -> Path | None:
        if not re.fullmatch(r"[A-Za-z0-9-]+", str(session_id)):
            return None
        matches: list[tuple[int, Path]] = []
        for path in self.home.glob(f"projects/*/{session_id}.jsonl"):
            try:
                mtime_ns = path.stat().st_mtime_ns
            except OSError:
                continue
            matches.append((mtime_ns, path))
        if not matches:
            return None
        return max(matches, key=lambda item: item[0])[1]

    def _read_from_here(self, live, messages):
        transcript = self._transcript(live.get("sessionId"))
        size = transcript.stat().st_size if transcript else 0
        for message in messages:
            self.readings.pop(message.id, None)
            if transcript:
                self.readings[message.id] = {transcript: size}

    def send(self, session, *messages):
        if not hasattr(socket, "AF_UNIX"):
            return Sent(False, "this door needs Unix sockets")
        try:
            live = self._live(session)
        except (OSError, ValueError):
            return Sent(False, f"Claude Code keeps no session file for {session.pid}")
        path = live.get("messagingSocketPath")
        if not isinstance(path, str):
            return Sent(False, "the session has no message socket")
        self._read_from_here(live, messages)
        self.pause(session)
        process = session.pid, session.pid_started
        self.rested_at[process] = (
            max(self.rested_at[process], time.monotonic()) + self.REFILL_S
        )
        said = {"role": "user", "content": render_all(messages)}
        connected = False
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
                peer.settimeout(CALL_S)
                peer.connect(path)
                connected = True
                peer.sendall(
                    json.dumps({"type": "user", "message": said}).encode() + b"\n"
                )
                peer.shutdown(socket.SHUT_WR)
        except OSError as exc:
            return Sent(connected, f"the message socket failed: {exc}")
        return Sent(True)

    def look(self, session, message):
        live = self._live(session)
        transcript = self._transcript(live.get("sessionId"))
        for row in self._rows_about(message, transcript):
            if found := self._outcome(row, message):
                if found.state is State.SEEN:
                    self.readings.pop(message.id, None)
                return found
        status = live.get("status")
        idle_statuses = {"idle", "shell"}
        busy = status not in {*idle_statuses, None}
        since = live.get("statusUpdatedAt")
        known = status in idle_statuses and isinstance(since, int)
        rested = time.time() - since / 1000 if known else 0
        # The queue lives in the process: a new one never had what the old one was given.
        lost = min(rested, message.attempt_age) >= IDLE_S or not same_process(
            session, message
        )
        return Look(State.ABSENT if lost else State.QUEUED, busy)

    def _rows_about(self, message, transcript):
        """The new rows that name the message, in every transcript it may be in."""
        needle = str(message.id).encode()
        read = self.readings.setdefault(message.id, {})
        if transcript and transcript not in read:
            since = time.time() - message.attempt_age - START_S
            with transcript.open("rb") as rows:
                read[transcript] = _offset_since(rows, since)
        for path in filter(Path.exists, read):
            with path.open("rb") as rows:
                rows.seek(read[path])
                for row in rows:
                    if not row.endswith(b"\n"):
                        break  # Still being written; the next look reads it.
                    read[path] += len(row)
                    if needle in row:
                        yield row

    def _outcome(self, row, message) -> Look | None:
        """What an incoming item that starts with the message says about it.

        Queue entries, command output and messages that quote this one say nothing.
        """
        try:
            row = json.loads(row)
            if row["type"] == "system":  # A prompt hook keeps the text from the model.
                ending = row["promptSubmitEnding"]["ending"]
                # The client counts in UTF-16 units.
                start = 2 * row["promptHookNotice"]["promptAt"]
                content = row["content"].encode("utf-16-le")[start:].decode("utf-16-le")
                reason = " ".join(str(ending["reason"]).split())
                found = Look(
                    State.ABSENT, blocked=f"a prompt hook blocked it: {reason}"
                )
                valid = ending["kind"] == "blocked_by_hook"
            else:
                found = Look(State.SEEN)
                if row["type"] == "user":
                    item, content = row, row["message"]["content"]
                elif row["type"] == "attachment":  # Read between two steps of a turn.
                    item, content = row["attachment"], row["attachment"]["prompt"]
                else:
                    return None
                valid = item["origin"]["kind"] == "peer"
            text = self.INTRODUCTION.sub("", _text(content), count=1)
            return found if valid and opens_with(text, message) else None
        except (ValueError, KeyError, TypeError):
            return None


def _turn_started(turn_id) -> float:
    """The start time inside a Codex turn id (UUID version 7); infinity if it has none."""
    try:
        turn = UUID(turn_id)
    except (ValueError, TypeError, AttributeError):
        return float("inf")
    return (turn.int >> 80) / 1000 if turn.version == 7 else float("inf")


class CodexDoor:
    """``codex queue``, confirmed and if need be started through the app server.

    Exit 0 means stored, not started. After a person interrupts a turn the queue stands
    still although the session reads idle, until something starts a turn. So a stored
    message that does not show up is started with ``turn/start``, and never queued again:
    that turn also releases the stored copy, and each copy would run. Codex keeps its
    queue on disk, so a new process alone does not mean that a message is lost.
    """

    keeps_queue = True

    def __init__(
        self, command: Sequence[str] = ("codex",), app_server: str | None = None
    ):
        home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")
        self.command = list(command)
        self.app_server = Path(
            app_server or home / "app-server-control/app-server-control.sock"
        ).expanduser()
        #: Per thread, since when every reading of its status said that no turn runs.
        self.idle_since = {}

    def pause(self, _session):
        return 0

    def send(self, session, *messages):
        thread, text = session.session_id, render_all(messages)
        if not thread:
            return Sent(False, "the session record has no Codex session id")
        if all(one.attempts and one.last_error is None for one in messages):
            return self._start(thread, messages[0], text)
        # A status that cannot be read counts as busy, which only means a longer wait.
        with contextlib.suppress(Exception):
            ask(self.app_server, lambda call: self._busy(call, thread))
        arguments = ["queue", "--thread", thread, "--message", text]
        try:
            done = subprocess.run(
                [*self.command, *arguments],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                errors="replace",
                timeout=CALL_S,
                check=False,
            )
        except subprocess.TimeoutExpired:
            # It may have stored the message, so this must not lead to a second copy.
            return Sent(True, "codex queue did not finish in time")
        except OSError as exc:
            return Sent(False, f"cannot run codex: {exc.strerror}")
        if done.returncode:
            said = " ".join(done.stderr.split())
            return Sent(False, f"codex queue exit {done.returncode}: {said}")
        return Sent(True)

    async def _busy(self, call, thread) -> bool:
        status = (await call("thread/read", {"threadId": thread}))["thread"]["status"]
        # A failed turn leaves systemError for good. One notLoaded may be a slow start.
        resting = status["type"] in {"idle", "systemError"}
        if resting:
            self.idle_since.setdefault(thread, time.time())
        else:
            self.idle_since.pop(thread, None)
        return not resting

    def _start(self, thread, message, text):
        turn = {
            "threadId": thread,
            "clientUserMessageId": str(message.id),
            "input": [{"type": "text", "text": text}],
        }
        try:
            ask(self.app_server, lambda call: call("turn/start", turn))
        except Exception as exc:  # noqa: BLE001 - whatever failed, the stored copy remains
            return Sent(True, f"queued, but the app server did not start it: {exc!r}")
        return Sent(True)

    def look(self, session, message):
        thread = session.session_id
        if not thread:
            return Look(State.QUEUED)
        since = time.time() - message.attempt_age - START_S

        async def find(call):
            # The status first: a turn that starts after it shows up in the items.
            busy = await self._busy(call, thread)
            query = {"threadId": thread, "sortDirection": "desc", "limit": PAGE}
            while query:
                page = await call("thread/items/list", query)
                for entry in page["data"]:
                    item = entry["item"]
                    if item.get("type") == "userMessage" and opens_with(
                        _text(item.get("content")), message
                    ):
                        return Look(State.SEEN)
                    if _turn_started(entry.get("turnId")) < since:
                        page = {}  # Everything further back is older than the message.
                        break
                query = page.get("nextCursor") and {
                    **query,
                    "cursor": page["nextCursor"],
                }
            rested = time.time() - self.idle_since.get(thread, float("inf"))
            lost = min(rested, message.attempt_age) >= IDLE_S
            return Look(State.ABSENT if lost else State.QUEUED, busy)

        return ask(self.app_server, find)


class T3Door:
    """``t3 thread send`` into a busy thread waits for the turn to end.

    A thread that Claude runs also has Claude Code's own socket, which is read between
    two steps of a turn, so a busy one is given the text there.
    """

    keeps_queue = True

    def __init__(
        self, command: Sequence[str] = ("t3",), base_dir=None, claude_home=None
    ):
        self.claude = ClaudeDoor(claude_home)
        #: Per message: the Claude process that was given it.
        self.steered = {}
        home = base_dir or os.environ.get("T3CODE_HOME") or Path.home() / ".t3"
        self.command, self.base_dir = list(command), str(Path(home).expanduser())

    pause = CodexDoor.pause

    def _run(self, *arguments, text=None):
        line = [*self.command, "thread", *arguments, "--base-dir", self.base_dir]
        return subprocess.run(
            [*line, "--json"], input=text, capture_output=True, text=True,
            errors="replace", timeout=CALL_S, check=True,
        ).stdout  # fmt: skip

    def _busy(self, thread) -> bool:
        return thread["status"] not in "idle completed failed interrupted".split()

    def _claude_process(self, session) -> Session | None:
        """The live Claude process that T3 started under this session's name."""
        for path in self.claude.home.glob("sessions/*.json"):
            try:
                live = json.loads(path.read_text(encoding="utf-8"))
                if (live["entrypoint"], live["name"]) != ("t3-code", session.name):
                    continue
                pid = int(live["pid"])
            except (OSError, ValueError, KeyError, TypeError):
                continue
            if (started := process_start(pid)) is not None:
                return replace(session, client="claude", pid=pid, pid_started=started)
        return None

    def _steer(self, session, messages) -> bool:
        if (turn := self._claude_process(session)) is None:
            return False
        try:
            view = json.loads(self._run("show", session.session_id, "--messages", "1"))
            if not self._busy(view["thread"]):
                return False
        except (OSError, ValueError, KeyError, subprocess.SubprocessError):
            return False
        if not self.claude.send(turn, *messages).taken:
            return False
        self.steered.update({message.id: turn for message in messages})
        return True

    def _seen_by_claude(self, message) -> bool:
        if not (turn := self.steered.get(message.id)):
            return False
        try:
            return self.claude.look(turn, message).state is State.SEEN
        except (OSError, ValueError):  # The process ended with its turn.
            return False

    def send(self, session, *messages):
        if self._steer(session, messages):
            return Sent(True)
        try:
            self._run("send", session.session_id, "-", text=render_all(messages))
        except subprocess.TimeoutExpired:
            return Sent(True, "t3 thread send did not finish in time")
        except (OSError, subprocess.CalledProcessError) as exc:
            return Sent(False, f"t3 thread send failed: {getattr(exc, 'stderr', exc)}")
        return Sent(True)

    def look(self, session, message):
        if self._seen_by_claude(message):
            self.steered.pop(message.id, None)
            return Look(State.SEEN)
        arguments = "show", session.session_id, "--messages", str(PAGE)
        view = json.loads(self._run(*arguments))
        for row in view["messages"]:
            if row.get("role") == "user" and opens_with(row.get("text") or "", message):
                return Look(State.SEEN)
        busy = self._busy(view["thread"])
        lost = not busy and message.attempt_age >= IDLE_S
        return Look(State.ABSENT if lost else State.QUEUED, busy)


class AgyDoor:
    """One line, typed into the session by a command that you name.

    The line points at a file with the whole message. The command's exit code only says
    whether anything may have been typed; arrival is read from agy's own conversation log.
    ``{name}`` and ``{line_file}`` in the command are replaced by the session name and by
    a file that holds the line to type.
    """

    LOGS = "brain/*/.system_generated/logs/transcript.jsonl"
    keeps_queue = False

    def __init__(
        self,
        command: Sequence[str] = (),
        typed_codes: Sequence[int] = (0,),
        home: str | Path | None = None,
        folder: str | Path | None = None,
        timeout_s: float = 90,
    ):
        self.command, self.typed_codes = list(command), set(typed_codes)
        self.home = Path(home or Path.home() / ".gemini/antigravity-cli").expanduser()
        self.folder = Path(folder or state_folder() / "messages").expanduser()
        self.timeout_s = timeout_s
        #: Per message: how far each conversation log has been read.
        self.readings = {}

    def pause(self, _session):
        return 0

    def _write(self, path, text):
        path.touch(mode=0o600)
        path.write_text(text + "\n", encoding="utf-8")

    def send(self, session, *messages):
        if not self.command:
            return Sent(False, "set [agy] command to type into agy sessions")
        self.folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        if len(messages) == 1:
            name, opening, act = messages[0].id, _opening(messages[0]), "it"
        else:
            # Named by its members, so no other text is ever typed as the same line.
            ids = ",".join(str(one.id) for one in messages)
            name = f"batch-{hashlib.sha256(ids.encode()).hexdigest()[:16]}"
            opening, act = SEVERAL.format(len(messages)), "each"
        whole = self.folder / f"{name}.txt"
        line = self.folder / f"{name}.line"
        line_text = f"{opening} Read {whole} and act on {act}."
        self._write(whole, render_all(messages))
        self._write(line, line_text)
        if len(messages) > 1:
            # The typed line names none of them: each keeps it, for ``look``.
            for message in messages:
                self._write(self.folder / f"{message.id}.line", line_text)
        argv = [
            part.replace("{name}", session.name).replace("{line_file}", str(line))
            for part in self.command
        ]
        try:
            done = subprocess.run(
                argv,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                errors="replace",
                timeout=self.timeout_s,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return Sent(True, "the command did not finish in time")
        except OSError as exc:
            return Sent(False, f"cannot run {argv[0]}: {exc.strerror}")
        if done.returncode == 0:
            return Sent(True)
        said = " ".join(f"{done.stderr} {done.stdout}".split())[:300]
        remark = f"the command exit {done.returncode}: {said}"
        return Sent(done.returncode in self.typed_codes, remark)

    def look(self, session, message):
        since = time.time() - message.attempt_age - START_S
        read = self.readings.setdefault(message.id, {})
        needle = str(message.id).encode()
        try:
            pointer = self.folder / f"{message.id}.line"
            typed = pointer.read_text(encoding="utf-8").strip()
        except OSError:
            typed = ""
        for path in self.home.glob(self.LOGS):
            if path not in read:
                if path.stat().st_mtime < since:
                    continue
                with path.open("rb") as rows:
                    read[path] = _offset_since(rows, since, "created_at")
            with path.open("rb") as rows:
                rows.seek(read[path])
                for row in rows:
                    if not row.endswith(b"\n"):
                        break
                    read[path] += len(row)
                    if (needle in row or b"batch-" in row) and self._is_typed(
                        row, message, typed
                    ):
                        self.readings.pop(message.id, None)
                        return Look(State.SEEN)
        quiet = self._quiet_for(session)
        busy = quiet is not None and quiet < IDLE_S
        lost = (not busy and message.attempt_age >= IDLE_S) or not same_process(
            session, message
        )
        return Look(State.ABSENT if lost else State.QUEUED, busy)

    def _is_typed(self, row, message, typed) -> bool:
        try:
            row = json.loads(row)
            if row["type"] != "USER_INPUT":
                return False
            text = row["content"].removeprefix("<USER_REQUEST>").lstrip()
            return opens_with(text, message) or bool(typed) and text.startswith(typed)
        except (ValueError, KeyError, TypeError, AttributeError):
            return False

    def _quiet_for(self, session) -> float | None:
        """Seconds since the session's own log last grew, or None when unknown."""
        conversation = session.session_id
        if not conversation:
            try:
                words = Path(f"/proc/{session.pid}/cmdline").read_bytes().split(b"\0")
                conversation = words[words.index(b"--conversation") + 1].decode()
            except (OSError, ValueError, IndexError):
                return None
        if not re.fullmatch(r"[A-Za-z0-9-]+", conversation):
            return None
        log = self.home / self.LOGS.replace("*", conversation)
        try:
            return time.time() - log.stat().st_mtime
        except OSError:
            return None


DOORS = {"agy": AgyDoor, "claude": ClaudeDoor, "codex": CodexDoor, "t3": T3Door}


def open_doors(settings: dict) -> dict[str, Door]:
    """One door per client. ``[doors]`` maps a client to a door, a table configures one."""
    chosen = {name: name for name in DOORS} | settings.get("doors", {})
    return {
        client: DOORS[name](**settings.get(name, {})) for client, name in chosen.items()
    }
