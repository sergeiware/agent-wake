"""The mail commands: send, done, close, inbox, sent, health, sessions and receive."""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import asdict, is_dataclass
from uuid import UUID, uuid4

from .. import mail
from .doors import open_doors
from .exchange import configure
from .exchange import serve as serve_exchange
from .receive import serve
from .sessions import Records
from .approval_proof import UNPROVED_BANNER, missing_approval_proof
from .store import (
    RECEIVER,
    Address,
    MailError,
    PostgresStore,
    Refused,
    Unavailable,
)

LATE, REFUSED, UNCONFIRMED = 1, 2, 3


def _address(text):
    try:
        return Address.parse(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def add_parsers(commands):
    def add(name, run, help):
        parser = commands.add_parser(name, help=help, description=help)
        parser.set_defaults(run=run)
        return parser

    send = add("send", _send, "store a message for a session, body on standard input")
    send.add_argument(
        "--to",
        type=_address,
        action="append",
        required=True,
        metavar="NAME@HOST",
        help="the session to send to; repeat it for several",
    )
    send.add_argument("--subject", required=True, help="one line, up to 200 characters")
    send.add_argument(
        "--from", dest="sender", help="default: the session in AGENT_WAKE_SESSION"
    )
    send.add_argument("--work", action="store_true", help="ask for a report when done")
    send.add_argument(
        "--urgent",
        action="store_true",
        help="for the other group: do not wait for the next sweep",
    )
    send.add_argument(
        "--reply-to", type=UUID, metavar="ID", help="the message that this answers"
    )
    send.add_argument("--replaces", type=UUID, action="append", help="closes ID")
    send.add_argument(
        "--origin", metavar="NAME@HOST", help="who wrote it, when you only pass it on"
    )
    send.add_argument("--id", type=UUID, help="repeat an earlier send with its id")
    done = add("done", _done, "report that a message has been handled")
    done.add_argument("id", type=UUID, help="the id in the message")
    done.add_argument("--result", help="what came of it, for the sender")
    close = add("close", _close, "finish a message that cannot be delivered")
    close.add_argument("id", type=UUID, help="as listed by inbox")
    close.add_argument("--reason", required=True, help="why, for the sender")
    inbox = add("inbox", _inbox, "list a session's open messages")
    inbox.add_argument("--all", action="store_true", help="finished ones as well")
    sent = add("sent", _sent, "list a session's sent messages and what became of them")
    for parser in (inbox, sent):
        parser.add_argument("--name", help="default: AGENT_WAKE_SESSION")
    health = add(
        "health", _health, "each host's receiver and oldest mail; exit 1 if any is late"
    )
    for parser in (send, inbox, sent, health):
        parser.add_argument("--json", action="store_true", help="print JSON")
    sessions = add("sessions", _sessions, "list sessions on every host")
    sessions.add_argument(
        "--json", action="store_true", required=True, help="print JSON"
    )
    session = add("session", None, "write or retire a session record")
    actions = session.add_subparsers(dest="action", metavar="ACTION", required=True)
    up = actions.add_parser("up", help="record the process that runs a session")
    up.set_defaults(run=_session_up)
    up.add_argument("name", help="the session's name on this host")
    up.add_argument(
        "--client", required=True, help="which program it runs: claude, codex, t3"
    )
    up.add_argument("--pid", type=int, required=True, help="process id of the client")
    up.add_argument("--session-id", help="the client's own id for the session")
    up.add_argument("--pane", help="terminal pane, kept as a note")
    retire = actions.add_parser("retire", help="close a name for new mail")
    retire.set_defaults(run=_session_retire)
    retire.add_argument("name", help="the session's name on this host")
    add("receive", _receive, "hand this host's messages to its sessions, until stopped")
    add("exchange", _exchange, "carry mail to and from the other group, until stopped")


def _print_json(value):
    def plain(item):
        return asdict(item) if is_dataclass(item) else str(item)

    print(json.dumps(value, default=plain, indent=2))


def _me(given):
    name = given or os.environ.get("AGENT_WAKE_SESSION")
    if not name:
        raise Refused("name the session: AGENT_WAKE_SESSION is not set")
    return name


def _send(args):
    sender = _me(args.sender)
    try:
        body = sys.stdin.buffer.read().decode("utf-8")
    except UnicodeDecodeError:
        raise Refused("the body is not UTF-8 text") from None
    message_id = args.id or uuid4()
    try:
        stored = mail.send(
            args.to,
            args.subject,
            body,
            sender=sender,
            work=args.work,
            reply_to=args.reply_to,
            origin=args.origin,
            id=message_id,
            urgent=args.urgent,
            replaces=args.replaces or (),
        )
    except Unavailable as exc:
        fate = "it may be stored" if exc.unsure else "not sent"
        sys.stderr.write(
            f"agent-wake: {fate}: {exc}\n"
            f"Send it again with --id {message_id}; that never makes a second copy.\n"
        )
        return UNCONFIRMED
    if args.json:
        _print_json(stored)
        return 0
    for one in stored:
        note = "" if one.running else "  (not running now; kept until it starts)"
        print(f"{one.id} {one.to}{note}")
    return 0


def _done(args):
    mail.done(args.id, args.result)
    return 0


def _close(args):
    mail.close(args.id, args.reason)
    return 0


def _fate(message):
    if message.finished_at and not message.delivered_at:
        return f"closed, not delivered ({message.result})"
    if message.finished_at:
        return "finished"
    if message.delivered_at:
        return "delivered"
    if message.queued_at:
        return "queued in a busy session"
    return f"waiting ({message.last_error})" if message.last_error else "waiting"


def _inbox(args):
    messages = mail.inbox(_me(args.name), open_only=not args.all)
    if args.json:
        _print_json(messages)
        return 0
    for one in messages:
        flag = (
            f"  [{UNPROVED_BANNER}]"
            if missing_approval_proof(one.subject, one.body)
            else ""
        )
        print(
            f"{one.id} from {one.from_name}@{one.from_host}  {_fate(one)}  {one.subject}{flag}"
        )
    return 0


def _sent(args):
    messages = mail.sent(_me(args.name))
    if args.json:
        _print_json(messages)
        return 0
    for one in messages:
        print(f"{one.id} to {one.to_name}@{one.to_host}  {_fate(one)}  {one.subject}")
    return 0


def _health(args):
    hosts = mail.health()
    code = LATE if any(one.late for one in hosts) else 0
    if args.json:
        _print_json(hosts)
        return code
    for one in hosts:
        parts = ["receiver connected" if one.receiver else "NO RECEIVER"]
        if one.waiting_for:
            parts.append(f"{one.waiting_for} waits for {one.waiting_seconds} s")
        if one.held_for:
            parts.append(f"mail for {one.held_for} is held for {one.held_seconds} s")
        print(f"{one.host}  {'LATE' if one.late else 'ok'}  {'; '.join(parts)}")
    return code


def _session_up(args):
    Records().up(
        args.name, args.client, args.pid, session_id=args.session_id, pane=args.pane
    )
    return 0


def _sessions(_args):
    _print_json(mail.ask(PostgresStore.sessions, connect_timeout=4))
    return 0


def _session_retire(args):
    records = Records()
    if not mail.ask(
        lambda store: store.retire(args.name, lambda: records.remove(args.name)),
        patience=mail.PATIENCE_S,
    ):
        raise Refused(f"there is no session {args.name}")
    return 0


def _receive(_args):
    settings = mail.settings()
    try:
        doors = open_doors(settings)
    except (KeyError, TypeError, AttributeError) as exc:
        raise Refused(f"the door settings are wrong: {exc}") from None
    serve(
        lambda: PostgresStore.connect(settings["database"], program=RECEIVER),
        Records(),
        doors,
    )


def _exchange(_args):
    settings = mail.settings()
    serve_exchange(configure(settings), settings["database"])


def run(args):
    try:
        return args.run(args)
    except Refused as exc:
        sys.stderr.write(f"agent-wake: refused: {exc}\n")
        for address in exc.known:
            sys.stderr.write(f"  known session: {address}\n")
        for one in exc.held:
            sys.stderr.write(
                f"  {one.id} from {one.from_name}@{one.from_host}  {one.subject}\n"
            )
        return REFUSED
    except Unavailable as exc:
        sys.stderr.write(f"agent-wake: cannot reach the message database: {exc}\n")
        return UNCONFIRMED
    except MailError as exc:
        sys.stderr.write(f"agent-wake: {exc}\n")
        return 1
    except KeyboardInterrupt:
        return 130
