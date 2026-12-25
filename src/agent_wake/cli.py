"""The ``agent-wake`` command port."""

import argparse
import re
import sys
import time
from pathlib import Path

from . import __version__, fallback, pickup, service
from .events import Event, write_record
from .mail import cli as mail_cli
from .targets import SessionTarget, safe_identity

#: An event kind, as the ``agent-wake/intake/1`` record spells its kind field.
KIND = re.compile(r"[A-Za-z0-9_-]+\Z")


def _parser():
    parser = argparse.ArgumentParser(
        prog="agent-wake",
        description="Route events to AI coding sessions and wake them.",
    )
    parser.add_argument(
        "--version", action="version", version=f"agent-wake {__version__}"
    )
    commands = parser.add_subparsers(dest="command", metavar="COMMAND")
    events = commands.add_parser("events", help="write event records")
    actions = events.add_subparsers(dest="action", metavar="ACTION")
    write = actions.add_parser(
        "write",
        help="write one event record addressed to a session",
        description="Write one event record under ROOT, atomically, and print its path.",
    )
    write.add_argument(
        "--root", required=True, type=Path, help="directory to write into"
    )
    write.add_argument("--kind", required=True, help="event kind, [A-Za-z0-9_-]+")
    write.add_argument(
        "--subject", required=True, help="the session slug the event is for"
    )
    service.add_parser(commands)
    fallback._add_parser(commands)
    pickup.add_parser(commands)
    mail_cli.add_parsers(commands)
    return parser, events


def _refuse(field, reason):
    sys.stderr.write(f"agent-wake: invalid {field}: {reason}\n")
    return 2


def events_write(root, kind, subject):
    """Write one event record under ``root`` the way ``write_record`` does; return its path."""
    event = Event(
        kind,
        subject,
        str(time.time_ns()),
        SessionTarget(subject),
        observed_at=time.time(),
    )
    path = Path(root) / f"{event.identity}.json"
    write_record(path, event.as_record())
    return path


def main(argv=None):
    parser, events = _parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help(sys.stderr)
        return 2
    if hasattr(args, "run"):
        return mail_cli.run(args)
    if args.command == "service":
        return service.run(args)
    if args.command == "fallback":
        return fallback._run(args)
    if args.command == "pickup":
        return pickup.run(args)
    if args.action is None:
        events.print_help(sys.stderr)
        return 2
    if not KIND.fullmatch(args.kind):
        return _refuse("kind", "must match [A-Za-z0-9_-]+")
    try:
        safe_identity(args.subject)
    except ValueError:
        return _refuse("subject", "must match [A-Za-z0-9][A-Za-z0-9_-]*")
    try:
        path = events_write(args.root, args.kind, args.subject)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f"agent-wake: cannot write the record: {exc}\n")
        return 1
    print(path)
    return 0
