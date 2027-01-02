"""Messages between sessions on different hosts, kept in one PostgreSQL table.

A message is one row. ``send`` stores it, the receiver on the addressed host hands it to
the session, and ``delivered_at`` is set once the text is in that session's conversation.
There is no copy on the sender's side: a message that was not stored was not sent.
"""

from __future__ import annotations

import os
import time
import tomllib
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4, uuid5

from ..config import overlay_path
from ..waiting import wait_readable
from .approval_proof import missing_approval_proof
from .exchange import configure, message_item
from .store import (
    Address,
    HostHealth,
    Message,
    PostgresStore,
    Refused,
    Stored,
    Unavailable,
)

#: How long a write is tried again, with the same id, before the caller is told.
PATIENCE_S = 30
#: Address, certificate and time limits are in this libpq service, outside the code.
DATABASE = "service=agent-wake"
KEYS = {"database", "doors", "agy", "codex", "claude", "exchange"}


def settings(environ=None) -> dict:
    """The config file ``agent-wake/mail.toml``; ``AGENT_WAKE_MAIL_CONFIG`` names another."""
    env = os.environ if environ is None else environ
    path = Path(
        env.get("AGENT_WAKE_MAIL_CONFIG")
        or overlay_path(env, name="agent-wake/mail.toml")
    )
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        document = {}
    except (OSError, ValueError):
        # The file may hold a password, so the parser's own words are not repeated.
        raise Refused(f"cannot read the mail config at {path}") from None
    if unknown := set(document) - KEYS:
        raise Refused(f"unknown keys in {path}: {', '.join(sorted(unknown))}")
    return {"database": DATABASE, **document}


def ask(operation, *, patience: float = 0, **connection):
    """Run ``operation(store)`` on its own connection, again until ``patience`` is spent."""
    database = settings()["database"]
    deadline = time.monotonic() + patience
    delay, unsure = 1, False
    while True:
        try:
            with PostgresStore.connect(database, **connection) as store:
                return operation(store)
        except Unavailable as exc:
            unsure = unsure or exc.unsure
            if deadline - time.monotonic() <= delay:
                raise Unavailable(str(exc), unsure=unsure) from exc
        wait_readable((), delay)
        delay = min(delay * 2, 8)


def send(
    to: Sequence[Address],
    subject: str,
    body: str,
    *,
    sender: str,
    work: bool = False,
    reply_to: UUID | None = None,
    origin: str | None = None,
    id: UUID | None = None,
    urgent: bool = False,
    replaces: Sequence[UUID] = (),
) -> list[Stored]:
    """Store one message per address, all or none. Repeating a send with its id is safe.

    A message for a host of the other group first passes the content check, and
    ``urgent`` asks the exchanger not to wait for its next sweep.
    """
    if missing := missing_approval_proof(subject, body):
        raise Refused(
            "unproved approval: owner-approval claims require an exact quote, "
            f"time (YYYY-MM-DD), and source location (missing: {', '.join(missing)})"
        )
    head = f"Replaces: {', '.join(map(str, replaces))}\n\n" if replaces else ""
    body = head + body
    base = id or uuid4()
    # Several rows cannot share one id, so each address gets its own, the same every time.
    ids = [base if len(to) == 1 else uuid5(base, str(address)) for address in to]
    rows = [
        Message(
            id=row_id,
            from_name=sender,
            to_host=address.host,
            to_name=address.name,
            subject=subject,
            body=body,
            reply_to=reply_to,
            is_work=work,
            origin=origin,
        )
        for row_id, address in zip(ids, to, strict=True)
    ]
    exchange = configure(settings())
    far = [row for row in rows if exchange and row.to_host in exchange.far_hosts]

    def store_them(store):
        if far:
            now = datetime.now(UTC)
            items = [message_item(row, store.host, now) for row in far]
            verdicts = exchange.judge(
                [("message", one, one["from"], [one["to"]]) for one in items]
            )
            for item, refusal in zip(items, verdicts, strict=True):
                if refusal:
                    raise Refused(f"not sent to {item['to']}: {refusal.reason}")
        stored = store.send(rows)
        if far and urgent:
            store.ring_exchange()
        return stored

    return ask(store_them, patience=PATIENCE_S)


def done(id: UUID, result: str | None = None) -> None:
    """The receiving session has handled this message."""
    ask(lambda store: store.finish(id, result, delivered=True), patience=PATIENCE_S)


def close(id: UUID, reason: str) -> None:
    """Finish a message that cannot be delivered."""

    def finish(store):
        store.finish(id, reason, delivered=False)

    try:
        ask(finish, patience=PATIENCE_S)
    except Refused:
        # Mail for the other group is closed with the login of the host it is for.
        exchange = configure(settings())
        for login in exchange.logins.values() if exchange else ():
            try:
                with PostgresStore.connect(login) as store:
                    return finish(store)
            except Refused:
                continue
        raise


def inbox(name: str, *, open_only: bool = True) -> list[Message]:
    return ask(lambda store: store.inbox(name, open_only=open_only))


def sent(name: str) -> list[Message]:
    return ask(lambda store: store.sent(name))


def health() -> list[HostHealth]:
    return ask(lambda store: store.health())
