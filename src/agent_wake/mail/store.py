"""The message table: every statement this package runs against it."""

from __future__ import annotations

import os
import re
import socket
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from ..waiting import wait_readable

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
#: The driver does not read this one limit from a service file; the others it does.
CONNECT_S = 10
#: Apple's tcp_user_timeout, which libpq does not know: option and seconds.
TCP_RXT_CONNDROPTIME = 0x80, 30
NO_SUCH_SESSION = "messages_to_host_to_name_fkey"
REASONS = {
    NO_SUCH_SESSION: "there is no such session",
    "messages_subject_check": "the subject must be one line of 1 to 200 characters",
    "messages_body_check": "the body is larger than 64 KiB",
    "messages_origin_check": "the origin is not NAME@HOST",
    "messages_from_name_check": "the sender's name is not a session name",
}


class MailError(Exception):
    """Something the person or program that asked has to know."""


class Refused(MailError):
    """The request itself is wrong; asking again changes nothing."""

    def __init__(self, reason, *, known=(), held=()):
        super().__init__(reason)
        self.known, self.held = list(known), list(held)


class Unavailable(MailError):
    """The database did not answer. ``unsure``: it may have stored the request anyway."""

    def __init__(self, reason, *, unsure=False):
        super().__init__(reason)
        self.unsure = unsure


@dataclass(frozen=True)
class Address:
    name: str
    host: str

    @classmethod
    def parse(cls, text: str) -> Address:
        name, at, host = text.partition("@")
        if not at or not NAME.match(name) or not NAME.match(host):
            raise ValueError(f"{text!r} is not NAME@HOST")
        return cls(name, host)

    def __str__(self):
        return f"{self.name}@{self.host}"


@dataclass(frozen=True)
class Message:
    id: UUID
    from_name: str
    to_host: str
    to_name: str
    subject: str
    body: str
    reply_to: UUID | None = None
    is_work: bool = False
    #: The true sender, when ``from_name`` only passed the message on from elsewhere.
    origin: str | None = None
    from_host: str | None = None
    created_at: datetime | None = None
    attempts: int = 0
    #: Seconds since the last attempt, by the database's clock.
    attempt_age: float | None = None
    #: Since when the message waits in a session that is busy.
    queued_at: datetime | None = None
    last_error: str | None = None
    delivered_at: datetime | None = None
    finished_at: datetime | None = None
    result: str | None = None


@dataclass(frozen=True)
class Stored:
    id: UUID
    to: Address
    running: bool


@dataclass(frozen=True)
class HostHealth:
    host: str
    receiver: bool
    waiting_seconds: int
    waiting_for: str | None
    held_seconds: int
    held_for: str | None
    late: bool


COLUMNS = """id, from_host, from_name, to_host, to_name, subject, body, reply_to, is_work,
    origin, created_at, attempts, extract(epoch FROM now() - attempted_at)::float8 AS attempt_age,
    queued_at, last_error, delivered_at, finished_at, result"""
WAITING = "delivered_at IS NULL AND finished_at IS NULL"
REPLACE = """UPDATE mail.messages o SET finished_at=now(), result='replaced by '||n.id FROM mail.messages n
 WHERE n.to_host=%s AND n.delivered_at IS NULL AND o.seq<n.seq AND o.finished_at IS NULL AND starts_with(n.body,'Replaces: ') AND strpos(split_part(n.body,E'\\n',1),o.id::text)>0
 AND (o.to_host,o.to_name,o.from_host,o.from_name)=(n.to_host,n.to_name,n.from_host,n.from_name)"""
SENT_FIELDS = "from_name to_host to_name subject body reply_to is_work origin".split()


@contextmanager
def _database():
    """Turn the driver's errors into the two this package has."""
    import psycopg

    try:
        yield
    except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
        raise Unavailable(" ".join(str(exc).split()) or type(exc).__name__) from exc
    except psycopg.Error as exc:
        reason = REASONS.get(exc.diag.constraint_name) or exc.diag.message_primary
        raise Refused(reason or str(exc)) from exc


def _bound_silence_on_macos(connection):
    with socket.socket(fileno=os.dup(connection.fileno())) as wire:
        if wire.family in {socket.AF_INET, socket.AF_INET6}:
            wire.setsockopt(socket.IPPROTO_TCP, *TCP_RXT_CONNDROPTIME)


#: The server gives up a receiver that vanished, and with it its lock, in 85 seconds.
SERVER_LIMITS = {
    "tcp_keepalives_idle": "10",
    "tcp_keepalives_count": "2",
    "tcp_user_timeout": "30000",
}
#: The name by which ``mail.health()`` recognizes a connected receiver.
RECEIVER = "agent-wake-receiver"
#: The bell of the exchanger, which an urgent message rings.
EXCHANGE_BELL = "agent_wake_exchange"


class PostgresStore:
    """One connection, in autocommit. The login decides which host this is."""

    def __init__(self, connection, host):
        self.connection, self.host = connection, host
        self._rung = False
        self._published = None
        #: False for a connection that acts for another host: what it does is no sign
        #: that the host is alive, so only ``seen`` records that.
        self.own_activity = True
        connection.add_notify_handler(self._ring)

    @classmethod
    def connect(
        cls, database: str, *, program="agent-wake", connect_timeout=None
    ) -> PostgresStore:
        try:
            import psycopg
            from psycopg.rows import scalar_row
        except ImportError:
            raise Refused(
                "the PostgreSQL driver is missing: install agent-wake[mail]"
            ) from None

        try:
            psycopg.conninfo.conninfo_to_dict(database)
        except psycopg.ProgrammingError:
            # The driver's message can quote part of the string, and so a password.
            raise Refused("the database setting is not a connection string") from None
        with _database():
            connection = psycopg.connect(
                database,
                autocommit=True,
                connect_timeout=connect_timeout or CONNECT_S,
                application_name=program,
            )
            try:
                if sys.platform == "darwin":
                    _bound_silence_on_macos(connection)
                host = (
                    connection.cursor(row_factory=scalar_row)
                    .execute("SELECT mail.my_host()")
                    .fetchone()
                )
                if host is None:
                    raise Refused("this database login belongs to no host")
                return cls(connection, host)
            except BaseException:
                connection.close()
                raise

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.connection.close()

    def _rows(self, kind, query, values=()):
        from psycopg.rows import class_row

        with self.connection.cursor(row_factory=class_row(kind)) as cursor:
            return cursor.execute(query, values).fetchall()

    # Sending

    def send(self, messages: list[Message]) -> list[Stored]:
        committing = False
        try:
            with _database(), self.connection.transaction():
                stored = [self._add(message) for message in messages]
                committing = True
        except Unavailable as exc:
            exc.unsure = committing
            raise
        except Refused as exc:
            cause = getattr(exc.__cause__, "diag", None)
            if cause and cause.constraint_name in {None, NO_SUCH_SESSION}:
                exc.known = self._known({message.to_host for message in messages})
            raise
        return stored

    def _add(self, message):
        added = self.connection.execute(
            """INSERT INTO mail.messages
                   (id, from_name, to_host, to_name, subject, body, reply_to, is_work, origin)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (id) DO NOTHING RETURNING id""",
            (message.id, *(getattr(message, field) for field in SENT_FIELDS)),
        ).fetchone()
        if added is None:
            # Row security hides another host's message, so no row is also a clash.
            earlier = self._rows(
                Message,
                f"SELECT {COLUMNS} FROM mail.messages WHERE id = %s AND from_host = %s",
                (message.id, self.host),
            )
            if not earlier or any(
                getattr(earlier[0], field) != getattr(message, field)
                for field in SENT_FIELDS
            ):
                raise Refused(f"id {message.id} already belongs to another message")
        state = self.connection.execute(
            "SELECT state FROM mail.sessions WHERE host = %s AND name = %s",
            (message.to_host, message.to_name),
        ).fetchone()
        return Stored(
            message.id, Address(message.to_name, message.to_host), state == ("up",)
        )

    def _known(self, hosts):
        with _database():
            return [
                Address(name, host)
                for name, host in self.connection.execute(
                    """SELECT name, host FROM mail.sessions
                       WHERE host = ANY(%s) AND state <> 'retired' ORDER BY host, name""",
                    (sorted(hosts),),
                )
            ]

    # Receiving

    def listen(self):
        """Become this host's one receiver, which ``health`` shows as connected.

        The server drops the lock with the connection, so it cannot outlive a receiver.
        """
        from psycopg import sql

        with _database():
            for name, value in SERVER_LIMITS.items():
                self.connection.execute(
                    "SELECT set_config(%s, %s, false)", (name, value)
                )
            [alone] = self.connection.execute("SELECT mail.claim_receiver()").fetchone()
            if not alone:
                raise Unavailable(f"another receiver is connected for {self.host}")
            self.connection.execute("SELECT mail.receiver_connected()")
            self.connection.execute(
                sql.SQL("LISTEN {}").format(sql.Identifier(f"mail_{self.host}"))
            )

    def _ring(self, _notice):
        self._rung = True

    def heartbeat(self):
        if self.own_activity:
            self.seen()

    def seen(self):
        with _database():
            self.connection.execute("SELECT mail.receiver_seen()")

    def waiting(self) -> list[Message]:
        """Every message for this host that is neither delivered nor finished."""
        # Cleared before the read: a bell during it belongs to the next round.
        self._rung = False
        with _database():
            self.connection.execute(REPLACE, (self.host,))
            return self._rows(
                Message,
                f"SELECT {COLUMNS} FROM mail.messages"
                f" WHERE to_host = %s AND {WAITING} ORDER BY seq",
                (self.host,),
            )

    def wait_for_change(self, handles, timeout) -> list:
        """Block until the bell rings, a handle is readable or ``timeout`` passes.

        Returns the readable handles. A bell that arrived with an earlier query's answer
        is already out of the socket, so the driver is asked before waiting.
        """
        if self._heard():
            return []
        ready = wait_readable((self.connection, *handles), timeout)
        self._heard()
        return [handle for handle in ready if handle is not self.connection]

    def _heard(self):
        with _database():
            self.connection.pgconn.consume_input()
            while self.connection.pgconn.notifies():
                self._rung = True
        return self._rung

    def _mark(self, change, *ids, values=()):
        with _database(), self.connection.transaction():
            changed = self.connection.execute(
                f"UPDATE mail.messages SET {change}"
                f" WHERE id = ANY(%s) AND to_host = %s AND {WAITING}",
                (*values, list(ids), self.host),
            ).rowcount
            if changed:
                self.heartbeat()

    def attempt(self, *ids) -> set:
        """Count an attempt before the client is touched; the ids that still wait.

        One statement, so the messages of one text share the time of the attempt.
        """
        with _database(), self.connection.transaction():
            taken = self.connection.execute(
                "UPDATE mail.messages SET attempts = attempts + 1, attempted_at = now(),"
                " queued_at = NULL, last_error = NULL"
                f" WHERE id = ANY(%s) AND to_host = %s AND {WAITING} RETURNING id",
                (list(ids), self.host),
            ).fetchall()
            if taken:
                self.heartbeat()
        return {id for (id,) in taken}

    def refused(self, id, error: str):
        storable = error.replace("\0", "").encode("utf-8", "replace").decode()
        self._mark("last_error = %s, queued_at = NULL", id, values=(storable[:500],))

    def queued(self, id, busy: bool):
        self._mark("queued_at = CASE WHEN %s THEN now() END", id, values=(busy,))

    def delivered(self, *ids):
        self._mark("delivered_at = now(), last_error = NULL", *ids)

    def finish(self, id, result: str | None, *, delivered: bool):
        """Finish a message. A session that reports on it has seen it: ``delivered``."""
        with _database():
            row = self.connection.execute(
                """UPDATE mail.messages SET finished_at = coalesce(finished_at, now()),
                       result = coalesce(result, %s::text),
                       delivered_at = CASE WHEN %s AND finished_at IS NULL
                                      THEN coalesce(delivered_at, now()) ELSE delivered_at END
                   WHERE id = %s AND to_host = %s RETURNING id""",
                (result, delivered, id, self.host),
            ).fetchone()
        if row is None:
            raise Refused(f"no message {id} was sent to this host")

    # The exchange with another group

    def claim_exchange(self, far_group: str):
        """Become the one exchanger for ``far_group``, waiting while there is another.

        Also listens for the urgent bell. The server drops the lock with the connection.
        """
        with _database():
            for name, value in {**SERVER_LIMITS, "statement_timeout": "0"}.items():
                self.connection.execute(
                    "SELECT set_config(%s, %s, false)", (name, value)
                )
            self.connection.execute(
                "SELECT pg_advisory_lock(hashtextextended(%s, 0))",
                (f"agent-wake-exchange {far_group}",),
            )
            # Lifted for the wait only.
            self.connection.execute("RESET statement_timeout")
            self.connection.execute(f"LISTEN {EXCHANGE_BELL}")

    def ring_exchange(self):
        with _database():
            self.connection.execute("SELECT pg_notify(%s, '')", (EXCHANGE_BELL,))

    def rang(self) -> bool:
        """Whether a bell came since the last call."""
        rung, self._rung = self._heard(), False
        return rung

    def ping(self):
        with _database():
            self.connection.execute("SELECT 1")

    def reported(self, far_hosts: list, since: datetime) -> list[Message]:
        """Mail from this host, to a host outside ``far_hosts``, that moved since ``since``."""
        with _database():
            return self._rows(
                Message,
                f"SELECT {COLUMNS} FROM mail.messages WHERE from_host = %s"
                " AND to_host <> ALL(%s)"
                " AND (delivered_at > %s OR finished_at > %s) ORDER BY seq",
                (self.host, far_hosts, since, since),
            )

    def acknowledge(self, id, delivered_at, finished_at, result) -> bool:
        """Record what the other group reports on a message for this host."""
        with _database():
            return bool(
                self.connection.execute(
                    """UPDATE mail.messages SET
                           delivered_at = coalesce(delivered_at, %s::timestamptz),
                           finished_at = coalesce(finished_at, %s::timestamptz),
                           result = coalesce(result, %s::text), last_error = NULL
                       WHERE id = %s AND to_host = %s""",
                    (delivered_at, finished_at, result, id, self.host),
                ).rowcount
            )

    # Reading

    def inbox(self, name, *, open_only=True) -> list[Message]:
        still_open = "AND finished_at IS NULL AND (is_work OR delivered_at IS NULL)"
        with _database():
            return self._rows(
                Message,
                f"SELECT {COLUMNS} FROM mail.messages WHERE to_host = %s AND to_name = %s"
                f" {still_open if open_only else ''} ORDER BY seq",
                (self.host, name),
            )

    def sent(self, name) -> list[Message]:
        with _database():
            return self._rows(
                Message,
                f"SELECT {COLUMNS} FROM mail.messages"
                " WHERE from_host = %s AND from_name = %s ORDER BY seq",
                (self.host, name),
            )

    def health(self) -> list[HostHealth]:
        with _database():
            return self._rows(HostHealth, "SELECT * FROM mail.health() ORDER BY host")

    # Sessions

    def sessions(self):
        from psycopg.rows import dict_row

        query = "SELECT * FROM mail.session_status ORDER BY host, name"
        with _database(), self.connection.cursor(row_factory=dict_row) as cursor:
            return cursor.execute(query).fetchall()

    def publish(self, sessions: list[tuple]):
        """Make this host's session rows equal ``(name, client, state, started_at)``."""
        if sessions == self._published:
            return
        with _database(), self.connection.transaction():
            with self.connection.cursor() as cursor:
                cursor.executemany(
                    """INSERT INTO mail.sessions (name, client, state, started_at)
                       VALUES (%s, %s, %s, %s) ON CONFLICT (host, name) DO UPDATE
                       SET client = excluded.client, state = excluded.state,
                           started_at = excluded.started_at
                       WHERE (sessions.client, sessions.state, sessions.started_at)
                       IS DISTINCT FROM (excluded.client, excluded.state, excluded.started_at)""",
                    sessions,
                )
                # A record that is gone leaves its session stopped, not running for ever.
                cursor.execute(
                    """UPDATE mail.sessions SET state = 'down'
                       WHERE host = %s AND state = 'up' AND name <> ALL(%s)""",
                    (self.host, [name for name, *_ in sessions]),
                )
            self.heartbeat()
        self._published = sessions

    def retire(self, name, forget) -> bool:
        """Close a name for new mail, unless mail still waits for it.

        ``forget`` removes the local record inside the transaction. The row lock makes a
        message that is being sent now wait for the change, or the check wait for it.
        """
        with _database(), self.connection.transaction():
            known = self.connection.execute(
                "SELECT FROM mail.sessions WHERE host = %s AND name = %s FOR UPDATE",
                (self.host, name),
            ).fetchone()
            held = self._rows(
                Message,
                f"SELECT {COLUMNS} FROM mail.messages"
                f" WHERE to_host = %s AND to_name = %s AND {WAITING} ORDER BY seq",
                (self.host, name),
            )
            if held:
                raise Refused(f"mail still waits for {name}", held=held)
            self.connection.execute(
                "UPDATE mail.sessions SET state = 'retired' WHERE host = %s AND name = %s",
                (self.host, name),
            )
            return bool(forget()) or known is not None
