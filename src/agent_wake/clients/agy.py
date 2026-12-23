"""Antigravity (agy) delivery adapter with durable expiring idempotency receipts."""

from __future__ import annotations

from collections.abc import Callable, Sequence
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

from . import ClientInfo, Delivery, PaneSurface, _text
from .tmux import TmuxPaneDriver
from ..events import write_record
from ..items import Item
from ..targets import SessionRef

DEFAULT_RECEIPT_TTL_S = 7 * 86400.0


def _validate_argv(argv: object, label: str) -> tuple[str, ...]:
    if (
        not isinstance(argv, list)
        or not argv
        or not all(isinstance(arg, str) and arg and "\0" not in arg for arg in argv)
    ):
        raise ValueError(f"invalid {label}")
    return tuple(argv)


class AgyReceiptStore:
    """Durable atomic receipts preventing duplicate wakes within a bounded TTL."""

    def __init__(
        self,
        root: Path,
        *,
        ttl_seconds: float = DEFAULT_RECEIPT_TTL_S,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if type(ttl_seconds) not in (int, float) or ttl_seconds <= 0:
            raise ValueError("invalid agy receipt_ttl_s")
        self.directory = root / "agy-wake-receipts"
        self.ttl_seconds = float(ttl_seconds)
        self._clock = clock

    def _key(self, session: SessionRef, item: Item) -> str:
        payload = {
            "slug": session.slug,
            "session_id": session.session_id,
            "generation": session.generation,
            "source": item["source"],
            "item_id": item["item_id"],
            "revision": item.get("revision", ""),
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()

    def _path(self, key: str) -> Path:
        return self.directory / f"{key}.json"

    def _is_expired(self, path: Path, data: dict, now: float) -> bool:
        recorded = data.get("recorded_at")
        if isinstance(recorded, (int, float)) and not isinstance(recorded, bool):
            return (now - float(recorded)) > self.ttl_seconds
        try:
            return (now - path.stat().st_mtime) > self.ttl_seconds
        except OSError:
            return True

    def prune_expired(self) -> int:
        if not self.directory.is_dir():
            return 0
        now = float(self._clock())
        removed = 0
        for path in list(self.directory.glob("*.json")):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                data = {}
            if not isinstance(data, dict) or self._is_expired(path, data, now):
                try:
                    path.unlink(missing_ok=True)
                    removed += 1
                except OSError:
                    pass
        return removed

    def already_delivered(self, session: SessionRef, items: Sequence[Item]) -> bool:
        if not items:
            return False
        now = float(self._clock())
        for item in items:
            path = self._path(self._key(session, item))
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                return False
            if (
                not isinstance(data, dict)
                or data.get("version") != 1
                or data.get("delivered") is not True
                or self._is_expired(path, data, now)
            ):
                return False
        return True

    def record_delivered(self, session: SessionRef, items: Sequence[Item]) -> None:
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.prune_expired()
        now = float(self._clock())
        for item in items:
            key = self._key(session, item)
            write_record(
                self._path(key),
                {
                    "version": 1,
                    "delivered": True,
                    "recorded_at": now,
                    "slug": session.slug,
                    "session_id": session.session_id,
                    "source": item["source"],
                    "item_id": item["item_id"],
                    "revision": item.get("revision", ""),
                },
            )


class AgyCommandSurface:
    """Deliver a wake to an agy session through a configured command."""

    name = "agy-command"
    needs_turn = False
    needs_pane = False

    def __init__(
        self,
        argv: list[str],
        *,
        receipts: AgyReceiptStore | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.argv = _validate_argv(argv, "agy deliver_command")
        self.receipts = receipts
        self.timeout = float(timeout)

    def deliver(self, session: SessionRef, items: Sequence[Item]) -> Delivery:
        if self.receipts is not None and self.receipts.already_delivered(
            session, items
        ):
            return Delivery("delivered", ref="receipt-cached")
        env = dict(os.environ)
        env["AGENT_WAKE_SESSION"] = session.slug
        if session.session_id:
            env["AGENT_WAKE_SESSION_ID"] = session.session_id
        if session.pane:
            env["AGENT_WAKE_PANE"] = session.pane
        try:
            completed = subprocess.run(
                list(self.argv),
                input=_text(items),
                capture_output=True,
                encoding="utf-8",
                errors="replace",
                env=env,
                timeout=self.timeout,
                check=False,
            )
        except OSError:
            return Delivery("refused", cause="deliver-command-unavailable")
        except subprocess.TimeoutExpired:
            return Delivery("unknown", cause="deliver-command-timeout")
        if completed.returncode != 0:
            return Delivery("refused", cause="deliver-command-refused")
        if self.receipts is not None:
            self.receipts.record_delivered(session, items)
        return Delivery("delivered", ref=completed.stdout.strip() or None)


class AgyPaneSurface:
    """Deliver a wake to an agy tmux pane with optional durable idempotency receipts."""

    name = "agy-pane"
    needs_turn = True
    needs_pane = True

    def __init__(
        self,
        driver: TmuxPaneDriver,
        *,
        receipts: AgyReceiptStore | None = None,
    ) -> None:
        self._inner = PaneSurface(driver, name=self.name)
        self.receipts = receipts

    def deliver(self, session: SessionRef, items: Sequence[Item]) -> Delivery:
        if self.receipts is not None and self.receipts.already_delivered(
            session, items
        ):
            return Delivery("delivered", ref="receipt-cached")
        outcome = self._inner.deliver(session, items)
        if outcome.state == "delivered" and self.receipts is not None:
            self.receipts.record_delivered(session, items)
        return outcome


class AgyAdapter:
    """Wake adapter for Antigravity (agy) sessions via command or tmux pane."""

    name = "agy"

    def __init__(self, config: dict, root: Path | None = None) -> None:
        use_receipts = config.get("receipts", True)
        if not isinstance(use_receipts, bool):
            raise ValueError("invalid agy receipts setting")
        ttl_s = config.get("receipt_ttl_s", DEFAULT_RECEIPT_TTL_S)
        self.receipts = (
            AgyReceiptStore(root, ttl_seconds=ttl_s)
            if use_receipts and root is not None
            else None
        )
        argv = config.get("deliver_command")
        self.command = (
            AgyCommandSurface(argv, receipts=self.receipts)
            if argv is not None
            else None
        )
        tmux_bin = config.get("tmux_bin", "tmux")
        tmux_socket = config.get("tmux_socket")
        expected = config.get("expected_commands", ["agy"])
        if (
            not isinstance(expected, list)
            or not expected
            or not all(isinstance(item, str) and item.strip() for item in expected)
        ):
            raise ValueError("invalid agy expected_commands")
        self.pane_driver = TmuxPaneDriver(
            expected_commands=expected,
            client_kind="agy",
            tmux_bin=tmux_bin,
            socket=tmux_socket,
        )
        self.pane_surface = AgyPaneSurface(self.pane_driver, receipts=self.receipts)
        self.version = config.get("version")

    def detect(self, session: SessionRef) -> ClientInfo:
        caps: set[str] = set()
        if self.command is not None:
            caps.add("command")
        if session.pane:
            caps.add("pane")
        cause = None if caps else "no-agy-surface"
        return ClientInfo(self.version, frozenset(caps), cause)

    def surfaces(self, info: ClientInfo):
        surfaces = []
        if self.command is not None and "command" in info.capabilities:
            surfaces.append(self.command)
        if "pane" in info.capabilities:
            surfaces.append(self.pane_surface)
        return tuple(surfaces)
