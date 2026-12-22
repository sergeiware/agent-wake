"""Client and delivery ports. Host distributions supply their own pane drivers."""

from collections.abc import Sequence
from dataclasses import dataclass
import json
from typing import Literal, Protocol

from ..items import Item
from ..targets import SessionRef


@dataclass(frozen=True)
class Delivery:
    state: Literal["delivered", "queued", "refused", "unknown"]
    ref: str | None = None
    cause: str | None = None


@dataclass(frozen=True)
class ClientInfo:
    version: str | None = None
    capabilities: frozenset[str] = frozenset()
    cause: str | None = None


class Surface(Protocol):
    name: str
    needs_turn: bool
    needs_pane: bool

    def deliver(self, session: SessionRef, items: Sequence[Item]) -> Delivery: ...


class ClientAdapter(Protocol):
    name: str

    def detect(self, session: SessionRef) -> ClientInfo: ...
    def surfaces(self, info: ClientInfo) -> Sequence[Surface]: ...


@dataclass(frozen=True)
class Readiness:
    ready: bool
    cause: str | None = None


class PaneDriver(Protocol):
    def ready(self, session: SessionRef) -> Readiness: ...
    def send(self, session: SessionRef, text: str) -> bool: ...


def _text(items):
    return (
        "Pending items for this session:\n"
        + "\n".join(
            f"- {json.dumps(item['source'])}: {json.dumps(item['item_id'])}"
            for item in items
        )
        + "\n"
    )


class PaneSurface:
    """Send only after checking the currently bound pane in this delivery attempt."""

    needs_turn = True
    needs_pane = True

    def __init__(self, driver: PaneDriver, *, name="pane"):
        self.driver, self.name = driver, name

    def deliver(self, session: SessionRef, items: Sequence[Item]) -> Delivery:
        ready = self.driver.ready(session)
        if not ready.ready:
            return Delivery(
                "refused", cause=f"pane-not-ready: {ready.cause or 'unknown'}"
            )
        if self.driver.send(session, _text(items)):
            return Delivery("delivered")
        cause = getattr(self.driver, "last_send_cause", None) or "pane-send-unconfirmed"
        return Delivery("unknown", cause=cause)


class NoSurfaceAdapter:
    name = "no_surface"

    def __init__(self, _config=None, _root=None):
        pass

    def detect(self, session: SessionRef) -> ClientInfo:
        return ClientInfo(cause="no-surface")

    def surfaces(self, info: ClientInfo) -> Sequence[Surface]:
        return ()
