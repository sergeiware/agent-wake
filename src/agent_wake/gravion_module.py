"""Gravion v1.1 module entrypoint and typed API adapter for agent-wake."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from agent_wake import __version__, cli


class AgentWakeAPI(Protocol):
    api_version: str
    package_version: str

    def write_event(self, root: Path, kind: str, subject: str) -> Path: ...


class _AgentWakeModuleAPI:
    api_version = "1.0.0"
    package_version = __version__

    def write_event(self, root: Path, kind: str, subject: str) -> Path:
        return cli.events_write(root, kind, subject)


def get_manifest() -> Path:
    packaged = Path(__file__).resolve().parent / "gravion.module.toml"
    if packaged.is_file():
        return packaged
    return Path(__file__).resolve().parents[2] / "gravion.module.toml"


def get_api() -> AgentWakeAPI:
    return _AgentWakeModuleAPI()
