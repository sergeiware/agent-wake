"""Gravion v1.1 module contract verification for agent-wake."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from agent_wake.gravion_module import get_api, get_manifest


def test_gravion_manifest_and_api_adapter(tmp_path: Path) -> None:
    manifest_path = get_manifest()
    assert manifest_path.is_file()
    api = get_api()
    assert api.api_version == "1.0.0"
    written = api.write_event(tmp_path, "inbox", "session-1")
    assert written.is_file()


def test_gravion_contract_suite_passes() -> None:
    gravion_contracts = pytest.importorskip("gravion.contracts")
    manifest_path = Path(__file__).resolve().parents[1] / "gravion.module.toml"
    report = gravion_contracts.run_module_contract_suite(
        manifest_path,
        module_root=manifest_path.parent,
        cli_argv=[sys.executable, "-m", "agent_wake.cli"],
    )
    assert report.passed is True, report.as_dict()
