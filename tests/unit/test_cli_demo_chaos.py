"""Unit tests for offline `meridian demo chaos`."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from meridian.cli import EXIT_OK, main


def test_demo_chaos_summary_output(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["demo", "chaos"])
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert "CHAOS DEMO: demo-chaos-001" in out
    assert "overcharge halted" in out
    assert "stale workspace epoch" in out


def test_demo_chaos_writes_verifiable_receipt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    receipt_path = tmp_path / "chaos_receipt.json"
    code = main(["demo", "chaos", "--run-id", "demo-rt-1", "--output", str(receipt_path)])
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert receipt_path.exists()
    assert "demo-rt-1" in out

    verify_code = main(["verify", str(receipt_path)])
    verify_out = capsys.readouterr().out
    assert verify_code == EXIT_OK
    assert verify_out.startswith("VALID: demo-rt-1")


def test_demo_chaos_json_flag(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["demo", "chaos", "--json"])
    payload = json.loads(capsys.readouterr().out)

    assert code == EXIT_OK
    assert payload["run_id"] == "demo-chaos-001"
    assert len(payload["operations"]) == 3
    assert len(payload["adapter_incidents"]) == 1
    assert len(payload["reaper_log"]) == 1
    assert len(payload["refused_publications"]) == 1
    assert payload["receipt_hash"]
