"""Unit tests for offline `meridian verify <receipt.json>`."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from meridian.cli import EXIT_CONFIG, EXIT_OK, main
from meridian.schemas.v4 import RunReceipt


def _sample_receipt() -> RunReceipt:
    return RunReceipt(
        run_id="run-verify-1",
        manifest_revision="rev-1",
        base_commit="deadbeef",
    ).with_hash()


def test_verify_valid_receipt(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = tmp_path / "receipt.json"
    path.write_text(_sample_receipt().model_dump_json(indent=2), encoding="utf-8")

    code = main(["verify", str(path)])
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert out.startswith("VALID: run-verify-1 (rev-1)")


def test_verify_valid_receipt_json_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    receipt = _sample_receipt()
    path = tmp_path / "receipt.json"
    path.write_text(receipt.model_dump_json(), encoding="utf-8")

    code = main(["verify", str(path), "--json"])
    payload = json.loads(capsys.readouterr().out)

    assert code == EXIT_OK
    assert payload["valid"] is True
    assert payload["expected_hash"] == receipt.receipt_hash
    assert payload["receipt_hash"] == receipt.receipt_hash


def test_verify_tampered_receipt_fails(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    data = json.loads(_sample_receipt().model_dump_json())
    data["base_commit"] = "cafebabe"
    path = tmp_path / "tampered.json"
    path.write_text(json.dumps(data), encoding="utf-8")

    code = main(["verify", str(path)])
    err = capsys.readouterr().err

    assert code == 1
    assert "INVALID: receipt_hash mismatch" in err


def test_verify_missing_file_returns_config_exit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(["verify", str(tmp_path / "missing.json")])
    err = capsys.readouterr().err

    assert code == EXIT_CONFIG
    assert "cannot read" in err


def test_verify_malformed_json_returns_config_exit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "bad.json"
    path.write_text("{not valid json", encoding="utf-8")

    code = main(["verify", str(path)])
    err = capsys.readouterr().err

    assert code == EXIT_CONFIG
    assert "invalid RunReceipt JSON" in err
