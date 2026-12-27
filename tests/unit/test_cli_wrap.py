"""Unit tests for `meridian wrap`."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from meridian.cli import EXIT_OK, main


def test_wrap_success_writes_verifiable_receipt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    receipt_path = tmp_path / "wrap_receipt.json"
    code = main(
        [
            "wrap",
            "--run-id",
            "wrap-rt-1",
            "--receipt",
            str(receipt_path),
            "--",
            sys.executable,
            "-c",
            "pass",
        ]
    )
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert receipt_path.exists()
    assert "WRAP: wrap-rt-1 exit=0" in out

    verify_code = main(["verify", str(receipt_path)])
    verify_out = capsys.readouterr().out
    assert verify_code == EXIT_OK
    assert verify_out.startswith("VALID: wrap-rt-1")


def test_wrap_propagates_nonzero_exit_code(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    receipt_path = tmp_path / "fail_receipt.json"
    code = main(
        [
            "wrap",
            "--run-id",
            "wrap-fail-1",
            "--receipt",
            str(receipt_path),
            "--json",
            "--",
            sys.executable,
            "-c",
            "raise SystemExit(7)",
        ]
    )
    payload = json.loads(capsys.readouterr().out)

    assert code == 7
    assert payload["operations"][0]["status"] == "released"
    assert payload["operations"][0]["denial_reason"] == "exit_code_7"


def test_wrap_missing_command_exits_with_usage_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["wrap", "--"])
    err = capsys.readouterr().err

    assert exc_info.value.code == 2
    assert "required: COMMAND" in err
