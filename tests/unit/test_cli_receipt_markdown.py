"""Unit tests for `meridian receipt markdown`."""

from __future__ import annotations

from pathlib import Path

import pytest

from meridian.cli import EXIT_CONFIG, EXIT_OK, main
from meridian.demo.chaos import build_chaos_receipt


def test_receipt_markdown_renders_valid_chaos_receipt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    receipt_path = tmp_path / "chaos.json"
    receipt = build_chaos_receipt(run_id="pr-demo-1")
    receipt_path.write_text(receipt.model_dump_json(indent=2), encoding="utf-8")

    code = main(["receipt", "markdown", str(receipt_path)])
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert "### Meridian Run Receipt · `pr-demo-1`" in out
    assert "**Cap:** $1.00" in out
    assert "**Settled:** $0.45" in out
    assert "**Uncertain:** $0.20" in out
    assert "**Refused writes:** 1" in out
    assert "→ **VALID**" in out


def test_receipt_markdown_github_comment_flag(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    receipt_path = tmp_path / "chaos.json"
    receipt = build_chaos_receipt(run_id="pr-demo-2")
    receipt_path.write_text(receipt.model_dump_json(indent=2), encoding="utf-8")

    code = main(["receipt", "markdown", str(receipt_path), "--github-comment"])
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert "<!-- meridian-receipt:pr-demo-2 -->" in out
    assert receipt.receipt_hash is not None
    assert receipt.receipt_hash in out


def test_receipt_markdown_detects_tampered_receipt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    receipt_path = tmp_path / "tampered.json"
    receipt = build_chaos_receipt(run_id="pr-tampered")
    tampered = receipt.model_copy(update={"manifest_revision": "tampered-rev"})
    receipt_path.write_text(tampered.model_dump_json(indent=2), encoding="utf-8")

    code = main(["receipt", "markdown", str(receipt_path)])
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert "→ **INVALID**" in out


def test_receipt_markdown_missing_file_returns_config_exit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(["receipt", "markdown", str(tmp_path / "nope.json")])
    err = capsys.readouterr().err

    assert code == EXIT_CONFIG
    assert "cannot read" in err
