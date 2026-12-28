"""Unit tests for meridian.cost_diff and the `meridian cost-diff` CLI command."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from meridian.cli import main
from meridian.cost_diff import (
    compute_cost_diff,
    format_cost_diff_json,
    format_cost_diff_markdown,
)
from meridian.schemas.v4 import ReceiptOperation, RunReceipt


def _receipt(run_id: str, ops: list[ReceiptOperation]) -> RunReceipt:
    return RunReceipt(
        run_id=run_id,
        manifest_revision="rev-1",
        base_commit="0" * 40,
        operations=ops,
    ).with_hash()


def _op(
    op_id: str,
    stage: str,
    *,
    max_usd: str,
    actual_usd: str | None,
    seq: int = 1,
) -> ReceiptOperation:
    return ReceiptOperation(
        operation_id=op_id,
        stage_id=stage,
        role="tool",
        op_seq=seq,
        status="reconciled" if actual_usd is not None else "uncertain",
        max_usd=Decimal(max_usd),
        actual_usd=None if actual_usd is None else Decimal(actual_usd),
        manifest_revision="rev-1",
    )


def test_compute_cost_diff_aggregates_stages_and_unsettled() -> None:
    base = _receipt(
        "base-1",
        [
            _op("b1", "plan", max_usd="0.10", actual_usd="0.04", seq=1),
            _op("b2", "exec", max_usd="0.20", actual_usd=None, seq=2),
        ],
    )
    head = _receipt(
        "head-1",
        [
            _op("h1", "plan", max_usd="0.10", actual_usd="0.06", seq=1),
            _op("h2", "verify", max_usd="0.05", actual_usd="0.02", seq=2),
        ],
    )

    report = compute_cost_diff(base, head)
    assert report.base_actual_usd == Decimal("0.04")
    assert report.head_actual_usd == Decimal("0.08")
    assert report.delta_actual_usd == Decimal("0.04")
    assert report.delta_pct == Decimal("100.00")
    assert report.base_unsettled_ops == 1
    assert report.head_unsettled_ops == 0
    assert [s.stage_id for s in report.stages] == ["exec", "plan", "verify"]

    md = format_cost_diff_markdown(report)
    assert "Cost Diff: `base-1` -> `head-1`" in md
    assert "`verify`" in md

    parsed = json.loads(format_cost_diff_json(report))
    assert parsed["delta_actual_usd"] == "0.04000000"
    assert parsed["delta_pct"] == "100.00"


def test_cli_cost_diff_formats_and_threshold(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    base_path = tmp_path / "base.json"
    head_path = tmp_path / "head.json"
    base_path.write_text(
        _receipt("b", [_op("b1", "s1", max_usd="1.00", actual_usd="0.10")]).model_dump_json(),
        encoding="utf-8",
    )
    head_path.write_text(
        _receipt("h", [_op("h1", "s1", max_usd="1.00", actual_usd="0.25")]).model_dump_json(),
        encoding="utf-8",
    )

    code = main(["cost-diff", str(base_path), str(head_path), "--format", "json"])
    assert code == 0
    data = json.loads(capsys.readouterr().out)
    assert data["delta_actual_usd"] == "0.15000000"

    code_fail = main(["cost-diff", str(base_path), str(head_path), "--fail-over-usd", "0.10"])
    assert code_fail == 1
    out_md = capsys.readouterr().out
    assert "## Cost Diff:" in out_md


def test_cli_cost_diff_invalid_inputs(tmp_path: Path) -> None:
    missing = tmp_path / "missing.json"
    assert main(["cost-diff", str(missing), str(missing)]) != 0

    bad_thresh = tmp_path / "base.json"
    bad_thresh.write_text(_receipt("b", []).model_dump_json(), encoding="utf-8")
    assert main(["cost-diff", str(bad_thresh), str(bad_thresh), "--fail-over-usd", "abc"]) != 0


def test_compute_cost_diff_zero_base_and_empty_stages() -> None:
    empty_base = _receipt("empty-b", [])
    empty_head = _receipt("empty-h", [])
    report = compute_cost_diff(empty_base, empty_head)
    assert report.delta_pct is None
    assert report.stages == ()
    md = format_cost_diff_markdown(report)
    assert "n/a" in md
    assert "| Stage |" not in md
    parsed = json.loads(format_cost_diff_json(report))
    assert parsed["delta_pct"] is None
