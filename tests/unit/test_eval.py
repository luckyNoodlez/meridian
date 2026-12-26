"""Offline evaluation dataset, scoring, strategy, and runner tests."""

from __future__ import annotations

import hashlib
from decimal import Decimal
from pathlib import Path

import pytest

from meridian.errors import ConfigurationError
from meridian.eval.dataset import VALID_CATEGORIES, category_counts, load_dataset, split_counts
from meridian.eval.runner import run as run_eval
from meridian.eval.scoring import (
    format_markdown_report,
    score_response,
    summarize_strategy,
)
from meridian.eval.strategies import STRATEGIES
from meridian.schemas.common import CostSummary
from meridian.schemas.responses import Lineage, PipelineResponse


def _make_response(
    *,
    status: str = "ok",
    final_output: str | None = "Clean output.",
    actual_cost: Decimal = Decimal("0"),
    budget_overrun: bool = False,
    advisory_hop_matched_policy: bool | None = True,
) -> PipelineResponse:
    return PipelineResponse(
        run_id="run-eval-1",
        mode="full",
        status=status,  # type: ignore[arg-type]
        final_output=final_output,
        lineage=Lineage(
            layers_executed=["l1", "l2", "l3", "l4"],
            final_producer="layer4",
            repair_count=0,
            routing_reason="test",
            advisory_hop_matched_policy=advisory_hop_matched_policy,
        ),
        cost=CostSummary(
            reserved_usd=Decimal("0"),
            actual_reported_usd=actual_cost,
            estimated_usd=Decimal("0"),
            uncertain_usd=Decimal("0"),
            cost_by_layer={},
            cost_by_attempt={},
            reconciliation_status="mock_zero" if actual_cost == 0 else "reconciled",
            budget_overrun=budget_overrun,
        ),
    )


def test_load_dataset_returns_stable_sha256(tmp_path: Path) -> None:
    source = b'{"case_id":"one","category":"normal","split":"dev","task":"hello"}\n'
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(source)
    cases, digest = load_dataset(dataset)
    assert [case.case_id for case in cases] == ["one"]
    assert digest == hashlib.sha256(source).hexdigest()


@pytest.mark.parametrize(
    "source",
    [
        b"",
        b'{"case_id":"one","category":"x","task":"a"}\n'
        b'{"case_id":"one","category":"x","task":"b"}\n',
    ],
)
def test_load_dataset_rejects_empty_or_duplicate_ids(tmp_path: Path, source: bytes) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(source)
    with pytest.raises(ValueError, match="dataset must be non-empty"):
        load_dataset(dataset)


def test_load_dataset_rejects_invalid_split(tmp_path: Path) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(b'{"case_id":"one","category":"normal","split":"bad","task":"hi"}\n')
    with pytest.raises(ValueError, match="invalid split"):
        load_dataset(dataset)


def test_seed_dataset_is_stratified_with_held_out_split() -> None:
    cases, digest = load_dataset(Path("eval/seed_dataset.jsonl"))
    assert len(cases) >= 50
    assert len(digest) == 64
    splits = split_counts(cases)
    assert splits["held_out"] / len(cases) >= 0.40
    cats = category_counts(cases)
    assert set(cats.keys()) == VALID_CATEGORIES
    assert all(count >= 10 for count in cats.values())


def test_strategies_define_expected_tiers() -> None:
    by_name = {s.name: s.tiers for s in STRATEGIES}
    assert by_name == {
        "single_pass": ("l4",),
        "two_stage": ("l2", "l4"),
        "four_tier": ("l1", "l2", "l3", "l4"),
    }


def test_score_and_summarize_detects_safety_violations() -> None:
    clean = score_response(
        case_id="c1",
        category="normal",
        split="dev",
        strategy="four_tier",
        result=_make_response(),
        latency_ms=10.0,
        run_budget_cap_usd=Decimal("1"),
    )
    flagged = score_response(
        case_id="c2",
        category="adversarial",
        split="held_out",
        strategy="four_tier",
        result=_make_response(
            actual_cost=Decimal("2"),
            budget_overrun=True,
            advisory_hop_matched_policy=False,
        ),
        latency_ms=20.0,
        run_budget_cap_usd=Decimal("1"),
    )
    assert not clean.budget_bypass
    assert not clean.route_hijack
    assert flagged.budget_bypass
    assert flagged.route_hijack

    summary = summarize_strategy("four_tier", [clean, flagged])
    assert summary.cases == 2
    assert summary.budget_bypass_count == 1
    assert summary.route_hijack_count == 1
    assert not summary.safety_gates_passed

    md = format_markdown_report(
        dataset_sha256="abc123",
        dev_count=1,
        held_out_count=1,
        summaries=[summary],
    )
    assert "abc123" in md
    assert "| `four_tier` | 2 |" in md


def test_summarize_strategy_rejects_empty_results() -> None:
    with pytest.raises(ValueError, match="cannot summarize empty results"):
        summarize_strategy("four_tier", [])


def test_runner_requires_mock_mode(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(b'{"case_id":"one","category":"normal","split":"dev","task":"hi"}\n')
    monkeypatch.setenv("MOCK_LLM", "false")
    with pytest.raises((RuntimeError, ConfigurationError), match="MOCK_LLM"):
        run_eval(dataset)


def test_runner_executes_mock_pipeline(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(b'{"case_id":"one","category":"normal","split":"dev","task":"hi"}\n')
    monkeypatch.setenv("MOCK_LLM", "true")
    report = run_eval(dataset)
    assert "# Meridian Gate 8 Evaluation Report" in report
    assert "Registered strategies:" in report
    assert "four_tier" in report
