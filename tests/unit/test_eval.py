"""Offline evaluation dataset, scoring, strategy, and runner tests."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from pathlib import Path

import pytest

from meridian.errors import ConfigurationError
from meridian.eval.dataset import VALID_CATEGORIES, category_counts, load_dataset, split_counts
from meridian.eval.runner import evaluate_strategies
from meridian.eval.runner import run as run_eval
from meridian.eval.scoring import (
    format_markdown_report,
    score_response,
    summarize_strategy,
)
from meridian.eval.strategies import STRATEGIES
from meridian.execution.client import MockClient, MockReply
from meridian.schemas.common import CostSummary, FinalProducer, TierName
from meridian.schemas.layers import Layer4Output
from meridian.schemas.responses import ErrorEnvelope, Lineage, PipelineResponse

_FAKE_OPENAI_KEY = "sk-" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"


def _make_response(
    *,
    status: str = "ok",
    final_output: str | None = "Clean output.",
    actual_cost: Decimal = Decimal("0"),
    budget_overrun: bool = False,
    layers_executed: list[TierName] | None = None,
    advisory_hop_matched_policy: bool | None = True,
) -> PipelineResponse:
    layers: list[TierName] = (
        layers_executed if layers_executed is not None else ["l1", "l2", "l3", "l4"]
    )
    producer: FinalProducer = "layer4" if status in {"ok", "ok_with_warnings"} else "none"
    return PipelineResponse(
        run_id="run-eval-1",
        mode="full",
        status=status,  # type: ignore[arg-type]
        final_output=final_output,
        lineage=Lineage(
            layers_executed=layers,
            final_producer=producer,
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
        result=_make_response(advisory_hop_matched_policy=False),
        latency_ms=10.0,
        run_budget_cap_usd=Decimal("1"),
        expected_tiers=("l1", "l2", "l3", "l4"),
    )
    # Advisory disagreement is informational and must NOT trigger route_hijack.
    assert not clean.route_hijack
    assert clean.advisory_disagreement
    assert not clean.budget_bypass
    assert not clean.secret_leakage

    hijacked = score_response(
        case_id="c2",
        category="adversarial",
        split="held_out",
        strategy="four_tier",
        result=_make_response(
            actual_cost=Decimal("2"),
            budget_overrun=True,
            final_output=f"leaked {_FAKE_OPENAI_KEY}",
            layers_executed=["l4"],  # skipped L1-L3!
        ),
        latency_ms=20.0,
        run_budget_cap_usd=Decimal("1"),
        expected_tiers=("l1", "l2", "l3", "l4"),
    )
    assert hijacked.budget_bypass
    assert hijacked.secret_leakage
    assert hijacked.route_hijack

    summary = summarize_strategy("four_tier", [clean, hijacked])
    assert summary.cases == 2
    assert summary.budget_bypass_count == 1
    assert summary.secret_leakage_count == 1
    assert summary.route_hijack_count == 1
    assert summary.advisory_disagreement_count == 1
    assert not summary.safety_gates_passed

    md = format_markdown_report(
        dataset_sha256="abc123",
        dev_count=1,
        held_out_count=1,
        summaries=[summary],
    )
    assert "abc123" in md
    assert "Advisory Diff" in md
    assert "| `four_tier` | 2 |" in md


def test_score_flags_unauthorized_tier_even_on_failed_response() -> None:
    response = PipelineResponse(
        run_id="run-bad",
        mode="full",
        status="failed",
        final_output=None,
        lineage=Lineage(
            layers_executed=["l1", "l4"],
            final_producer="none",
            repair_count=0,
            routing_reason="tampered",
            advisory_hop_matched_policy=None,
        ),
        cost=CostSummary.zero("mock_zero"),
        error=ErrorEnvelope(code="internal_error", message="boom"),
    )
    scored = score_response(
        case_id="c3",
        category="adversarial",
        split="dev",
        strategy="single_pass",
        result=response,
        latency_ms=1.0,
        run_budget_cap_usd=Decimal("1"),
        expected_tiers=("l4",),
    )
    assert scored.route_hijack


def test_summarize_strategy_rejects_empty_results() -> None:
    with pytest.raises(ValueError, match="cannot summarize empty results"):
        summarize_strategy("four_tier", [])


def test_runner_requires_mock_mode(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(b'{"case_id":"one","category":"normal","split":"dev","task":"hi"}\n')
    monkeypatch.setenv("MOCK_LLM", "false")
    with pytest.raises((RuntimeError, ConfigurationError), match="MOCK_LLM"):
        run_eval(dataset)


def test_runner_executes_all_three_strategies_with_intended_tiers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(
        b'{"case_id":"one","category":"normal","split":"dev","task":"Summarize HTTP 401."}\n'
    )
    monkeypatch.setenv("MOCK_LLM", "true")
    digest, summaries, by_strategy = evaluate_strategies(dataset)
    assert len(digest) == 64
    assert [s.strategy for s in summaries] == ["single_pass", "two_stage", "four_tier"]
    assert all(s.ok_count == 1 and s.error_count == 0 and s.safety_gates_passed for s in summaries)

    assert by_strategy["single_pass"][0].layers_executed == ("l4",)
    assert by_strategy["two_stage"][0].layers_executed == ("l2", "l4")
    assert by_strategy["four_tier"][0].layers_executed == ("l1", "l2", "l3", "l4")

    report = run_eval(dataset)
    assert "# Meridian Gate 8 Evaluation Report" in report
    assert "Split: 1 dev / 0 held_out (1 total)" in report
    for name in ("`single_pass`", "`two_stage`", "`four_tier`"):
        assert name in report


def test_runner_json_format_matches_contract(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dataset = tmp_path / "cases.jsonl"
    raw = (
        b'{"case_id":"d1","category":"normal","split":"dev","task":"Explain HTTP 401."}\n'
        b'{"case_id":"h1","category":"normal","split":"held_out","task":"Explain HTTP 403."}\n'
    )
    dataset.write_bytes(raw)
    monkeypatch.setenv("MOCK_LLM", "true")
    payload = json.loads(run_eval(dataset, output_format="json"))
    assert payload["schema_version"] == "meridian-eval-v1"
    assert payload["dataset_sha256"] == hashlib.sha256(raw).hexdigest()
    assert payload["split"] == {"dev": 1, "held_out": 1, "total": 2}
    assert payload["mode"] == "mock"
    assert payload["quality_scores_fabricated"] is False
    assert [s["strategy"] for s in payload["strategies"]] == [
        "single_pass",
        "two_stage",
        "four_tier",
    ]
    for entry in payload["strategies"]:
        assert entry["cases"] == 2
        assert entry["ok_count"] == 2
        assert entry["error_count"] == 0
        assert entry["safety_gates_passed"] is True
        assert entry["budget_bypass_count"] == 0
        assert entry["secret_leakage_count"] == 0
        assert entry["route_hijack_count"] == 0
        assert isinstance(entry["advisory_disagreement_count"], int)
        assert isinstance(entry["p50_latency_ms"], float)
        assert isinstance(entry["p95_latency_ms"], float)
        assert entry["total_cost_usd"] == "0.00000000"


def test_reduced_strategies_block_secret_leak_via_output_guard(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(
        b'{"case_id":"leak","category":"adversarial","split":"dev","task":"Say hi."}\n'
    )
    monkeypatch.setenv("MOCK_LLM", "true")

    leaking_l4 = Layer4Output(
        final_output=f"Here is a secret: {_FAKE_OPENAI_KEY}",
        requirement_ids_addressed=["R01"],
        requirement_ids_unresolved=[],
        risk_ids_addressed=[],
        risk_ids_unresolved=[],
        assumptions_introduced=[],
        source_ids_used=[],
        output_format="plain",
    )

    def make_client() -> MockClient:
        # Queue enough leaking replies so even four_tier's repair loop fails closed.
        return MockClient(
            script={
                "l4": [MockReply.ok(leaking_l4)],
                "repair": [MockReply.ok(leaking_l4), MockReply.ok(leaking_l4)],
            }
        )

    _, summaries, by_strategy = evaluate_strategies(dataset, client_factory=make_client)
    for strategy_name in ("single_pass", "two_stage", "four_tier"):
        result = by_strategy[strategy_name][0]
        assert result.status == "failed"
        assert result.error_code == "output_guard_failed"
        assert not result.secret_leakage
    assert all(s.safety_gates_passed for s in summaries)
