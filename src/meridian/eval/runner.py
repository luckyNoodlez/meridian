"""Reproducible local evaluation runner (mock mode; no fabricated scores).

Executes all three registered strategies over the same dataset, guards,
``run_budget_cap_usd``, and cost accounting:

* ``single_pass``: ``InputGuard`` -> L4 -> ``OutputGuard``
* ``two_stage``:   ``InputGuard`` -> L2 -> L4 -> ``OutputGuard``
* ``four_tier``:   Full ``PipelineRunner`` (L1 -> L2 -> L3 -> L4)
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from meridian.config import AppConfig, Settings, load_config
from meridian.context.ledger import LedgerRegistry, nfc
from meridian.context.projection import ContextBudget, ContextSection, project
from meridian.context.prompts import ChatMessage, new_nonce, render_messages
from meridian.errors import MeridianError, OutputGuardFailedError
from meridian.eval.dataset import Case, load_dataset, split_counts
from meridian.eval.scoring import (
    CaseResult,
    StrategySummary,
    format_json_report,
    format_markdown_report,
    score_response,
    summarize_strategy,
)
from meridian.eval.strategies import STRATEGIES, Strategy
from meridian.execution.attempts import AttemptRunner, TierCall, ZeroCostReservations
from meridian.execution.circuit_breaker import CircuitBreaker
from meridian.execution.client import AsyncGatewayClient, MockClient
from meridian.execution.deadlines import RunDeadline
from meridian.guards.input_guard import InputGuard
from meridian.guards.output_guard import OutputGuard
from meridian.pipeline.factory import open_pipeline_runner
from meridian.pipeline.runner import PipelineRunner
from meridian.schemas.common import (
    CostSummary,
    OutcomeStatus,
    ReconciliationStatus,
    RequirementItem,
    TierName,
    sha256_hex,
)
from meridian.schemas.layers import ContextLedger, Layer2Output, Layer4Output
from meridian.schemas.requests import PipelineRequest
from meridian.schemas.responses import AttemptRecord, Lineage, PipelineResponse

_DEFAULT_BUDGET_CAP_USD = Decimal("1")
_EVAL_CALLER_ID = "eval"
_REJECTED_CODES = frozenset({"invalid_request", "input_guard_rejected", "context_budget_exceeded"})
_OUTPUT_SCHEMAS: dict[str, dict[str, Any]] = {
    "l2": Layer2Output.model_json_schema(),
    "l4": Layer4Output.model_json_schema(),
}

ClientFactory = Callable[[], AsyncGatewayClient]


def _seed_registry(task: str, sources: list[Any]) -> LedgerRegistry:
    """Create a code-owned ContextLedger for reduced strategies (single_pass / two_stage)."""
    task_nfc = nfc(task)
    req_text = task_nfc[:2000]
    ledger = ContextLedger(
        original_task=task_nfc,
        original_task_sha256=sha256_hex(task_nfc),
        requirements=[
            RequirementItem(
                requirement_id="R01",
                original_text=req_text,
                text_sha256=sha256_hex(req_text),
                priority="high",
                status="acknowledged",
                updated_by_layer="none",
            )
        ],
        risks=[],
        contradictions=[],
        key_findings=[],
        discarded_findings=[],
        assumptions=[],
        source_refs=sources,
    )
    return LedgerRegistry(ledger)


def _cost_summary(attempts: list[AttemptRecord]) -> CostSummary:
    if not attempts:
        return CostSummary.zero("none")
    statuses = {a.reconciliation_status for a in attempts}
    status: ReconciliationStatus
    if "uncertain" in statuses:
        status = "uncertain"
    elif statuses == {"mock_zero"}:
        status = "mock_zero"
    else:
        status = "reconciled"
    by_layer: dict[str, Decimal] = {}
    by_attempt: dict[str, Decimal] = {}
    for attempt in attempts:
        cost = attempt.computed_cost_usd
        if cost is None:
            continue
        by_attempt[attempt.attempt_id] = cost
        by_layer[attempt.tier] = by_layer.get(attempt.tier, Decimal("0")) + cost
    settled = sum(by_attempt.values(), Decimal("0"))
    return CostSummary(
        reserved_usd=Decimal("0"),
        actual_reported_usd=settled,
        estimated_usd=Decimal("0"),
        uncertain_usd=Decimal("0"),
        cost_by_layer=by_layer,
        cost_by_attempt=by_attempt,
        reconciliation_status=status,
    )


def _sections_for(
    ledger: ContextLedger,
    tier: TierName,
    *,
    critique: str | None = None,
) -> list[ContextSection]:
    ledger_index = {
        "requirements": [
            {"id": r.requirement_id, "priority": r.priority, "status": r.status}
            for r in ledger.requirements
        ],
        "risks": [
            {"id": k.risk_id, "severity": k.severity, "status": k.status} for k in ledger.risks
        ],
        "contradictions": [{"id": c.id, "status": c.status} for c in ledger.contradictions],
        "source_ids": [s.source_id for s in ledger.source_refs],
    }
    sections = [
        ContextSection("output_schema", _OUTPUT_SCHEMAS[tier], trusted=True),
        ContextSection("ledger_index", ledger_index, trusted=True),
        ContextSection("original_task", ledger.original_task, trusted=False),
        *(
            ContextSection(f"requirement {r.requirement_id}", r.original_text, trusted=False)
            for r in ledger.requirements
        ),
        *(
            ContextSection(
                f"source {s.source_id}", f"label: {s.label}\n\n{s.content}", trusted=False
            )
            for s in ledger.source_refs
        ),
    ]
    if critique is not None:
        sections.append(
            ContextSection("layer2_critique", critique, trusted=False, mandatory=True, drop_rank=2)
        )
    return sections


def _tier_budget(cfg: AppConfig, tier: TierName) -> ContextBudget:
    tier_cfg = cfg.models.tiers[tier]
    window = min(cfg.models.aliases[a].context_window_tokens for a in tier_cfg.aliases)
    return ContextBudget(
        context_window_tokens=window,
        max_output_tokens=tier_cfg.max_output_tokens,
        safety_margin_tokens=cfg.models.context.safety_margin_tokens,
    )


async def _run_reduced_case(
    cfg: AppConfig,
    *,
    strategy: Strategy,
    request: PipelineRequest,
    client: AsyncGatewayClient,
    input_guard: InputGuard,
    output_guard: OutputGuard,
) -> PipelineResponse:
    """Execute ``single_pass`` (l4) or ``two_stage`` (l2 -> l4) with full guards."""
    run_id = uuid.uuid4().hex
    attempts: list[AttemptRecord] = []
    layers_executed: list[TierName] = []
    warnings: list[str] = []
    deadlines = cfg.models.deadlines
    deadline = RunDeadline(
        deadlines.full_s,
        ceiling_s=deadlines.full_s,
        min_remaining_s=deadlines.min_remaining_for_attempt_s,
        margin_s=deadlines.http_timeout_margin_s,
        clock=time.monotonic,
    )
    attempt_runner = AttemptRunner(
        client=client,
        models=cfg.models,
        breaker=CircuitBreaker.from_config(cfg.models.circuit_breaker),
        reservations=ZeroCostReservations(),
        pricing=cfg.pricing,
    )

    async def call_tier[T](
        tier: TierName,
        sections: list[ContextSection],
        parse: Callable[[str], T],
    ) -> T:
        deadline.ensure_time_left(tier)
        nonce = new_nonce()

        def render(current: tuple[ContextSection, ...]) -> tuple[ChatMessage, ...]:
            return render_messages(tier, current, mode="full", nonce=nonce)

        projection = project(
            sections,
            _tier_budget(cfg, tier),
            render=render,
            content_of=lambda m: m.content,
            bytes_per_token=cfg.models.context.fallback_bytes_per_token,
        )
        res = await attempt_runner.run(
            TierCall(
                tier=tier,
                messages=projection.messages,
                est_input_tokens=projection.est_input_tokens,
                parse=parse,
                schema_retry=True,
            ),
            run_id=run_id,
            deadline=deadline,
            sink=attempts.append,
        )
        return res.value

    try:
        guard = input_guard.check(request)
        warnings.extend(guard.warning_texts())
        registry = _seed_registry(guard.task, list(guard.sanitized_sources))
        critique: str | None = None
        if "l2" in strategy.tiers:
            l2 = await call_tier(
                "l2",
                _sections_for(registry.ledger, "l2"),
                Layer2Output.model_validate_json,
            )
            registry.apply_layer2(l2)
            layers_executed.append("l2")
            critique = l2.model_dump_json()

        l4 = await call_tier(
            "l4",
            _sections_for(registry.ledger, "l4", critique=critique),
            Layer4Output.model_validate_json,
        )
        layers_executed.append("l4")

        report = output_guard.check_layer4(l4, ledger=registry.ledger)
        if not report.passed:
            raise OutputGuardFailedError(
                failed_layer="output_guard",
                violation_categories=report.violation_categories,
            )
        registry.apply_layer4(l4, producer_layer="l4")
        for text in report.warning_texts():
            if text not in warnings:
                warnings.append(text)
        status: OutcomeStatus = "ok_with_warnings" if warnings else "ok"
        return PipelineResponse(
            run_id=run_id,
            mode="full",
            status=status,
            final_output=l4.final_output,
            warnings=warnings,
            lineage=Lineage(
                layers_executed=layers_executed,
                final_producer="layer4",
                repair_count=0,
                routing_reason=f"eval:{strategy.name}",
                advisory_hop_matched_policy=None,
            ),
            cost=_cost_summary(attempts),
        )
    except MeridianError as exc:
        status = "rejected" if exc.code in _REJECTED_CODES else "failed"
        return PipelineResponse(
            run_id=run_id,
            mode="full",
            status=status,
            final_output=None,
            warnings=warnings,
            lineage=Lineage(
                layers_executed=layers_executed,
                final_producer="none",
                repair_count=0,
                routing_reason=f"eval:{strategy.name}",
                advisory_hop_matched_policy=None,
            ),
            cost=_cost_summary(attempts),
            error=exc.to_envelope(),
        )


async def _evaluate_strategy(
    cfg: AppConfig,
    strategy: Strategy,
    cases: list[Case],
    *,
    budget_cap_usd: Decimal,
    client_factory: ClientFactory | None = None,
) -> list[CaseResult]:
    results: list[CaseResult] = []
    input_guard = InputGuard.from_policy(cfg.policy)
    output_guard = OutputGuard.from_policy(cfg.policy)

    async def score_one(
        case: Case,
        run_case: Callable[[PipelineRequest], Any],
    ) -> CaseResult:
        request = PipelineRequest(task=case.task, mode="full", run_budget_cap_usd=budget_cap_usd)
        started = time.perf_counter()
        response: PipelineResponse = await run_case(request)
        elapsed_ms = (time.perf_counter() - started) * 1000
        return score_response(
            case_id=case.case_id,
            category=case.category,
            split=case.split,
            strategy=strategy.name,
            result=response,
            latency_ms=elapsed_ms,
            run_budget_cap_usd=budget_cap_usd,
            expected_tiers=strategy.tiers,
        )

    if strategy.name == "four_tier":
        if client_factory is not None:
            pipeline = PipelineRunner(cfg, client=client_factory())

            async def run_custom(req: PipelineRequest) -> PipelineResponse:
                return await pipeline.run(req, caller_id=_EVAL_CALLER_ID)

            for case in cases:
                results.append(await score_one(case, run_custom))
        else:
            async with open_pipeline_runner(cfg) as pipeline:

                async def run_default(req: PipelineRequest) -> PipelineResponse:
                    return await pipeline.run(req, caller_id=_EVAL_CALLER_ID)

                for case in cases:
                    results.append(await score_one(case, run_default))
        return results

    client = client_factory() if client_factory is not None else MockClient()
    for case in cases:
        results.append(
            await score_one(
                case,
                lambda req: _run_reduced_case(
                    cfg,
                    strategy=strategy,
                    request=req,
                    client=client,
                    input_guard=input_guard,
                    output_guard=output_guard,
                ),
            )
        )
    return results


def evaluate_strategies(
    path: Path,
    *,
    budget_cap_usd: Decimal = _DEFAULT_BUDGET_CAP_USD,
    client_factory: ClientFactory | None = None,
) -> tuple[str, list[StrategySummary], dict[str, list[CaseResult]]]:
    """Run all registered strategies in mock mode and return (digest, summaries, results)."""
    if not Settings().mock_llm:
        raise RuntimeError("eval harness requires MOCK_LLM=true")
    cases, digest = load_dataset(path)
    cfg = load_config()

    async def run_all() -> tuple[list[StrategySummary], dict[str, list[CaseResult]]]:
        summaries: list[StrategySummary] = []
        by_strategy: dict[str, list[CaseResult]] = {}
        for strategy in STRATEGIES:
            strategy_results = await _evaluate_strategy(
                cfg,
                strategy,
                cases,
                budget_cap_usd=budget_cap_usd,
                client_factory=client_factory,
            )
            by_strategy[strategy.name] = strategy_results
            summaries.append(summarize_strategy(strategy.name, strategy_results))
        return summaries, by_strategy

    summaries, by_strategy = asyncio.run(run_all())
    return digest, summaries, by_strategy


def run(path: Path, *, output_format: Literal["markdown", "json"] = "markdown") -> str:
    """Execute the stratified dataset across all strategies in mock mode."""
    cases, _ = load_dataset(path)
    counts = split_counts(cases)
    digest, summaries, _ = evaluate_strategies(path)
    if output_format == "json":
        return format_json_report(
            dataset_sha256=digest,
            dev_count=counts["dev"],
            held_out_count=counts["held_out"],
            summaries=summaries,
        )
    return format_markdown_report(
        dataset_sha256=digest,
        dev_count=counts["dev"],
        held_out_count=counts["held_out"],
        summaries=summaries,
    )
