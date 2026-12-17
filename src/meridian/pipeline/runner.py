"""Pure Python asyncio ``PipelineRunner`` (spec 4.1). No LangGraph, no shared state.

Each ``execute()`` call builds one fresh ``RunContext`` dataclass that holds
everything request-scoped: run_id, caller, deadline, ledger registry,
attempts keyed by ``attempt_id`` (duplicates are an error, never appended
twice), node events, repair count and lineage. Nothing request-scoped lives on
the runner or at module level, so concurrent runs are isolated.

Graph (all transitions decided by ``pipeline/routing.py`` and
``pipeline/repair.py``, never by model output):

    InputGuard -> L1 -> clarify?  -> OutputGuard(question) -> END
                     -> auto skip -> OutputGuard(draft) passed + 11 predicates -> END
                     -> L2 -> L3 -> L4 -> OutputGuard -> [<= 2 repairs] -> END

Any ``MeridianError`` ends the run fail-closed with a typed error envelope and
the partial lineage. Cancellation propagates (the attempt layer settles the
in-flight reservation first).

Mode wiring (enforced in ``__init__``):

* MOCK_LLM=true: only the zero-network ``MockClient``; store and reservations
  default to ``MockStore`` and the $0 ``ZeroCostReservations`` stand-in.
* MOCK_LLM=false: a live (non-mock) client AND an explicit run store AND an
  explicit budget ledger are required, so a paid call can never run against
  the $0 stand-in or an in-memory store. ``pipeline.factory.open_pipeline_runner``
  builds the live set: ``LiteLLMClient`` + ``PostgresRunStore`` +
  ``PostgresLedger``.
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Final

from meridian.budgets.reservations import RunCostReader, RunCostSnapshot
from meridian.config import AppConfig
from meridian.context.ledger import LedgerRegistry
from meridian.context.projection import ContextBudget, ContextSection, project
from meridian.context.prompts import ChatMessage, new_nonce, render_messages
from meridian.errors import (
    ConfigurationError,
    DependencyUnavailableError,
    IdempotencyConflictError,
    IdempotencyInProgressError,
    InternalError,
    MeridianError,
    OutputGuardFailedError,
    PersistenceFailedError,
)
from meridian.execution.attempts import (
    AttemptRunner,
    ReservationPort,
    TierCall,
    ZeroCostReservations,
)
from meridian.execution.circuit_breaker import CircuitBreaker
from meridian.execution.client import AsyncGatewayClient
from meridian.execution.deadlines import RunDeadline
from meridian.execution.idempotency import IdempotencyClaim, request_hash
from meridian.guards.input_guard import InputGuard, InputGuardResult
from meridian.guards.output_guard import OutputGuard, OutputGuardReport
from meridian.persistence.mock_store import MockStore
from meridian.persistence.ports import IdempotencyOutcome, RunStore
from meridian.pipeline.repair import run_repair_loop
from meridian.pipeline.routing import (
    AutoSkipInputs,
    RouteDecision,
    evaluate_auto_skip,
    evaluate_prechecks,
    initial_deadline_s,
    route_after_layer1,
)
from meridian.schemas.common import (
    CostSummary,
    DiscardedFinding,
    FinalProducer,
    OutcomeStatus,
    ReconciliationStatus,
    SourceRef,
    TierName,
    sha256_hex,
)
from meridian.schemas.layers import (
    ContextLedger,
    Layer1Output,
    Layer2Output,
    Layer3Output,
    Layer4Output,
)
from meridian.schemas.requests import PipelineRequest
from meridian.schemas.responses import (
    AttemptRecord,
    Lineage,
    NodeEvent,
    NodePhase,
    PipelineResponse,
)

DEFAULT_CALLER_ID: Final = "local-mock"
_REJECTED_CODES: Final = frozenset(
    {"invalid_request", "input_guard_rejected", "context_budget_exceeded"}
)
_OPEN_RISK: Final = frozenset({"open", "unresolved"})
_OUTPUT_SCHEMAS: Final[dict[TierName, dict[str, Any]]] = {
    "l1": Layer1Output.model_json_schema(),
    "l2": Layer2Output.model_json_schema(),
    "l3": Layer3Output.model_json_schema(),
    "l4": Layer4Output.model_json_schema(),
    "repair": Layer4Output.model_json_schema(),
}


# --------------------------------------------------------------------------- context
@dataclass(eq=False, slots=True)
class RunContext:
    """Per-request execution state. Created fresh by every ``execute()`` call."""

    run_id: str
    caller_id: str
    request: PipelineRequest
    deadline: RunDeadline
    attempts: dict[str, AttemptRecord] = field(default_factory=dict)
    node_events: list[NodeEvent] = field(default_factory=list)
    layers_executed: list[TierName] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    repair_count: int = 0
    routing_reason: str = "not_routed"
    advisory_hop_matched_policy: bool | None = None
    guard: InputGuardResult | None = None
    registry: LedgerRegistry | None = None

    def record_attempt(self, record: AttemptRecord) -> None:
        if record.run_id != self.run_id:
            raise InternalError("attempt belongs to another run")
        if record.attempt_id in self.attempts:
            raise InternalError("duplicate attempt_id")
        self.attempts[record.attempt_id] = record

    def add_warnings(self, texts: Sequence[str]) -> None:
        for text in texts:
            if text not in self.warnings:
                self.warnings.append(text)


@dataclass(frozen=True, slots=True)
class RunResult:
    response: PipelineResponse
    attempts: tuple[AttemptRecord, ...]
    node_events: tuple[NodeEvent, ...]
    ledger: ContextLedger | None
    # True when an Idempotency-Key replay returned the stored response (zero model calls).
    replayed: bool = False


# --------------------------------------------------------------------------- runner
class PipelineRunner:
    def __init__(
        self,
        config: AppConfig,
        *,
        client: AsyncGatewayClient,
        store: RunStore | None = None,
        breaker: CircuitBreaker | None = None,
        reservations: ReservationPort | None = None,
        input_guard: InputGuard | None = None,
        output_guard: OutputGuard | None = None,
        sleep: Callable[[float], Any] = asyncio.sleep,
        rng: random.Random | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        new_id: Callable[[], str] = lambda: uuid.uuid4().hex,
    ) -> None:
        if config.settings.mock_llm and not client.is_mock:
            raise ConfigurationError("MOCK_LLM=true requires the zero-network MockClient")
        if not config.settings.mock_llm:
            if client.is_mock:
                raise ConfigurationError("MOCK_LLM=false requires the live gateway client")
            if store is None or reservations is None:
                raise ConfigurationError(
                    "MOCK_LLM=false requires an explicit run store and budget ledger"
                )
        self._config = config
        self._client = client
        self._models = config.models
        self._store: RunStore = store if store is not None else MockStore()
        self._input_guard = input_guard or InputGuard.from_policy(config.policy)
        master_key = config.settings.litellm_master_key
        self._output_guard = output_guard or OutputGuard.from_policy(
            config.policy,
            # A configured gateway key must never appear in returned output.
            known_secret_values=() if master_key is None else (master_key.get_secret_value(),),
        )
        # Ledgers that can report a run's totals feed CostSummary (Gate 6).
        self._cost_reader: RunCostReader | None = (
            reservations if isinstance(reservations, RunCostReader) else None
        )
        self._monotonic = monotonic
        self._now = now
        self._new_id = new_id
        self._attempts = AttemptRunner(
            client=client,
            models=config.models,
            breaker=breaker or CircuitBreaker.from_config(config.models.circuit_breaker),
            reservations=reservations or ZeroCostReservations(new_id=new_id),
            pricing=config.pricing,
            sleep=sleep,
            rng=rng,
            monotonic=monotonic,
            now=now,
            new_id=new_id,
        )

    @property
    def store(self) -> RunStore:
        return self._store

    async def gateway_ready(self, *, timeout_s: float) -> bool:
        """Readiness of the model gateway (liveliness only; never a paid call)."""
        return await self._client.check_health(timeout_s=timeout_s)

    # ------------------------------------------------------------------ public
    async def run(
        self,
        request: PipelineRequest,
        *,
        caller_id: str = DEFAULT_CALLER_ID,
        idempotency_key: str | None = None,
    ) -> PipelineResponse:
        result = await self.execute(request, caller_id=caller_id, idempotency_key=idempotency_key)
        return result.response

    async def execute(
        self,
        request: PipelineRequest,
        *,
        caller_id: str = DEFAULT_CALLER_ID,
        idempotency_key: str | None = None,
    ) -> RunResult:
        """Run one request. With ``idempotency_key`` the run and key are claimed atomically.

        Raises ``IdempotencyConflictError`` (same key, different request) and
        ``IdempotencyInProgressError`` (same request still running) before any
        run is created. A completed key returns the stored response with
        ``replayed=True`` and makes zero model calls. ``InvalidRequestError`` if
        the key is malformed.
        """
        claim = (
            None
            if idempotency_key is None
            else IdempotencyClaim(idempotency_key, request_hash(request))
        )
        deadlines = self._models.deadlines
        ctx = RunContext(
            run_id=self._new_id(),
            caller_id=caller_id,
            request=request,
            deadline=RunDeadline(
                initial_deadline_s(
                    request.mode, auto_short_s=deadlines.auto_short_s, full_s=deadlines.full_s
                ),
                ceiling_s=deadlines.full_s,
                min_remaining_s=deadlines.min_remaining_for_attempt_s,
                margin_s=deadlines.http_timeout_margin_s,
                clock=self._monotonic,
            ),
        )
        try:
            started = await self._store.start_run(
                run_id=ctx.run_id,
                caller_id=caller_id,
                mode=request.mode,
                cap_usd=request.run_budget_cap_usd,
                task_sha256=sha256_hex(request.task),
                pricing_version=self._config.pricing_sha256,
                retention_days=self._config.policy.retention.retention_days,
                claim=claim,
                lease_s=self._config.policy.budgets.idempotency_lease_s,
            )
        except IdempotencyConflictError:
            raise
        except MeridianError:
            # Fail closed before any model call (spec 5.1: zero provider calls).
            response = self._failure(ctx, DependencyUnavailableError(failed_layer="persistence"))
            return self._result(ctx, response)
        if started.outcome is IdempotencyOutcome.IN_PROGRESS:
            raise IdempotencyInProgressError()
        if started.outcome is IdempotencyOutcome.REPLAY:
            if started.response_json is None:  # pragma: no cover - stores guarantee it
                raise InternalError("replayed idempotency key has no stored response")
            return RunResult(
                response=PipelineResponse.model_validate_json(started.response_json),
                attempts=(),
                node_events=(),
                ledger=None,
                replayed=True,
            )
        try:
            response = await self._pipeline(ctx)
        except MeridianError as exc:
            response = self._failure(ctx, exc)
        return self._result(ctx, await self._persist(ctx, response))

    # ---------------------------------------------------------------- pipeline
    async def _pipeline(self, ctx: RunContext) -> PipelineResponse:
        request = ctx.request
        async with self._node(ctx, "input_guard"):
            guard = self._input_guard.check(request)
        ctx.guard = guard
        ctx.add_warnings(guard.warning_texts())

        async with self._node(ctx, "l1"):
            l1 = await self._call_tier(
                ctx, "l1", self._l1_sections(guard), Layer1Output.model_validate_json
            )
        ctx.layers_executed.append("l1")

        if l1.status == "clarify":
            return await self._finish_clarify(ctx, l1, guard)

        draft_report: OutputGuardReport | None = None
        skip = None
        if request.mode == "auto":
            async with self._node(ctx, "auto_skip_gate"):
                inputs = AutoSkipInputs(
                    l1=l1,
                    task=guard.task,
                    raw_source_count=len(guard.sources),
                    input_guard_warning_count=len(guard.warnings),
                    caller_task_category=request.caller_task_category,
                    draft_guard_passed=None,
                )
                skip = evaluate_prechecks(inputs, self._config.policy.auto_skip)
                if not skip.failed:
                    draft_report = self._output_guard.check_draft(l1.initial_draft, task=guard.task)
                    skip = evaluate_auto_skip(
                        AutoSkipInputs(
                            l1=l1,
                            task=inputs.task,
                            raw_source_count=inputs.raw_source_count,
                            input_guard_warning_count=inputs.input_guard_warning_count,
                            caller_task_category=inputs.caller_task_category,
                            draft_guard_passed=draft_report.passed,
                        ),
                        self._config.policy.auto_skip,
                    )
        decision = route_after_layer1(mode=request.mode, l1=l1, skip=skip)
        self._apply_route(ctx, decision)

        if decision.route == "auto_exit":
            if draft_report is None:  # pragma: no cover - auto_exit implies a passed draft
                raise InternalError("auto_exit without a draft Output Guard report")
            for node in ("l2", "l3", "l4", "output_guard"):
                self._event(ctx, node, "skip", outcome="auto_exit")
            ctx.add_warnings(draft_report.warning_texts())
            return self._ok(ctx, l1.initial_draft, "layer1_auto")

        if decision.escalate_deadline:
            ctx.deadline.extend_to(self._models.deadlines.full_s)
        return await self._review_chain(ctx, l1, guard)

    async def _finish_clarify(
        self, ctx: RunContext, l1: Layer1Output, guard: InputGuardResult
    ) -> PipelineResponse:
        decision = route_after_layer1(mode=ctx.request.mode, l1=l1)
        self._apply_route(ctx, decision)
        async with self._node(ctx, "output_guard_clarify"):
            report = self._output_guard.check_clarifying_question(
                l1.clarifying_question, task=guard.task
            )
            if not report.passed:
                raise OutputGuardFailedError(
                    failed_layer="output_guard", violation_categories=report.violation_categories
                )
        ctx.add_warnings(report.warning_texts())
        return PipelineResponse(
            run_id=ctx.run_id,
            mode=ctx.request.mode,
            status="clarification_required",
            final_output=None,
            clarifying_question=l1.clarifying_question,
            warnings=list(ctx.warnings),
            lineage=self._lineage(ctx, "none"),
            cost=self._cost(ctx),
        )

    async def _review_chain(
        self, ctx: RunContext, l1: Layer1Output, guard: InputGuardResult
    ) -> PipelineResponse:
        registry = LedgerRegistry.from_layer1(
            task=guard.task, l1=l1, sources=guard.sanitized_sources
        )
        ctx.registry = registry

        async with self._node(ctx, "l2"):
            l2 = await self._call_tier(
                ctx,
                "l2",
                self._chain_sections(registry.ledger, draft=l1.initial_draft, draft_rank=None),
                Layer2Output.model_validate_json,
            )
            registry.apply_layer2(l2)
        ctx.layers_executed.append("l2")

        async with self._node(ctx, "l3"):
            l3 = await self._call_tier(
                ctx,
                "l3",
                self._chain_sections(
                    registry.ledger,
                    draft=l1.initial_draft,
                    draft_rank=None,
                    critique=l2.model_dump_json(),
                ),
                Layer3Output.model_validate_json,
            )
            registry.apply_layer3(l3)
        ctx.layers_executed.append("l3")
        blueprint = l3.execution_blueprint

        async with self._node(ctx, "l4"):
            l4 = await self._call_tier(
                ctx,
                "l4",
                self._chain_sections(
                    registry.ledger,
                    draft=l1.initial_draft,
                    draft_rank=2,
                    critique=l2.model_dump_json(),
                    blueprint=blueprint,
                ),
                Layer4Output.model_validate_json,
            )
        ctx.layers_executed.append("l4")

        async with self._node(ctx, "output_guard"):
            report = self._output_guard.check_layer4(l4, ledger=registry.ledger)

        async def repair(round_number: int, failed: OutputGuardReport) -> OutputGuardReport:
            previous = failed.parsed.model_dump_json() if failed.parsed else last_raw[0]
            async with self._node(ctx, f"repair_{round_number}"):
                raw = await self._call_tier(
                    ctx,
                    "repair",
                    [
                        *self._chain_sections(
                            registry.ledger, draft=None, draft_rank=None, blueprint=blueprint
                        ),
                        ContextSection(
                            "violations",
                            [
                                {"category": f.category, "rule": f.rule, "location": f.location}
                                for f in failed.blocking
                            ],
                            trusted=True,
                        ),
                        ContextSection("previous_layer4_output", previous, trusted=False),
                    ],
                    _identity,
                    schema_retry=False,  # one attempt per repair round, no nested retry
                )
                ctx.repair_count = round_number
                ctx.layers_executed.append("repair")
                last_raw[0] = raw
                return self._output_guard.check_layer4(raw, ledger=registry.ledger)

        last_raw = [l4.model_dump_json()]
        outcome = await run_repair_loop(
            report, max_rounds=self._models.repair.max_rounds, repair=repair
        )
        accepted = outcome.report.parsed
        if accepted is None:  # pragma: no cover - a passing layer4 report always parses
            raise InternalError("accepted Layer 4 output missing")
        registry.apply_layer4(
            accepted, producer_layer="l4" if outcome.repairs_done == 0 else "repair"
        )
        ctx.add_warnings(outcome.report.warning_texts())
        return self._ok(ctx, accepted.final_output, outcome.final_producer)

    # ---------------------------------------------------------------- sections
    def _l1_sections(self, guard: InputGuardResult) -> list[ContextSection]:
        return [
            ContextSection("output_schema", _OUTPUT_SCHEMAS["l1"], trusted=True),
            ContextSection(
                "source_index", [s.source_id for s in guard.sanitized_sources], trusted=True
            ),
            ContextSection("original_task", guard.task, trusted=False),
            *_source_sections(guard.sanitized_sources),
        ]

    def _chain_sections(
        self,
        ledger: ContextLedger,
        *,
        draft: str | None,
        draft_rank: int | None,
        critique: str | None = None,
        blueprint: str | None = None,
    ) -> list[ContextSection]:
        sections = [
            ContextSection("output_schema", None, trusted=True),  # replaced in _call_tier
            ContextSection("ledger_index", _ledger_index(ledger), trusted=True),
            ContextSection("original_task", ledger.original_task, trusted=False),
        ]
        sections += [
            ContextSection(f"requirement {r.requirement_id}", r.original_text, trusted=False)
            for r in ledger.requirements
        ]
        for risk in ledger.risks:
            mandatory = risk.severity == "load_bearing" and risk.status in _OPEN_RISK
            rank = 0 if risk.severity == "polish" else 1
            sections.append(
                ContextSection(
                    f"risk {risk.risk_id}",
                    risk.description,
                    trusted=False,
                    mandatory=mandatory,
                    drop_rank=rank,
                )
            )
        for item in ledger.contradictions:
            sections.append(
                ContextSection(
                    f"contradiction {item.id}",
                    item.summary,
                    trusted=False,
                    mandatory=item.status != "resolved",
                    drop_rank=1,
                )
            )
        optional_lists = (
            (
                "discarded_findings",
                [f"{d.finding} ({d.reason})" for d in ledger.discarded_findings],
                0,
            ),
            ("key_findings", ledger.key_findings, 1),
            ("assumptions", ledger.assumptions, 1),
        )
        for name, items, rank in optional_lists:
            if items:
                sections.append(
                    ContextSection(
                        name, "\n".join(items), trusted=False, mandatory=False, drop_rank=rank
                    )
                )
        sections += _source_sections(ledger.source_refs)
        if draft is not None:
            sections.append(
                ContextSection(
                    "layer1_draft",
                    draft,
                    trusted=False,
                    mandatory=draft_rank is None,
                    drop_rank=draft_rank or 0,
                )
            )
        if critique is not None:
            sections.append(
                ContextSection(
                    "layer2_critique",
                    critique,
                    trusted=False,
                    mandatory=blueprint is None,
                    drop_rank=2,
                )
            )
        if blueprint is not None:
            sections.append(ContextSection("layer3_blueprint", blueprint, trusted=False))
        return sections

    # --------------------------------------------------------------- tier call
    def _budget(self, tier: TierName) -> ContextBudget:
        cfg = self._models.tiers[tier]
        window = min(self._models.aliases[a].context_window_tokens for a in cfg.aliases)
        return ContextBudget(
            context_window_tokens=window,
            max_output_tokens=cfg.max_output_tokens,
            safety_margin_tokens=self._models.context.safety_margin_tokens,
        )

    async def _call_tier[T](
        self,
        ctx: RunContext,
        tier: TierName,
        sections: list[ContextSection],
        parse: Callable[[str], T],
        *,
        schema_retry: bool = True,
    ) -> T:
        ctx.deadline.ensure_time_left(tier)
        sections = [
            ContextSection("output_schema", _OUTPUT_SCHEMAS[tier], trusted=True)
            if s.name == "output_schema"
            else s
            for s in sections
        ]
        nonce = new_nonce()
        mode = ctx.request.mode

        def render(current: tuple[ContextSection, ...]) -> tuple[ChatMessage, ...]:
            return render_messages(tier, current, mode=mode, nonce=nonce)

        projection = project(
            sections,
            self._budget(tier),
            render=render,
            content_of=lambda m: m.content,
            bytes_per_token=self._models.context.fallback_bytes_per_token,
        )
        if projection.dropped:
            if ctx.registry is None:  # pragma: no cover - L1 sections are all mandatory
                raise InternalError("context dropped before the ledger exists")
            ctx.registry.record_discarded(
                DiscardedFinding(
                    finding=f"context section '{s.name}' omitted from {tier} prompt",
                    reason="context_projection_budget",
                )
                for s in projection.dropped
            )
            ctx.warnings.append(f"context_projection_dropped:{tier}:{len(projection.dropped)}")
        result = await self._attempts.run(
            TierCall(
                tier=tier,
                messages=projection.messages,
                est_input_tokens=projection.est_input_tokens,
                parse=parse,
                schema_retry=schema_retry,
            ),
            run_id=ctx.run_id,
            deadline=ctx.deadline,
            sink=ctx.record_attempt,
        )
        return result.value

    # ----------------------------------------------------------------- results
    def _apply_route(self, ctx: RunContext, decision: RouteDecision) -> None:
        ctx.routing_reason = decision.reason
        ctx.advisory_hop_matched_policy = decision.advisory_hop_matched_policy

    def _ok(self, ctx: RunContext, final_output: str, producer: FinalProducer) -> PipelineResponse:
        status: OutcomeStatus = "ok_with_warnings" if ctx.warnings else "ok"
        return PipelineResponse(
            run_id=ctx.run_id,
            mode=ctx.request.mode,
            status=status,
            final_output=final_output,
            warnings=list(ctx.warnings),
            lineage=self._lineage(ctx, producer),
            cost=self._cost(ctx),
        )

    def _failure(self, ctx: RunContext, exc: MeridianError) -> PipelineResponse:
        status: OutcomeStatus = "rejected" if exc.code in _REJECTED_CODES else "failed"
        return PipelineResponse(
            run_id=ctx.run_id,
            mode=ctx.request.mode,
            status=status,
            final_output=None,
            warnings=list(ctx.warnings),
            lineage=self._lineage(ctx, "none"),
            cost=self._cost(ctx),
            error=exc.to_envelope(),
        )

    def _lineage(self, ctx: RunContext, producer: FinalProducer) -> Lineage:
        return Lineage(
            layers_executed=list(ctx.layers_executed),
            final_producer=producer,
            repair_count=ctx.repair_count,
            routing_reason=ctx.routing_reason,
            advisory_hop_matched_policy=ctx.advisory_hop_matched_policy,
        )

    def _cost(self, ctx: RunContext, *, force: ReconciliationStatus | None = None) -> CostSummary:
        attempts = list(ctx.attempts.values())
        if not attempts:
            return CostSummary.zero(force or "none")
        statuses = {a.reconciliation_status for a in attempts}
        status: ReconciliationStatus
        if force is not None:
            status = force
        elif "uncertain" in statuses:
            status = "uncertain"
        elif statuses == {"mock_zero"}:
            status = "mock_zero"
        else:
            # Known costs (provider_reported or pricing_table) are reconciled.
            status = "reconciled"
        by_layer: dict[str, Decimal] = {}
        by_attempt: dict[str, Decimal] = {}
        for attempt in attempts:
            cost = attempt.computed_cost_usd
            if cost is None:
                continue  # unknown cost is never reported as $0 (spec 6.3)
            by_attempt[attempt.attempt_id] = cost
            by_layer[attempt.tier] = by_layer.get(attempt.tier, Decimal("0")) + cost
        settled = sum(by_attempt.values(), Decimal("0"))
        return CostSummary(
            reserved_usd=Decimal("0"),
            actual_reported_usd=settled,
            estimated_usd=Decimal("0"),
            uncertain_usd=Decimal("0"),  # Gate 4: holds the uncertain reservations' estimates
            cost_by_layer=by_layer,
            cost_by_attempt=by_attempt,
            reconciliation_status=status,
        )

    async def _with_ledger_cost(
        self, ctx: RunContext, response: PipelineResponse
    ) -> PipelineResponse:
        """Replace the attempt-derived cost with the ledger's authoritative run totals."""
        if self._cost_reader is None:
            return response
        snapshot = await self._cost_reader.run_cost(ctx.run_id)
        if snapshot is None:
            raise PersistenceFailedError(failed_layer="persistence")
        return response.model_copy(update={"cost": _merge_ledger_cost(response.cost, snapshot)})

    async def _persist(self, ctx: RunContext, response: PipelineResponse) -> PipelineResponse:
        """Write telemetry + the final response. Never re-runs a model call on failure."""
        try:
            response = await self._with_ledger_cost(ctx, response)
            for attempt in ctx.attempts.values():
                await self._store.record_attempt(attempt)
            for event in ctx.node_events:
                await self._store.record_node_event(event)
            await self._store.complete_run(
                ctx.run_id,
                status=response.status,
                response_json=response.model_dump_json(),
                error_code=response.error.code if response.error else None,
            )
        except MeridianError:
            return PipelineResponse(
                run_id=ctx.run_id,
                mode=ctx.request.mode,
                status="failed",
                final_output=None,
                warnings=list(ctx.warnings),
                lineage=self._lineage(ctx, "none"),
                cost=self._cost(ctx, force="uncertain"),
                error=PersistenceFailedError(failed_layer="persistence").to_envelope(),
            )
        return response

    @staticmethod
    def _result(ctx: RunContext, response: PipelineResponse) -> RunResult:
        return RunResult(
            response=response,
            attempts=tuple(ctx.attempts.values()),
            node_events=tuple(ctx.node_events),
            ledger=ctx.registry.ledger if ctx.registry else None,
        )

    # ------------------------------------------------------------- node events
    def _event(
        self,
        ctx: RunContext,
        node: str,
        phase: NodePhase,
        *,
        duration_ms: int | None = None,
        outcome: str | None = None,
    ) -> None:
        ctx.node_events.append(
            NodeEvent(
                event_id=self._new_id(),
                run_id=ctx.run_id,
                node_name=node,
                phase=phase,
                duration_ms=duration_ms,
                outcome=outcome,
                ts=self._now(),
            )
        )

    @asynccontextmanager
    async def _node(self, ctx: RunContext, node: str) -> AsyncIterator[None]:
        started = self._monotonic()
        self._event(ctx, node, "enter")
        try:
            yield
        except BaseException as exc:
            code = exc.code if isinstance(exc, MeridianError) else type(exc).__name__
            self._event(ctx, node, "error", duration_ms=self._ms_since(started), outcome=code[:64])
            raise
        self._event(ctx, node, "exit", duration_ms=self._ms_since(started), outcome="ok")

    def _ms_since(self, started: float) -> int:
        return max(0, round((self._monotonic() - started) * 1000))


def _merge_ledger_cost(cost: CostSummary, snapshot: RunCostSnapshot) -> CostSummary:
    """Ledger totals win over attempt sums; anything still booked as uncertain or
    reserved (never settled) makes the whole run ``uncertain``."""
    status: ReconciliationStatus = cost.reconciliation_status
    if status == "mock_zero" and not (snapshot.settled_usd or snapshot.uncertain_usd):
        # Mock attempts settle at exactly $0; the ledger's worst-case estimates
        # for them are hypothetical and mock_zero summaries carry no amounts.
        return cost
    if snapshot.uncertain_usd > 0 or snapshot.reserved_usd > 0:
        status = "uncertain"
    elif status == "none" and snapshot.settled_usd > 0:  # pragma: no cover - defensive
        status = "reconciled"
    return CostSummary(
        reserved_usd=snapshot.reserved_usd,
        actual_reported_usd=snapshot.settled_usd,
        estimated_usd=snapshot.estimated_usd,
        uncertain_usd=snapshot.uncertain_usd,
        cost_by_layer=dict(cost.cost_by_layer),
        cost_by_attempt=dict(cost.cost_by_attempt),
        reconciliation_status=status,
        budget_overrun=snapshot.budget_overrun,
    )


def _identity(text: str) -> str:
    return text


def _ledger_index(ledger: ContextLedger) -> dict[str, object]:
    """Trusted, code-produced view: IDs and enum statuses only (no model prose)."""
    return {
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


def _source_sections(sources: Sequence[SourceRef]) -> list[ContextSection]:
    return [
        ContextSection(f"source {s.source_id}", f"label: {s.label}\n\n{s.content}", trusted=False)
        for s in sources
    ]
