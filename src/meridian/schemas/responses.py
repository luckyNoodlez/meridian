"""Outbound response contracts and telemetry record types."""

from __future__ import annotations

from typing import Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from meridian.schemas.common import (
    CostSummary,
    FinalProducer,
    OutcomeStatus,
    ReconciliationStatus,
    RequestMode,
    StrictBaseModel,
    TierName,
    UsdAmount,
)

ErrorCode = Literal[
    "invalid_request",
    "unauthorized",
    "rate_limited",
    "body_too_large",
    "idempotency_conflict",
    "idempotency_key_in_progress",
    "input_guard_rejected",
    "context_budget_exceeded",
    "budget_exceeded",
    "deadline_exceeded",
    "tier_exhausted",
    "output_guard_failed",
    "dependency_unavailable",
    "persistence_failed",
    "schema_validation_failed",
    "internal_error",
]

CostSource = Literal["provider_reported", "pricing_table", "estimated", "uncertain", "mock"]
AttemptStatus = Literal[
    "success",
    "http_error",
    "timeout",
    "transport_error",
    "schema_invalid",
    "cancelled",
    "circuit_open",
]
NodePhase = Literal["enter", "exit", "skip", "error"]

_REPAIR_COUNT_BY_PRODUCER: dict[str, int] = {"layer4_repair_1": 1, "layer4_repair_2": 2}


class ErrorEnvelope(StrictBaseModel):
    code: ErrorCode
    message: str = Field(min_length=1, max_length=500)  # safe summary; never raw prompt/secrets
    failed_layer: str | None = None
    violation_categories: list[str] = Field(default_factory=list)
    retryable: bool = False


class Lineage(StrictBaseModel):
    layers_executed: list[TierName]
    final_producer: FinalProducer
    repair_count: int = Field(ge=0, le=2)
    routing_reason: str = Field(max_length=500)
    advisory_hop_matched_policy: bool | None = None

    @model_validator(mode="after")
    def check_producer_consistency(self) -> Self:
        expected = _REPAIR_COUNT_BY_PRODUCER.get(self.final_producer)
        if expected is not None and self.repair_count != expected:
            raise ValueError("repair_count inconsistent with final_producer")
        if self.layers_executed.count("repair") != self.repair_count:
            raise ValueError("repair_count inconsistent with layers_executed")
        if self.final_producer.startswith("layer4") and "l4" not in self.layers_executed:
            raise ValueError("layer4 producer requires l4 in layers_executed")
        if self.final_producer == "layer1_auto" and (
            "l1" not in self.layers_executed or set(self.layers_executed) - {"l1"}
        ):
            raise ValueError("layer1_auto producer requires layers_executed == ['l1']")
        return self


class PipelineResponse(StrictBaseModel):
    run_id: str = Field(min_length=1, max_length=64)
    mode: RequestMode
    status: OutcomeStatus
    final_output: str | None
    clarifying_question: str | None = None
    warnings: list[str] = Field(default_factory=list)
    lineage: Lineage
    cost: CostSummary
    error: ErrorEnvelope | None = None

    @model_validator(mode="after")
    def check_status_contract(self) -> Self:
        if self.status in ("ok", "ok_with_warnings"):
            if self.final_output is None or not self.final_output.strip():
                raise ValueError("ok statuses require final_output")
            if self.error is not None:
                raise ValueError("ok statuses cannot carry an error")
            if self.lineage.final_producer == "none":
                raise ValueError("ok statuses require a final_producer")
            if self.status == "ok" and self.warnings:
                raise ValueError("status 'ok' cannot carry warnings; use ok_with_warnings")
            if self.status == "ok_with_warnings" and not self.warnings:
                raise ValueError("ok_with_warnings requires at least one warning")
        elif self.status == "clarification_required":
            if not (self.clarifying_question and self.clarifying_question.strip()):
                raise ValueError("clarification_required needs clarifying_question")
            if self.final_output is not None:
                raise ValueError("clarification_required cannot carry final_output")
        else:  # rejected | failed: fail closed
            if self.final_output is not None:
                raise ValueError("rejected/failed responses must not carry final_output")
            if self.error is None:
                raise ValueError("rejected/failed responses require an error envelope")
        return self


class NodeEvent(StrictBaseModel):
    """Deterministic pipeline node event (never a paid model call)."""

    event_id: str = Field(min_length=1, max_length=64)
    run_id: str = Field(min_length=1, max_length=64)
    node_name: str = Field(min_length=1, max_length=64)
    phase: NodePhase
    duration_ms: int | None = Field(default=None, ge=0)
    outcome: str | None = Field(default=None, max_length=64)
    ts: AwareDatetime


class AttemptRecord(StrictBaseModel):
    """One paid (or mock) model call attempt. Unique per attempt_id."""

    attempt_id: str = Field(min_length=1, max_length=64)
    run_id: str = Field(min_length=1, max_length=64)
    reservation_id: str = Field(min_length=1, max_length=64)
    tier: TierName
    requested_alias: str = Field(pattern=r"^l[1-4]-(primary|backup)$")
    actual_model: str = Field(min_length=1, max_length=200)  # from response payload or "unknown"
    provider: str = Field(min_length=1, max_length=64)
    attempt_number: int = Field(ge=1, le=3)
    retry_reason: str | None = Field(default=None, max_length=200)
    fallback_reason: str | None = Field(default=None, max_length=200)
    est_input_tokens: int = Field(ge=0)
    actual_input_tokens: int | None = Field(default=None, ge=0)
    actual_output_tokens: int | None = Field(default=None, ge=0)
    computed_cost_usd: UsdAmount | None = None
    cost_source: CostSource
    latency_ms: int = Field(ge=0)
    http_status: int | None = Field(default=None, ge=100, le=599)
    status: AttemptStatus
    reconciliation_status: ReconciliationStatus
    ts: AwareDatetime

    @model_validator(mode="after")
    def check_cost_semantics(self) -> Self:
        # Missing cost is never silently $0: uncertain cost must not claim a value
        # sourced from the provider/pricing table.
        if self.cost_source in ("provider_reported", "pricing_table") and (
            self.computed_cost_usd is None
        ):
            raise ValueError("reported/priced cost_source requires computed_cost_usd")
        if self.cost_source == "mock" and self.reconciliation_status != "mock_zero":
            raise ValueError("mock cost_source requires mock_zero reconciliation")
        return self
