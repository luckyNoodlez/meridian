"""Per-layer structured outputs and the normalized ContextLedger.

Model outputs are validated with ``model_validate_json`` against these classes.
Fields in layer outputs intentionally have NO defaults: a missing key must fail
strict validation instead of silently becoming an empty value.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Literal, Self

from pydantic import Field, model_validator

from meridian.schemas.common import (
    CONTRADICTION_ID_PATTERN,
    REQUIREMENT_ID_PATTERN,
    RISK_ID_PATTERN,
    SHA256_HEX_PATTERN,
    Confidence,
    ContradictionCause,
    ContradictionItem,
    DiscardedFinding,
    ModelRequirementStatus,
    RequirementId,
    RequirementItem,
    RiskId,
    RiskItem,
    RiskSeverity,
    RiskStatus,
    SourceId,
    SourceRef,
    StrictBaseModel,
    sha256_hex,
)


def _require_unique(values: Iterable[str], what: str) -> None:
    seen: set[str] = set()
    for value in values:
        if value in seen:
            raise ValueError(f"duplicate {what}")
        seen.add(value)


class ContextLedger(StrictBaseModel):
    original_task: str = Field(min_length=1, max_length=16000)
    original_task_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    requirements: list[RequirementItem]
    risks: list[RiskItem]
    contradictions: list[ContradictionItem]
    key_findings: list[str]
    discarded_findings: list[DiscardedFinding]
    assumptions: list[str]
    source_refs: list[SourceRef]
    projection_version: str = "v1"

    @model_validator(mode="after")
    def check_unique_ids_and_hash(self) -> Self:
        if sha256_hex(self.original_task) != self.original_task_sha256:
            raise ValueError("original_task_sha256 does not match original_task")
        _require_unique((r.requirement_id for r in self.requirements), "requirement_id")
        _require_unique((k.risk_id for k in self.risks), "risk_id")
        _require_unique((c.id for c in self.contradictions), "contradiction id")
        _require_unique((s.source_id for s in self.source_refs), "source_id")
        return self


class Layer1Output(StrictBaseModel):
    status: Literal["ok", "clarify"]
    complexity: Literal["simple", "moderate", "complex"]
    ambiguity_detected: bool
    clarifying_question: str
    requirements: list[str]
    load_bearing_risks: list[str]
    polish_notes: list[str]
    contradictions: list[str]
    runtime_caveats: list[str]
    assumptions: list[str]
    initial_draft: str
    suggested_next_hop: Literal["auto_exit", "review_chain", "stop_for_user"]  # ADVISORY ONLY
    confidence: Confidence
    confidence_rationale: str

    @model_validator(mode="after")
    def check_clarify_invariants(self) -> Self:
        if self.status == "clarify":
            if not self.clarifying_question.strip():
                raise ValueError("clarify status requires non-empty clarifying_question")
            if self.initial_draft.strip():
                raise ValueError("clarify status requires empty initial_draft")
            if self.suggested_next_hop != "stop_for_user":
                raise ValueError("clarify status requires suggested_next_hop='stop_for_user'")
        else:
            if self.clarifying_question.strip():
                raise ValueError("ok status must have empty clarifying_question")
            if self.suggested_next_hop == "stop_for_user":
                raise ValueError("ok status cannot request stop_for_user")
            if not self.requirements:
                raise ValueError("ok status requires at least one extracted requirement")
            if not self.initial_draft.strip():
                raise ValueError("ok status requires non-empty initial_draft")
        return self


class RequirementStatusUpdate(StrictBaseModel):
    """A model-proposed status change, merged by ID onto the authoritative ledger."""

    requirement_id: str = Field(pattern=REQUIREMENT_ID_PATTERN)
    status: ModelRequirementStatus  # models can never claim independently_verified
    evidence: str = Field(max_length=2000)


class RiskStatusUpdate(StrictBaseModel):
    risk_id: str = Field(pattern=RISK_ID_PATTERN)
    status: RiskStatus
    evidence: str = Field(max_length=2000)


class NewRisk(StrictBaseModel):
    description: str = Field(min_length=1, max_length=2000)
    severity: RiskSeverity


class NewContradiction(StrictBaseModel):
    cause: ContradictionCause
    summary: str = Field(min_length=1, max_length=2000)


class ContradictionResolution(StrictBaseModel):
    contradiction_id: str = Field(pattern=CONTRADICTION_ID_PATTERN)
    status: Literal["resolved", "unresolved"]
    resolution: str = Field(max_length=2000)


class Layer2Output(StrictBaseModel):
    """Concise structured critique referencing ledger IDs."""

    requirement_updates: list[RequirementStatusUpdate]
    risk_updates: list[RiskStatusUpdate]
    new_risks: list[NewRisk]
    contradictions: list[NewContradiction]
    key_findings: list[str]
    confidence: Confidence
    confidence_rationale: str

    @model_validator(mode="after")
    def check_unique_targets(self) -> Self:
        _require_unique((u.requirement_id for u in self.requirement_updates), "requirement_id")
        _require_unique((u.risk_id for u in self.risk_updates), "risk_id")
        return self


class Layer3Output(StrictBaseModel):
    """Reconciles L1 + L2 into an execution blueprint."""

    resolved_requirement_updates: list[RequirementStatusUpdate]
    risk_updates: list[RiskStatusUpdate]
    contradiction_resolutions: list[ContradictionResolution]
    execution_blueprint: str = Field(min_length=1)
    discarded_findings_with_reason: list[DiscardedFinding]
    assumptions_verified: list[str]

    @model_validator(mode="after")
    def check_unique_targets(self) -> Self:
        _require_unique(
            (u.requirement_id for u in self.resolved_requirement_updates), "requirement_id"
        )
        _require_unique((u.risk_id for u in self.risk_updates), "risk_id")
        _require_unique(
            (c.contradiction_id for c in self.contradiction_resolutions), "contradiction_id"
        )
        return self


class Layer4Output(StrictBaseModel):
    final_output: str = Field(min_length=1)
    requirement_ids_addressed: list[RequirementId]
    requirement_ids_unresolved: list[RequirementId]
    risk_ids_addressed: list[RiskId]
    risk_ids_unresolved: list[RiskId]
    assumptions_introduced: list[str]
    source_ids_used: list[SourceId]
    output_format: Literal["markdown", "json", "code", "plain"]

    @model_validator(mode="after")
    def check_id_sets(self) -> Self:
        _require_unique(self.requirement_ids_addressed, "requirement_id")
        _require_unique(self.requirement_ids_unresolved, "requirement_id")
        _require_unique(self.risk_ids_addressed, "risk_id")
        _require_unique(self.risk_ids_unresolved, "risk_id")
        _require_unique(self.source_ids_used, "source_id")
        if set(self.requirement_ids_addressed) & set(self.requirement_ids_unresolved):
            raise ValueError("requirement_id cannot be both addressed and unresolved")
        if set(self.risk_ids_addressed) & set(self.risk_ids_unresolved):
            raise ValueError("risk_id cannot be both addressed and unresolved")
        return self
