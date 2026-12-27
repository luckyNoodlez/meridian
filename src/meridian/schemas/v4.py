"""Meridian v4.1 strict receipt, manifest, verdict, and ledger schemas.

All monetary fields use ``Decimal`` (``NUMERIC(12, 8)`` scale, never float).
``RunReceipt.compute_receipt_hash()`` excludes ``receipt_hash`` itself and
normalizes every ``Decimal`` canonically before SHA-256 hashing.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from meridian.schemas.common import ReservationStatus

MONEY_QUANT = Decimal("0.00000001")
WindowKind = Literal["daily", "monthly", "outstanding"]
RoleName = Literal["planner", "executor", "verifier", "judge", "tool"]
OperationState = Literal[
    "pending", "denied", "reserved", "released", "executing", "uncertain", "reconciled"
]
FinancialEventKind = Literal["transition", "correction", "recovery"]
LedgerActorName = Literal[
    "worker", "gateway", "dispatcher", "reaper", "operator", "provider_reconciliation"
]
DuplicateEffectsPolicy = Literal["forbid", "idempotent_receiver", "compensatable", "allow"]
RunMode = Literal["standard", "degraded_no_oracle", "shadow", "replay"]


class _V4Base(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class ScopeSnapshot(_V4Base):
    scope_id: str
    window_kind: WindowKind
    window_start: AwareDatetime | str
    decision: Literal["admitted", "denied"] | None = None
    snapshot_exposure: Decimal | None = None
    snapshot_cap: Decimal | None = None


class ModelConfigSpec(_V4Base):
    config_id: str
    config_hash: str
    adapter: str
    model: str
    max_retries: Literal[0] = 0
    max_output_tokens: int = Field(ge=1)
    cache_ttl: Literal["5m", "1h", "none"] = "none"


class TypedVerdict(_V4Base):
    stage_id: str
    manifest_revision: str
    candidate_hash: str
    workspace_epoch: int = Field(ge=1)
    operation_id: str
    passed: bool
    summary: str = ""
    oracle_mode: Literal["held_out_oracle", "degraded_same_origin_review_required"] = (
        "held_out_oracle"
    )


class FinancialEvent(_V4Base):
    event_id: int | None = None
    operation_id: str | None = None
    reservation_id: str
    from_state: ReservationStatus | None = None
    to_state: ReservationStatus
    reserved_delta: Decimal
    reconciled_delta: Decimal
    uncertain_delta: Decimal
    actor: LedgerActorName
    kind: FinancialEventKind = "transition"
    settlement_key: str | None = None
    evidence_ref: str | None = None
    scopes: list[ScopeSnapshot] = Field(default_factory=list)
    reason: str | None = None
    created_at: AwareDatetime | None = None


class ReceiptOperation(_V4Base):
    operation_id: str
    stage_id: str
    role: RoleName
    op_seq: int = Field(ge=1)
    status: OperationState
    max_usd: Decimal
    actual_usd: Decimal | None = None
    manifest_revision: str
    original_scopes: list[ScopeSnapshot] = Field(default_factory=list)
    denial_reason: str | None = None
    provider_request_id: str | None = None
    workspace_epoch: int | None = None


class StageContract(_V4Base):
    stage_id: str
    budget_cap_usd: Decimal = Field(ge=Decimal("0"))
    timeout_seconds: int = Field(ge=1)
    duplicate_effects_policy: DuplicateEffectsPolicy = "forbid"
    allowed_tools: list[str] = Field(default_factory=list)


class RunManifest(_V4Base):
    run_id: str
    manifest_revision: str
    base_commit: str
    run_mode: RunMode = "standard"
    allowed_tools: dict[str, list[str]] = Field(default_factory=dict)
    pinned_model_config: dict[str, ModelConfigSpec] = Field(
        default_factory=dict, alias="model_config"
    )
    gate_enforcement_levels: dict[str, str] = Field(default_factory=dict)
    stages: list[StageContract] = Field(default_factory=list)


class RefusedPublicationRecord(_V4Base):
    run_id: str
    stage_id: str
    operation_id: str
    workspace_epoch: int
    head_epoch_at_attempt: int | None = None
    reason: str


class QuarantineRecordView(_V4Base):
    operation_id: str
    run_id: str
    manifest_revision: str
    quarantined_at: AwareDatetime
    disposition: Literal["reconcile", "reissue", "replace", "escalate"] | None = None
    decided_at: AwareDatetime | None = None
    replacement_operation_id: str | None = None
    settlement_evidence_ref: str | None = None


class ReaperLogRecord(_V4Base):
    operation_id: str
    reservation_id: str
    decision: Literal["released", "quarantined"]
    lease_expired_at: AwareDatetime


class AdapterIncidentRecord(_V4Base):
    adapter: str
    operation_id: str | None = None
    kind: Literal["overcharge", "token_anomaly", "dedupe_violation", "other"]
    max_usd: Decimal | None = None
    actual_usd: Decimal | None = None
    detail: str | None = None


class OvercommittedScope(_V4Base):
    scope_id: str
    window_kind: WindowKind
    window_start: AwareDatetime | str
    cap_usd: Decimal
    exposure_usd: Decimal
    overcommitted_usd: Decimal


def _canonicalize(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value.quantize(MONEY_QUANT), "f")
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _canonicalize(v) for k, v in sorted(value.items(), key=lambda i: str(i[0]))}
    if isinstance(value, list | tuple):
        return [_canonicalize(v) for v in value]
    return value


class RunReceipt(_V4Base):
    run_id: str
    manifest_revision: str
    run_mode: RunMode = "standard"
    base_commit: str
    operations: list[ReceiptOperation] = Field(default_factory=list)
    events: list[FinancialEvent] = Field(default_factory=list)
    verdicts: list[TypedVerdict] = Field(default_factory=list)
    refused_publications: list[RefusedPublicationRecord] = Field(default_factory=list)
    quarantine_records: list[QuarantineRecordView] = Field(default_factory=list)
    reaper_log: list[ReaperLogRecord] = Field(default_factory=list)
    overcommitted_scopes: list[OvercommittedScope] = Field(default_factory=list)
    adapter_incidents: list[AdapterIncidentRecord] = Field(default_factory=list)
    command_logs_uri: str | None = None
    receipt_hash: str | None = None

    def compute_receipt_hash(self) -> str:
        """SHA-256 over the canonical JSON payload excluding ``receipt_hash`` itself."""
        dumped = self.model_dump(mode="python", by_alias=True, exclude={"receipt_hash"})
        canonical = _canonicalize(dumped)
        encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    def with_hash(self) -> RunReceipt:
        return self.model_copy(update={"receipt_hash": self.compute_receipt_hash()})
