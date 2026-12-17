"""Strict base model, shared domain literals and normalized ledger items."""

from __future__ import annotations

import hashlib
import re
from decimal import Decimal
from typing import Annotated, Any, Literal, Self

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    ValidationInfo,
    model_validator,
)

RequestMode = Literal["full", "auto", "clarify"]
TierName = Literal["l1", "l2", "l3", "l4", "repair"]
OutcomeStatus = Literal[
    "ok",
    "ok_with_warnings",
    "clarification_required",
    "rejected",
    "failed",
]
FinalProducer = Literal["none", "layer1_auto", "layer4", "layer4_repair_1", "layer4_repair_2"]
ReconciliationStatus = Literal["reconciled", "estimated", "uncertain", "mock_zero", "none"]
ReservationStatus = Literal[
    "reserved", "executing", "reconciled", "uncertain", "released_unexecuted"
]
Confidence = Literal["high", "medium", "low"]
RequirementStatus = Literal["acknowledged", "addressed", "independently_verified", "unresolved"]
# Statuses a *model* may assign. "independently_verified" is reserved for
# deterministic guard checks / the eval scorer.
ModelRequirementStatus = Literal["acknowledged", "addressed", "unresolved"]
RiskStatus = Literal["open", "mitigated", "accepted", "unresolved"]
RiskSeverity = Literal["load_bearing", "polish"]
ContradictionCause = Literal["assumption", "definition", "timeframe", "evidence"]

REQUIREMENT_ID_PATTERN = r"^R[0-9]{2,4}$"
RISK_ID_PATTERN = r"^K[0-9]{2,4}$"
SOURCE_ID_PATTERN = r"^S[0-9]{2,4}$"
CONTRADICTION_ID_PATTERN = r"^C[0-9]{2,4}$"
SHA256_HEX_PATTERN = r"^[a-f0-9]{64}$"

RequirementId = Annotated[str, Field(pattern=REQUIREMENT_ID_PATTERN)]
RiskId = Annotated[str, Field(pattern=RISK_ID_PATTERN)]
SourceId = Annotated[str, Field(pattern=SOURCE_ID_PATTERN)]
ContradictionId = Annotated[str, Field(pattern=CONTRADICTION_ID_PATTERN)]

USD_QUANTUM = Decimal("0.00000001")  # NUMERIC(12, 8)
_PLAIN_DECIMAL = re.compile(r"-?[0-9]+(\.[0-9]+)?")


def sha256_hex(text: str) -> str:
    """SHA-256 hex digest of the UTF-8 encoding of ``text``."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _money_before(value: Any, info: ValidationInfo) -> Any:
    # JSON callers must send money as a string (or integer); Python callers as
    # Decimal. Floats are refused outright so binary rounding can never enter
    # the budget path. bool is an int subclass and is refused too.
    if isinstance(value, float | bool):
        # ValueError (not TypeError) so pydantic reports it as a ValidationError.
        raise ValueError(  # noqa: TRY004
            "monetary values must be Decimal or a decimal string, never float"
        )
    # A before-validator hands the inner strict Decimal schema a plain Python
    # value, which strict mode would refuse even for JSON input. Convert JSON
    # strings/ints explicitly; finiteness and precision are still enforced by
    # the Decimal schema afterwards.
    if info.mode == "json" and isinstance(value, int):
        return Decimal(value)
    if info.mode == "json" and isinstance(value, str):
        # Plain decimal notation only: no exponent, spaces, underscores, NaN/Inf.
        if not _PLAIN_DECIMAL.fullmatch(value):
            raise ValueError("monetary strings must be plain decimals like '0.25'")
        return Decimal(value)
    return value


# Non-negative USD amount that fits NUMERIC(12, 8).
UsdAmount = Annotated[
    Decimal,
    BeforeValidator(_money_before),
    Field(ge=Decimal("0"), max_digits=12, decimal_places=8),
    # Always emit fixed-point strings ("0.00000001", never "1E-8") so our own
    # JSON round-trips through the plain-decimal input rule above.
    PlainSerializer(lambda d: format(d, "f"), return_type=str, when_used="json"),
]


class StrictBaseModel(BaseModel):
    """Base for every runtime model: strict types, no extras, no input echo."""

    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        hide_input_in_errors=True,  # never leak task text / secrets in ValidationError
        frozen=False,
        validate_default=True,
    )


class RequirementItem(StrictBaseModel):
    requirement_id: str = Field(pattern=REQUIREMENT_ID_PATTERN)
    original_text: str = Field(min_length=1, max_length=2000)
    text_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    priority: Literal["critical", "high", "normal"]
    status: RequirementStatus
    resolution_evidence: str = Field(default="", max_length=2000)
    updated_by_layer: Literal["l1", "l2", "l3", "l4", "guard", "none"] = "none"

    @model_validator(mode="after")
    def check_integrity(self) -> Self:
        if sha256_hex(self.original_text) != self.text_sha256:
            raise ValueError("text_sha256 does not match original_text")
        if self.status == "independently_verified" and self.updated_by_layer != "guard":
            raise ValueError("only the deterministic guard may mark independently_verified")
        return self


class RiskItem(StrictBaseModel):
    risk_id: str = Field(pattern=RISK_ID_PATTERN)
    description: str = Field(min_length=1, max_length=2000)
    severity: RiskSeverity
    status: RiskStatus
    mitigation_evidence: str = Field(default="", max_length=2000)
    source_layer: Literal["l1", "l2", "l3", "guard"]


class SourceRef(StrictBaseModel):
    source_id: str = Field(pattern=SOURCE_ID_PATTERN)
    label: str = Field(min_length=1, max_length=200)
    content: str = Field(min_length=1, max_length=20000)
    trust_level: Literal["untrusted_external", "user_supplied"] = "untrusted_external"
    content_sha256: str = Field(pattern=SHA256_HEX_PATTERN)

    @model_validator(mode="after")
    def check_content_hash(self) -> Self:
        if sha256_hex(self.content) != self.content_sha256:
            raise ValueError("content_sha256 does not match content")
        return self


class ContradictionItem(StrictBaseModel):
    """Typed form of the spec's contradictions dict (id, cause, summary, status)."""

    id: str = Field(pattern=CONTRADICTION_ID_PATTERN)
    cause: ContradictionCause
    summary: str = Field(min_length=1, max_length=2000)
    status: Literal["open", "resolved", "unresolved"]


class DiscardedFinding(StrictBaseModel):
    """Typed form of the spec's discarded_findings dict (finding, reason)."""

    finding: str = Field(min_length=1, max_length=2000)
    reason: str = Field(min_length=1, max_length=1000)


class CostSummary(StrictBaseModel):
    currency: Literal["USD"] = "USD"
    reserved_usd: UsdAmount
    actual_reported_usd: UsdAmount
    estimated_usd: UsdAmount
    uncertain_usd: UsdAmount
    cost_by_layer: dict[str, UsdAmount]
    cost_by_attempt: dict[str, UsdAmount]
    reconciliation_status: ReconciliationStatus
    budget_overrun: bool = False

    @model_validator(mode="after")
    def check_mock_zero(self) -> Self:
        if self.reconciliation_status == "mock_zero":
            amounts = [
                self.reserved_usd,
                self.actual_reported_usd,
                self.estimated_usd,
                self.uncertain_usd,
                *self.cost_by_layer.values(),
                *self.cost_by_attempt.values(),
            ]
            if any(a != 0 for a in amounts):
                raise ValueError("mock_zero reconciliation requires all amounts to be zero")
        return self

    @classmethod
    def zero(cls, status: ReconciliationStatus = "none") -> CostSummary:
        z = Decimal("0")
        return cls(
            reserved_usd=z,
            actual_reported_usd=z,
            estimated_usd=z,
            uncertain_usd=z,
            cost_by_layer={},
            cost_by_attempt={},
            reconciliation_status=status,
        )
