"""Inbound request contracts."""

from __future__ import annotations

from decimal import Decimal
from typing import Annotated, Self

from pydantic import Field, model_validator

from meridian.schemas.common import (
    RequestMode,
    SourceRef,
    StrictBaseModel,
    UsdAmount,
)

MAX_TASK_CHARS = 16_000
MAX_TASK_BYTES = 48_000
MAX_SOURCES = 10
MAX_SOURCES_TOTAL_BYTES = 100_000
MAX_METADATA_ENTRIES = 16
MAX_METADATA_KEY_CHARS = 64
MAX_METADATA_VALUE_CHARS = 256
MAX_RUN_BUDGET_CAP_USD = Decimal("10.00")
CALLER_ID_PATTERN = r"^[A-Za-z0-9._-]{1,64}$"

# Client metadata can never carry policy-changing keys (compared case-insensitively).
FORBIDDEN_METADATA_KEYS = frozenset(
    {"allow_categories", "bypass_guard", "skip_layers", "override_route", "user"}
)

RunBudgetCap = Annotated[UsdAmount, Field(gt=Decimal("0"), le=MAX_RUN_BUDGET_CAP_USD)]


class PipelineRequest(StrictBaseModel):
    task: str = Field(min_length=1, max_length=MAX_TASK_CHARS)
    mode: RequestMode = "full"
    raw_sources: list[SourceRef] = Field(default_factory=list, max_length=MAX_SOURCES)
    caller_task_category: str = Field(default="unspecified", min_length=1, max_length=64)
    run_budget_cap_usd: RunBudgetCap
    metadata: dict[str, str] = Field(default_factory=dict, max_length=MAX_METADATA_ENTRIES)

    @model_validator(mode="after")
    def enforce_byte_and_metadata_limits(self) -> Self:
        if len(self.task.encode("utf-8")) > MAX_TASK_BYTES:
            raise ValueError(f"task exceeds {MAX_TASK_BYTES} UTF-8 bytes")
        total_sources_bytes = sum(len(s.content.encode("utf-8")) for s in self.raw_sources)
        if total_sources_bytes > MAX_SOURCES_TOTAL_BYTES:
            raise ValueError(f"raw_sources exceed {MAX_SOURCES_TOTAL_BYTES} UTF-8 bytes combined")
        source_ids = [s.source_id for s in self.raw_sources]
        if len(source_ids) != len(set(source_ids)):
            raise ValueError("duplicate source_id in raw_sources")
        for key, value in self.metadata.items():
            # Error text names the rule only; it never echoes client-supplied keys/values.
            if key.strip().lower() in FORBIDDEN_METADATA_KEYS:
                raise ValueError("forbidden metadata key")
            too_long = len(key) > MAX_METADATA_KEY_CHARS or len(value) > MAX_METADATA_VALUE_CHARS
            if not key or too_long:
                raise ValueError("metadata key/value length exceeded")
        return self


class CallerIdentity(StrictBaseModel):
    """Server-side caller identity resolved from the bearer token (never client-supplied)."""

    caller_id: str = Field(pattern=CALLER_ID_PATTERN)
    daily_cap_usd: Annotated[UsdAmount, Field(gt=Decimal("0"))]
