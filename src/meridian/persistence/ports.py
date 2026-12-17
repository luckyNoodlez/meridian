"""Persistence contracts shared by the mock store and the Postgres store.

``RunStore`` is what ``PipelineRunner`` needs; ``MockStore`` (zero IO) and
``PostgresRunStore`` (authoritative) both satisfy it. Records and outcomes
are plain frozen dataclasses so both stores return identical shapes.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Literal, Protocol

from meridian.execution.idempotency import IdempotencyClaim
from meridian.schemas.common import OutcomeStatus, RequestMode
from meridian.schemas.responses import AttemptRecord, NodeEvent

RunStatus = Literal["running"] | OutcomeStatus
LEASE_EXPIRED_ERROR_CODE = "idempotency_lease_expired"


@dataclass(frozen=True, slots=True)
class RunRecord:
    run_id: str
    caller_id: str
    budget_date: date
    mode: RequestMode
    status: RunStatus
    cap_usd: Decimal
    task_sha256: str
    pricing_version: str
    expires_at: datetime
    created_at: datetime
    reserved_usd: Decimal = Decimal("0")
    settled_usd: Decimal = Decimal("0")
    uncertain_usd: Decimal = Decimal("0")
    budget_overrun: bool = False
    response_json: str | None = None
    error_code: str | None = None
    completed_at: datetime | None = None


class IdempotencyOutcome(StrEnum):
    NEW = "new"
    IN_PROGRESS = "in_progress"
    REPLAY = "replay"


@dataclass(frozen=True, slots=True)
class IdempotencyResult:
    outcome: IdempotencyOutcome
    run_id: str
    response_json: str | None = None


class RunStore(Protocol):
    async def create_run(
        self,
        *,
        run_id: str,
        caller_id: str,
        mode: RequestMode,
        cap_usd: Decimal,
        task_sha256: str,
        pricing_version: str,
        retention_days: int,
    ) -> RunRecord: ...

    async def start_run(
        self,
        *,
        run_id: str,
        caller_id: str,
        mode: RequestMode,
        cap_usd: Decimal,
        task_sha256: str,
        pricing_version: str,
        retention_days: int,
        claim: IdempotencyClaim | None = None,
        lease_s: float = ...,
    ) -> IdempotencyResult: ...

    async def get_run(self, run_id: str) -> RunRecord | None: ...

    async def complete_run(
        self,
        run_id: str,
        *,
        status: OutcomeStatus,
        response_json: str,
        error_code: str | None = None,
    ) -> RunRecord: ...

    async def record_attempt(self, attempt: AttemptRecord) -> None: ...

    async def record_node_event(self, event: NodeEvent) -> None: ...

    async def list_attempts(self, run_id: str) -> list[AttemptRecord]: ...

    async def list_node_events(self, run_id: str) -> list[NodeEvent]: ...
