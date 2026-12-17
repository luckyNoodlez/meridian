"""Zero-IO in-memory repository for strict local mock mode (MOCK_LLM=true).

Mirrors the run / idempotency / telemetry operations that the Postgres
repositories will provide at Gate 4, so the pipeline can run with no Docker,
no Postgres and no network. Budget reservations are NOT here: the mock budget
ledger belongs to ``budgets/ledger.py`` (Gate 4).

Process-local and single-instance by design. All methods are ``async`` to keep
the same call shape as the real repositories.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Literal

from meridian.errors import IdempotencyConflictError, InternalError
from meridian.schemas.common import OutcomeStatus, RequestMode
from meridian.schemas.responses import AttemptRecord, NodeEvent

RunStatus = Literal["running"] | OutcomeStatus
Clock = Callable[[], datetime]


def _utc_now() -> datetime:
    return datetime.now(UTC)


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


@dataclass(slots=True)
class _IdempotencyRow:
    request_hash: str
    run_id: str
    state: Literal["in_progress", "completed"]
    lease_expires_at: datetime
    created_at: datetime


@dataclass(slots=True)
class MockStore:
    """In-memory store. Never opens a file, socket or database connection."""

    clock: Clock = _utc_now
    _runs: dict[str, RunRecord] = field(default_factory=dict)
    _idempotency: dict[tuple[str, str], _IdempotencyRow] = field(default_factory=dict)
    _attempts: dict[str, AttemptRecord] = field(default_factory=dict)
    _node_events: dict[str, NodeEvent] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    # ------------------------------------------------------------------ runs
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
    ) -> RunRecord:
        if not isinstance(cap_usd, Decimal) or cap_usd <= 0:
            raise InternalError("run cap must be a positive Decimal")
        async with self._lock:
            if run_id in self._runs:
                raise InternalError("duplicate run_id")
            now = self.clock()
            record = RunRecord(
                run_id=run_id,
                caller_id=caller_id,
                budget_date=now.date(),
                mode=mode,
                status="running",
                cap_usd=cap_usd,
                task_sha256=task_sha256,
                pricing_version=pricing_version,
                expires_at=now + timedelta(days=retention_days),
                created_at=now,
            )
            self._runs[run_id] = record
            return record

    async def get_run(self, run_id: str) -> RunRecord | None:
        async with self._lock:
            return self._runs.get(run_id)

    async def complete_run(
        self,
        run_id: str,
        *,
        status: OutcomeStatus,
        response_json: str,
        error_code: str | None = None,
    ) -> RunRecord:
        async with self._lock:
            current = self._runs.get(run_id)
            if current is None:
                raise InternalError("unknown run_id")
            if current.status != "running":
                raise InternalError("run already completed")
            updated = replace(
                current,
                status=status,
                response_json=response_json,
                error_code=error_code,
                completed_at=self.clock(),
            )
            self._runs[run_id] = updated
            return updated

    # ----------------------------------------------------------- idempotency
    async def begin_idempotent(
        self,
        *,
        caller_id: str,
        idempotency_key: str,
        request_hash: str,
        run_id: str,
        lease_s: float = 360.0,
    ) -> IdempotencyResult:
        """Atomic equivalent of INSERT ... ON CONFLICT DO NOTHING + conflict checks."""
        async with self._lock:
            key = (caller_id, idempotency_key)
            row = self._idempotency.get(key)
            now = self.clock()
            if row is None:
                self._idempotency[key] = _IdempotencyRow(
                    request_hash=request_hash,
                    run_id=run_id,
                    state="in_progress",
                    lease_expires_at=now + timedelta(seconds=lease_s),
                    created_at=now,
                )
                return IdempotencyResult(IdempotencyOutcome.NEW, run_id)
            if row.request_hash != request_hash:
                raise IdempotencyConflictError()
            if row.state == "in_progress":
                return IdempotencyResult(IdempotencyOutcome.IN_PROGRESS, row.run_id)
            stored = self._runs.get(row.run_id)
            if stored is None or stored.response_json is None:
                raise InternalError("completed idempotency key has no stored response")
            return IdempotencyResult(IdempotencyOutcome.REPLAY, row.run_id, stored.response_json)

    async def complete_idempotent(self, *, caller_id: str, idempotency_key: str) -> None:
        async with self._lock:
            row = self._idempotency.get((caller_id, idempotency_key))
            if row is None:
                raise InternalError("unknown idempotency key")
            row.state = "completed"

    # ------------------------------------------------------------- telemetry
    async def record_attempt(self, attempt: AttemptRecord) -> None:
        async with self._lock:
            if attempt.attempt_id in self._attempts:
                raise InternalError("duplicate attempt_id")
            if attempt.run_id not in self._runs:
                raise InternalError("attempt references unknown run_id")
            self._attempts[attempt.attempt_id] = attempt

    async def record_node_event(self, event: NodeEvent) -> None:
        async with self._lock:
            if event.event_id in self._node_events:
                raise InternalError("duplicate event_id")
            if event.run_id not in self._runs:
                raise InternalError("node event references unknown run_id")
            self._node_events[event.event_id] = event

    async def list_attempts(self, run_id: str) -> list[AttemptRecord]:
        async with self._lock:
            return [a for a in self._attempts.values() if a.run_id == run_id]

    async def list_node_events(self, run_id: str) -> list[NodeEvent]:
        async with self._lock:
            return [e for e in self._node_events.values() if e.run_id == run_id]

    # ------------------------------------------------------------- retention
    async def prune_expired(self) -> int:
        """Delete expired runs and everything that references them."""
        async with self._lock:
            now = self.clock()
            expired = {rid for rid, run in self._runs.items() if run.expires_at <= now}
            for rid in expired:
                del self._runs[rid]
            self._attempts = {k: v for k, v in self._attempts.items() if v.run_id not in expired}
            self._node_events = {
                k: v for k, v in self._node_events.items() if v.run_id not in expired
            }
            self._idempotency = {
                k: v for k, v in self._idempotency.items() if v.run_id not in expired
            }
            return len(expired)
