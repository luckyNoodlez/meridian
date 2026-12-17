"""Zero-IO in-memory repository for strict local mock mode (MOCK_LLM=true).

Mirrors the run / idempotency / telemetry operations of the Postgres store
(``persistence/postgres_store.py``), so the pipeline can run with no Docker,
no Postgres and no network. Budget reservations are NOT here: the in-memory
budget ledger is ``budgets/ledger.py``.

Process-local and single-instance by design. All methods are ``async`` to keep
the same call shape as the real repositories.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal

from meridian.errors import IdempotencyConflictError, InternalError
from meridian.execution.idempotency import DEFAULT_IDEMPOTENCY_LEASE_S, IdempotencyClaim
from meridian.persistence.ports import (
    LEASE_EXPIRED_ERROR_CODE,
    IdempotencyOutcome,
    IdempotencyResult,
    RunRecord,
    RunStatus,
)
from meridian.schemas.common import OutcomeStatus, RequestMode
from meridian.schemas.responses import AttemptRecord, NodeEvent

__all__ = [
    "IdempotencyOutcome",
    "IdempotencyResult",
    "MockStore",
    "RunRecord",
    "RunStatus",
]

Clock = Callable[[], datetime]


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _check_cap(cap_usd: Decimal) -> None:
    if not isinstance(cap_usd, Decimal) or cap_usd <= 0:
        raise InternalError("run cap must be a positive Decimal")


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
        _check_cap(cap_usd)
        async with self._lock:
            return self._insert_run(
                run_id=run_id,
                caller_id=caller_id,
                mode=mode,
                cap_usd=cap_usd,
                task_sha256=task_sha256,
                pricing_version=pricing_version,
                retention_days=retention_days,
            )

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
        lease_s: float = DEFAULT_IDEMPOTENCY_LEASE_S,
    ) -> IdempotencyResult:
        """Create the run and claim its idempotency key in one atomic step.

        Same outcomes as ``PostgresRunStore.start_run``: NEW (run created),
        IN_PROGRESS, REPLAY (stored response, no new run), or
        ``IdempotencyConflictError`` for a different request under the same key.
        An in-progress key whose lease expired is taken over by the new run and
        the abandoned run is marked failed.
        """
        _check_cap(cap_usd)

        def insert_run() -> RunRecord:
            return self._insert_run(
                run_id=run_id,
                caller_id=caller_id,
                mode=mode,
                cap_usd=cap_usd,
                task_sha256=task_sha256,
                pricing_version=pricing_version,
                retention_days=retention_days,
            )

        async with self._lock:
            if claim is None:
                insert_run()
                return IdempotencyResult(IdempotencyOutcome.NEW, run_id)
            key = (caller_id, claim.idempotency_key)
            row = self._idempotency.get(key)
            now = self.clock()
            if row is not None:
                if row.request_hash != claim.request_hash:
                    raise IdempotencyConflictError()
                if row.state == "completed":
                    stored = self._runs.get(row.run_id)
                    if stored is None or stored.response_json is None:
                        raise InternalError("completed idempotency key has no stored response")
                    return IdempotencyResult(
                        IdempotencyOutcome.REPLAY, row.run_id, stored.response_json
                    )
                if row.lease_expires_at > now:
                    return IdempotencyResult(IdempotencyOutcome.IN_PROGRESS, row.run_id)
                abandoned = self._runs.get(row.run_id)
                if abandoned is not None and abandoned.status == "running":
                    self._runs[row.run_id] = replace(
                        abandoned,
                        status="failed",
                        error_code=LEASE_EXPIRED_ERROR_CODE,
                        completed_at=now,
                    )
            insert_run()
            self._idempotency[key] = _IdempotencyRow(
                request_hash=claim.request_hash,
                run_id=run_id,
                state="in_progress",
                lease_expires_at=now + timedelta(seconds=lease_s),
                created_at=now,
            )
            return IdempotencyResult(IdempotencyOutcome.NEW, run_id)

    def _insert_run(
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
            # Same transaction semantics as Postgres: the key completes with the run.
            for row in self._idempotency.values():
                if row.run_id == run_id:
                    row.state = "completed"
            return updated

    # ----------------------------------------------------------- idempotency
    async def begin_idempotent(
        self,
        *,
        caller_id: str,
        idempotency_key: str,
        request_hash: str,
        run_id: str,
        lease_s: float = DEFAULT_IDEMPOTENCY_LEASE_S,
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
