"""Budget ledger contract plus the in-memory (zero-IO) ledger.

``BudgetLedger`` extends Gate 3's ``ReservationPort`` (the per-attempt contract
``AttemptRunner`` calls) with the reaper, operator resolution and read helpers.
Two implementations share the rules in ``budgets/reservations.py``:

* ``InMemoryLedger`` (here): process-local, single-instance, used by unit
  contract tests and available for mock wiring. Same caps, same transitions.
* ``PostgresLedger`` (``persistence/postgres_store.py``): the authoritative
  ledger (row locks in canonical order, short transactions, no lock across I/O).

Caps (spec 6.2): every reservation must fit the global daily cap, the caller's
daily cap and the run cap: ``settled + reserved + uncertain + estimate <= cap``.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Final, Protocol

from meridian.budgets.estimates import estimate_attempt_usd, pricing_for
from meridian.budgets.reservations import (
    DEFAULT_RESERVATION_TTL_S,
    IN_FLIGHT,
    MIN_RESERVATION_TTL_S,
    BudgetCounters,
    LedgerActor,
    ReapResult,
    ReservationNotFoundError,
    ReservationRecord,
    ReservationStateError,
    RunCostSnapshot,
    budget_exceeded,
    reaper_target,
    transition_delta,
)
from meridian.config import PricingConfig
from meridian.errors import InternalError
from meridian.execution.attempts import ReservationPort
from meridian.schemas.common import ReservationStatus, TierName

_ZERO: Final = Decimal("0")

logger = logging.getLogger("meridian.budget")

CallerCapLookup = Callable[[str], Decimal | None]


class BudgetLedger(ReservationPort, Protocol):
    """Full ledger contract (Gate 4)."""

    async def resolve_uncertain(
        self, reservation_id: str, *, actual_usd: Decimal, reason: str
    ) -> None: ...

    async def reap_stale(
        self, *, ttl_s: float = DEFAULT_RESERVATION_TTL_S, limit: int = 500
    ) -> ReapResult: ...

    async def get_reservation(self, reservation_id: str) -> ReservationRecord | None: ...


def caller_caps_from(mapping: Mapping[str, Decimal]) -> CallerCapLookup:
    caps = dict(mapping)
    return caps.get


def log_overrun(*, run_id: str, reservation_id: str, scopes: list[str]) -> None:
    """Alert log for a reconciled cost that pushed a counter past its cap (ids only)."""
    logger.warning(
        "budget_overrun",
        extra={"run_id": run_id, "reservation_id": reservation_id, "scopes": scopes},
    )


@dataclass(slots=True)
class _RunBudget:
    caller_id: str
    budget_date: date
    counters: BudgetCounters
    open: bool = True
    budget_overrun: bool = False


class InMemoryLedger:
    """Zero-IO ledger with the exact semantics of the Postgres ledger."""

    def __init__(
        self,
        *,
        pricing: PricingConfig,
        global_daily_cap_usd: Decimal,
        caller_daily_cap: CallerCapLookup,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        new_id: Callable[[], str] = lambda: uuid.uuid4().hex,
    ) -> None:
        if not isinstance(global_daily_cap_usd, Decimal) or global_daily_cap_usd <= 0:
            raise InternalError("global daily cap must be a positive Decimal")
        self._pricing = pricing
        self._global_cap = global_daily_cap_usd
        self._caller_cap = caller_daily_cap
        self._clock = clock
        self._new_id = new_id
        self._lock = asyncio.Lock()
        self._runs: dict[str, _RunBudget] = {}
        self._daily: dict[date, BudgetCounters] = {}
        self._caller: dict[tuple[str, date], BudgetCounters] = {}
        self._reservations: dict[str, ReservationRecord] = {}
        self.events: list[tuple[str, ReservationStatus | None, ReservationStatus, LedgerActor]] = []

    # ------------------------------------------------------------------ runs
    async def open_run(
        self, *, run_id: str, caller_id: str, cap_usd: Decimal, budget_date: date | None = None
    ) -> None:
        """Register a run (the Postgres ledger reads the ``runs`` row instead)."""
        if not isinstance(cap_usd, Decimal) or cap_usd <= 0:
            raise InternalError("run cap must be a positive Decimal")
        async with self._lock:
            if run_id in self._runs:
                raise InternalError("duplicate run_id")
            self._runs[run_id] = _RunBudget(
                caller_id=caller_id,
                budget_date=budget_date or self._clock().date(),
                counters=BudgetCounters(cap_usd=cap_usd),
            )

    async def close_run(self, run_id: str) -> None:
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None:
                raise InternalError("unknown run_id")
            run.open = False

    # ----------------------------------------------------------- read views
    async def get_reservation(self, reservation_id: str) -> ReservationRecord | None:
        async with self._lock:
            return self._reservations.get(reservation_id)

    async def daily_counters(self, budget_date: date) -> BudgetCounters | None:
        async with self._lock:
            return self._daily.get(budget_date)

    async def caller_counters(self, caller_id: str, budget_date: date) -> BudgetCounters | None:
        async with self._lock:
            return self._caller.get((caller_id, budget_date))

    async def run_counters(self, run_id: str) -> tuple[BudgetCounters, bool] | None:
        async with self._lock:
            run = self._runs.get(run_id)
            return None if run is None else (run.counters, run.budget_overrun)

    async def run_cost(self, run_id: str) -> RunCostSnapshot | None:
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None:
                return None
            estimated = sum(
                (
                    r.estimate_usd
                    for r in self._reservations.values()
                    if r.run_id == run_id and r.status != "released_unexecuted"
                ),
                _ZERO,
            )
            return RunCostSnapshot(
                reserved_usd=run.counters.reserved_usd,
                settled_usd=run.counters.settled_usd,
                uncertain_usd=run.counters.uncertain_usd,
                estimated_usd=estimated,
                budget_overrun=run.budget_overrun,
            )

    # -------------------------------------------------------------- reserve
    async def reserve(
        self,
        *,
        run_id: str,
        attempt_id: str,
        tier: TierName,
        alias: str,
        est_input_tokens: int,
        max_output_tokens: int,
    ) -> str:
        estimate = estimate_attempt_usd(
            pricing_for(self._pricing, alias),
            est_input_tokens=est_input_tokens,
            max_output_tokens=max_output_tokens,
        )
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None or not run.open:
                raise InternalError("reservation requested for an unknown or finished run")
            if any(r.attempt_id == attempt_id for r in self._reservations.values()):
                raise InternalError("attempt_id already has a reservation")
            caller_cap = self._caller_cap(run.caller_id)
            if caller_cap is None:
                raise InternalError("no daily cap is configured for this caller")
            day = run.budget_date
            daily = replace(
                self._daily.get(day, BudgetCounters(cap_usd=self._global_cap)),
                cap_usd=self._global_cap,
            )
            caller = replace(
                self._caller.get((run.caller_id, day), BudgetCounters(cap_usd=caller_cap)),
                cap_usd=caller_cap,
            )
            # Same check order as the Postgres lock order: daily -> caller -> run.
            if not daily.admits(estimate):
                raise budget_exceeded("daily")
            if not caller.admits(estimate):
                raise budget_exceeded("caller")
            if not run.counters.admits(estimate):
                raise budget_exceeded("run")
            delta = transition_delta(None, "reserved", estimate=estimate)
            reservation_id = self._new_id()
            now = self._clock()
            self._daily[day] = daily.apply(delta)
            self._caller[(run.caller_id, day)] = caller.apply(delta)
            run.counters = run.counters.apply(delta)
            self._reservations[reservation_id] = ReservationRecord(
                reservation_id=reservation_id,
                run_id=run_id,
                attempt_id=attempt_id,
                caller_id=run.caller_id,
                budget_date=day,
                tier=tier,
                alias=alias,
                estimate_usd=estimate,
                actual_usd=None,
                status="reserved",
                reason=None,
                created_at=now,
                updated_at=now,
            )
            self.events.append((reservation_id, None, "reserved", "worker"))
            return reservation_id

    # ---------------------------------------------------------- transitions
    async def mark_executing(self, reservation_id: str) -> None:
        await self._transition(reservation_id, "executing", actor="worker")

    async def reconcile(self, reservation_id: str, *, actual_usd: Decimal) -> None:
        await self._transition(reservation_id, "reconciled", actual=actual_usd, actor="worker")

    async def mark_uncertain(self, reservation_id: str, *, reason: str) -> None:
        await self._transition(reservation_id, "uncertain", reason=reason, actor="worker")

    async def release_unexecuted(self, reservation_id: str, *, reason: str) -> None:
        await self._transition(reservation_id, "released_unexecuted", reason=reason, actor="worker")

    async def resolve_uncertain(
        self, reservation_id: str, *, actual_usd: Decimal, reason: str
    ) -> None:
        async with self._lock:
            record = self._reservations.get(reservation_id)
            if record is None:
                raise ReservationNotFoundError()
            if record.status != "uncertain":
                raise ReservationStateError(record.status, "reconciled")
            self._apply(record, "reconciled", actual=actual_usd, reason=reason, actor="operator")

    async def reap_stale(
        self, *, ttl_s: float = DEFAULT_RESERVATION_TTL_S, limit: int = 500
    ) -> ReapResult:
        if ttl_s < MIN_RESERVATION_TTL_S:
            raise InternalError(f"reservation TTL must be >= {MIN_RESERVATION_TTL_S} seconds")
        async with self._lock:
            cutoff = self._clock() - timedelta(seconds=ttl_s)
            stale = sorted(
                (
                    r
                    for r in self._reservations.values()
                    if r.status in IN_FLIGHT and r.updated_at < cutoff
                ),
                key=lambda r: r.updated_at,
            )[:limit]
            released = uncertain = 0
            for record in stale:
                target = reaper_target(record.status)
                self._apply(record, target, reason="reaper_ttl_expired", actor="reaper")
                if target == "uncertain":
                    uncertain += 1
                else:
                    released += 1
            return ReapResult(released_unexecuted=released, uncertain=uncertain)

    async def _transition(
        self,
        reservation_id: str,
        target: ReservationStatus,
        *,
        actor: LedgerActor,
        actual: Decimal | None = None,
        reason: str | None = None,
    ) -> None:
        async with self._lock:
            record = self._reservations.get(reservation_id)
            if record is None:
                raise ReservationNotFoundError()
            if record.status == target:
                # Repeating a settlement is a no-op (never a second charge) ...
                if target == "reconciled" and record.actual_usd != actual:
                    raise ReservationStateError(record.status, target)  # ... unless it disagrees
                return
            self._apply(record, target, actual=actual, reason=reason, actor=actor)

    def _apply(
        self,
        record: ReservationRecord,
        target: ReservationStatus,
        *,
        actor: LedgerActor,
        actual: Decimal | None = None,
        reason: str | None = None,
    ) -> None:
        """Move one reservation and its three counter rows (caller holds the lock)."""
        delta = transition_delta(record.status, target, estimate=record.estimate_usd, actual=actual)
        run = self._runs[record.run_id]
        day_key = record.budget_date
        caller_key = (record.caller_id, record.budget_date)
        daily = self._daily[day_key].apply(delta)
        caller = self._caller[caller_key].apply(delta)
        run_counters = run.counters.apply(delta)
        self._daily[day_key] = daily
        self._caller[caller_key] = caller
        run.counters = run_counters
        if target == "reconciled":
            scopes = [
                name
                for name, counters in (("daily", daily), ("caller", caller), ("run", run_counters))
                if counters.over_cap
            ]
            if scopes:
                run.budget_overrun = True
                log_overrun(
                    run_id=record.run_id, reservation_id=record.reservation_id, scopes=scopes
                )
        self._reservations[record.reservation_id] = replace(
            record,
            status=target,
            actual_usd=actual if target == "reconciled" else record.actual_usd,
            reason=reason if reason is not None else record.reason,
            updated_at=self._clock(),
        )
        self.events.append((record.reservation_id, record.status, target, actor))
