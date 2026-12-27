"""Reservation state machine and counter math (spec 5.4, 6.2).

    reserved --mark_executing--> executing --reconcile--> reconciled
        |                            |
        | release_unexecuted         | mark_uncertain (timeout / cancel /
        v                            v   missing cost / reaper)
    released_unexecuted          uncertain --resolve_uncertain (operator)--> reconciled

Counter effects (applied to the daily, caller-daily and run rows together):

=========================  ===========  ==========  ============
transition                 reserved     settled     uncertain
=========================  ===========  ==========  ============
reserve                    + estimate
reserved -> released       - estimate
reserved -> executing
executing -> reconciled    - estimate   + actual
executing -> uncertain     - estimate               + estimate
uncertain -> reconciled                 + actual    - estimate
=========================  ===========  ==========  ============

An executing reservation is never released and never refunded to $0: the
estimate stays booked as ``uncertain`` until an operator reconciles it with an
invoice/provider check. Both ledgers (in-memory and Postgres) use these rules.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Final, Literal, Protocol, runtime_checkable

from meridian.errors import BudgetExceededError, InternalError
from meridian.schemas.common import ReservationStatus

_ZERO: Final = Decimal("0")

# Spec 6.2 reaper TTL. Must exceed every tier's attempt timeout (checked by
# load_config) so a live attempt is never reaped while its HTTP call runs.
DEFAULT_RESERVATION_TTL_S: Final = 120
MIN_RESERVATION_TTL_S: Final = 120

LedgerActor = Literal[
    "worker", "gateway", "dispatcher", "reaper", "operator", "provider_reconciliation"
]
BudgetScope = Literal["daily", "caller", "run"]

ALLOWED_TRANSITIONS: Final[dict[ReservationStatus, frozenset[ReservationStatus]]] = {
    "reserved": frozenset({"executing", "released"}),
    "executing": frozenset({"reconciled", "uncertain"}),
    "uncertain": frozenset({"reconciled"}),  # operator-only (resolve_uncertain)
    "reconciled": frozenset(),
    "released": frozenset(),
}
IN_FLIGHT: Final[frozenset[ReservationStatus]] = frozenset({"reserved", "executing"})

_EXCEEDED_MESSAGES: Final[dict[BudgetScope, str]] = {
    "daily": "The global daily budget cap would be exceeded.",
    "caller": "The caller's daily budget cap would be exceeded.",
    "run": "The run budget cap would be exceeded.",
}


class ReservationStateError(InternalError):
    """A reservation transition that the state machine forbids (fixed, safe message)."""

    def __init__(self, current: str | None, target: str) -> None:
        self.current = current
        self.target = target
        super().__init__(f"Reservation cannot move from {current or 'missing'} to {target}.")


class ReservationNotFoundError(InternalError):
    def __init__(self) -> None:
        super().__init__("Unknown reservation_id.")


def budget_exceeded(scope: BudgetScope) -> BudgetExceededError:
    return BudgetExceededError(_EXCEEDED_MESSAGES[scope])


def check_transition(current: ReservationStatus | None, target: ReservationStatus) -> None:
    if current is None or target not in ALLOWED_TRANSITIONS[current]:
        raise ReservationStateError(current, target)


@dataclass(frozen=True, slots=True)
class Delta:
    reserved: Decimal = _ZERO
    settled: Decimal = _ZERO
    uncertain: Decimal = _ZERO


def transition_delta(
    current: ReservationStatus | None,
    target: ReservationStatus,
    *,
    estimate: Decimal,
    actual: Decimal | None = None,
) -> Delta:
    """Counter deltas for one transition (``current=None`` means a new reservation)."""
    if current is None:
        if target != "reserved":
            raise ReservationStateError(current, target)
        return Delta(reserved=estimate)
    check_transition(current, target)
    if target == "reconciled":
        if actual is None or not isinstance(actual, Decimal) or actual < 0:
            raise InternalError("reconciliation needs a non-negative Decimal actual_usd")
        if current == "executing":
            return Delta(reserved=-estimate, settled=actual)
        return Delta(settled=actual, uncertain=-estimate)  # uncertain -> reconciled
    if target == "uncertain":
        return Delta(reserved=-estimate, uncertain=estimate)
    if target == "released":
        return Delta(reserved=-estimate)
    return Delta()  # reserved -> executing


@dataclass(frozen=True, slots=True)
class BudgetCounters:
    """One counter row (daily, caller-daily or run)."""

    cap_usd: Decimal
    reserved_usd: Decimal = _ZERO
    settled_usd: Decimal = _ZERO
    uncertain_usd: Decimal = _ZERO

    @property
    def committed_usd(self) -> Decimal:
        return self.settled_usd + self.reserved_usd + self.uncertain_usd

    @property
    def remaining_usd(self) -> Decimal:
        return self.cap_usd - self.committed_usd

    def admits(self, estimate: Decimal) -> bool:
        """Spec 6.2: settled + reserved + uncertain + estimate <= cap."""
        return self.committed_usd + estimate <= self.cap_usd

    @property
    def over_cap(self) -> bool:
        return self.committed_usd > self.cap_usd

    def apply(self, delta: Delta) -> BudgetCounters:
        updated = BudgetCounters(
            cap_usd=self.cap_usd,
            reserved_usd=self.reserved_usd + delta.reserved,
            settled_usd=self.settled_usd + delta.settled,
            uncertain_usd=self.uncertain_usd + delta.uncertain,
        )
        if min(updated.reserved_usd, updated.settled_usd, updated.uncertain_usd) < 0:
            raise InternalError("budget counter would become negative")
        return updated


@dataclass(frozen=True, slots=True)
class ReservationRecord:
    reservation_id: str
    run_id: str
    attempt_id: str
    caller_id: str
    budget_date: date
    tier: str
    alias: str
    estimate_usd: Decimal
    actual_usd: Decimal | None
    status: ReservationStatus
    reason: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class RunCostSnapshot:
    """A run's ledger totals, read back for ``CostSummary`` (Gate 6).

    ``estimated_usd`` is the sum of the worst-case estimates of every reservation
    that was dispatched (everything except ``released_unexecuted``).
    """

    reserved_usd: Decimal
    settled_usd: Decimal
    uncertain_usd: Decimal
    estimated_usd: Decimal
    budget_overrun: bool


@runtime_checkable
class RunCostReader(Protocol):
    """Ledgers that can report a run's authoritative totals."""

    async def run_cost(self, run_id: str) -> RunCostSnapshot | None: ...


@dataclass(frozen=True, slots=True)
class ReapResult:
    """Outcome of one reaper pass. ``skipped`` rows changed state while we looked."""

    released_unexecuted: int = 0
    uncertain: int = 0
    skipped: int = 0

    @property
    def total(self) -> int:
        return self.released_unexecuted + self.uncertain


def reaper_target(status: ReservationStatus) -> ReservationStatus:
    """Stale reserved -> released; stale executing -> uncertain (never refunded)."""
    if status == "reserved":
        return "released"
    if status == "executing":
        return "uncertain"
    raise ReservationStateError(status, "reaped")
