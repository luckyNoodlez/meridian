"""Ledger / run-store contract scenarios shared by the in-memory (unit) and the
Postgres (integration) implementations, so both prove the same behaviour.

Prices here are SYNTHETIC test values ($3 / $15 per 1M tokens), not real
provider prices; they exist only so estimates are non-zero and easy to check.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any, Protocol

import pytest

from meridian.budgets.estimates import UnpricedAliasError
from meridian.budgets.ledger import InMemoryLedger, caller_caps_from
from meridian.budgets.reservations import (
    BudgetCounters,
    ReapResult,
    ReservationNotFoundError,
    ReservationRecord,
    ReservationStateError,
)
from meridian.config import PricingConfig
from meridian.errors import BudgetExceededError, IdempotencyConflictError, InternalError
from meridian.execution.idempotency import IdempotencyClaim
from meridian.persistence.mock_store import MockStore
from meridian.persistence.ports import IdempotencyOutcome, RunStore
from meridian.schemas.common import TierName

CALLER = "caller-a"
OTHER_CALLER = "caller-b"
GLOBAL_CAP = Decimal("3.00")
CALLER_CAP = Decimal("2.00")
RUN_CAP = Decimal("1.00")
EST_IN = 1000
EST_OUT = 1000
EST = Decimal("0.018")  # (1000 * 3 + 1000 * 15) / 1e6
SYNTHETIC_SOURCE = "https://example.invalid/synthetic-test-pricing"


def synthetic_pricing(
    *, free: tuple[str, ...] = (), unpriced: tuple[str, ...] = ()
) -> PricingConfig:
    aliases: dict[str, Any] = {}
    for tier in ("l1", "l2", "l3", "l4"):
        for kind in ("primary", "backup"):
            alias = f"{tier}-{kind}"
            if alias in unpriced:
                aliases[alias] = {
                    "input_usd_per_1m": None,
                    "output_usd_per_1m": None,
                    "is_free": False,
                    "source_url": None,
                    "effective_date": None,
                }
            elif alias in free:
                aliases[alias] = {
                    "input_usd_per_1m": None,
                    "output_usd_per_1m": None,
                    "is_free": True,
                    "source_url": None,
                    "effective_date": None,
                }
            else:
                aliases[alias] = {
                    "input_usd_per_1m": "3.00",
                    "output_usd_per_1m": "15.00",
                    "is_free": False,
                    "source_url": SYNTHETIC_SOURCE,
                    "effective_date": "2026-12-01",
                }
    data = {"pricing_version": "synthetic-test", "currency": "USD", "aliases": aliases}
    return PricingConfig.model_validate_json(json.dumps(data))


CALLER_CAPS = {CALLER: CALLER_CAP, OTHER_CALLER: CALLER_CAP}


# --------------------------------------------------------------------------- ledger
class ContractLedger(Protocol):
    async def reserve(
        self,
        *,
        run_id: str,
        attempt_id: str,
        tier: TierName,
        alias: str,
        est_input_tokens: int,
        max_output_tokens: int,
    ) -> str: ...
    async def mark_executing(self, reservation_id: str) -> None: ...
    async def reconcile(self, reservation_id: str, *, actual_usd: Decimal) -> None: ...
    async def mark_uncertain(self, reservation_id: str, *, reason: str) -> None: ...
    async def release_unexecuted(self, reservation_id: str, *, reason: str) -> None: ...
    async def resolve_uncertain(
        self, reservation_id: str, *, actual_usd: Decimal, reason: str
    ) -> None: ...
    async def reap_stale(self, *, ttl_s: float = ..., limit: int = ...) -> ReapResult: ...
    async def get_reservation(self, reservation_id: str) -> ReservationRecord | None: ...
    async def daily_counters(self, budget_date: date) -> BudgetCounters | None: ...
    async def caller_counters(self, caller_id: str, budget_date: date) -> BudgetCounters | None: ...
    async def run_counters(self, run_id: str) -> tuple[BudgetCounters, bool] | None: ...


class LedgerHarness(Protocol):
    @property
    def ledger(self) -> ContractLedger: ...
    async def open_run(
        self, run_id: str, *, caller_id: str = CALLER, cap: Decimal = RUN_CAP
    ) -> date: ...
    async def finish_run(self, run_id: str) -> None: ...
    async def age(self, reservation_id: str, seconds: float) -> None: ...


class InMemoryHarness:
    def __init__(self, *, global_cap: Decimal = GLOBAL_CAP) -> None:
        self._ledger = InMemoryLedger(
            pricing=synthetic_pricing(free=("l1-backup",), unpriced=("l2-backup",)),
            global_daily_cap_usd=global_cap,
            caller_daily_cap=caller_caps_from(CALLER_CAPS),
        )

    @property
    def ledger(self) -> InMemoryLedger:
        return self._ledger

    async def open_run(
        self, run_id: str, *, caller_id: str = CALLER, cap: Decimal = RUN_CAP
    ) -> date:
        day = datetime.now(UTC).date()
        await self._ledger.open_run(
            run_id=run_id, caller_id=caller_id, cap_usd=cap, budget_date=day
        )
        return day

    async def finish_run(self, run_id: str) -> None:
        await self._ledger.close_run(run_id)

    async def age(self, reservation_id: str, seconds: float) -> None:
        record = self._ledger._reservations[reservation_id]  # test-only backdating
        self._ledger._reservations[reservation_id] = replace(
            record, updated_at=record.updated_at - timedelta(seconds=seconds)
        )


async def reserve(
    h: LedgerHarness, run_id: str, attempt_id: str, *, alias: str = "l1-primary"
) -> str:
    tier: TierName = "l1" if alias.startswith("l1") else "l2"
    return await h.ledger.reserve(
        run_id=run_id,
        attempt_id=attempt_id,
        tier=tier,
        alias=alias,
        est_input_tokens=EST_IN,
        max_output_tokens=EST_OUT,
    )


async def counters(
    h: LedgerHarness, run_id: str, day: date, caller_id: str = CALLER
) -> tuple[BudgetCounters, BudgetCounters, BudgetCounters]:
    daily = await h.ledger.daily_counters(day)
    caller = await h.ledger.caller_counters(caller_id, day)
    run = await h.ledger.run_counters(run_id)
    assert daily is not None
    assert caller is not None
    assert run is not None
    return daily, caller, run[0]


def amounts(c: BudgetCounters) -> tuple[Decimal, Decimal, Decimal]:
    return c.reserved_usd, c.settled_usd, c.uncertain_usd


def all_equal(rows: tuple[BudgetCounters, ...], expected: tuple[Decimal, Decimal, Decimal]) -> None:
    for row in rows:
        assert amounts(row) == expected


Z = Decimal("0")


async def sc_reserve_books_estimate_on_all_three_rows(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    rid = await reserve(h, "run-1", "att-1")
    record = await h.ledger.get_reservation(rid)
    assert record is not None
    assert record.status == "reserved"
    assert record.estimate_usd == EST
    assert record.actual_usd is None
    assert (record.caller_id, record.budget_date) == (CALLER, day)
    all_equal(await counters(h, "run-1", day), (EST, Z, Z))


async def sc_reconcile_moves_estimate_to_actual(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    rid = await reserve(h, "run-1", "att-1")
    await h.ledger.mark_executing(rid)
    actual = Decimal("0.01234567")
    await h.ledger.reconcile(rid, actual_usd=actual)
    record = await h.ledger.get_reservation(rid)
    assert record is not None
    assert (record.status, record.actual_usd) == ("reconciled", actual)
    all_equal(await counters(h, "run-1", day), (Z, actual, Z))


async def sc_release_before_dispatch_restores_reserved(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    rid = await reserve(h, "run-1", "att-1")
    await h.ledger.release_unexecuted(rid, reason="cancelled")
    record = await h.ledger.get_reservation(rid)
    assert record is not None
    assert (record.status, record.reason) == ("released_unexecuted", "cancelled")
    all_equal(await counters(h, "run-1", day), (Z, Z, Z))


async def sc_executing_failure_becomes_uncertain_never_refunded(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    rid = await reserve(h, "run-1", "att-1")
    await h.ledger.mark_executing(rid)
    await h.ledger.mark_uncertain(rid, reason="timeout")
    record = await h.ledger.get_reservation(rid)
    assert record is not None
    assert (record.status, record.reason, record.actual_usd) == ("uncertain", "timeout", None)
    all_equal(await counters(h, "run-1", day), (Z, Z, EST))
    # An executing / uncertain reservation can never be released (refunded).
    with pytest.raises(ReservationStateError):
        await h.ledger.release_unexecuted(rid, reason="late")
    all_equal(await counters(h, "run-1", day), (Z, Z, EST))


async def sc_forbidden_transitions_change_nothing(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    rid = await reserve(h, "run-1", "att-1")
    with pytest.raises(ReservationStateError):
        await h.ledger.mark_uncertain(rid, reason="x")  # reserved -> uncertain
    with pytest.raises(ReservationStateError):
        await h.ledger.reconcile(rid, actual_usd=Z)  # reserved -> reconciled
    await h.ledger.mark_executing(rid)
    with pytest.raises(ReservationStateError):
        await h.ledger.release_unexecuted(rid, reason="x")  # executing -> released
    with pytest.raises(ReservationStateError):
        await h.ledger.resolve_uncertain(rid, actual_usd=Z, reason="x")  # not uncertain
    with pytest.raises(ReservationNotFoundError):
        await h.ledger.mark_executing("no-such-reservation")
    all_equal(await counters(h, "run-1", day), (EST, Z, Z))


async def sc_repeated_settlement_is_a_noop(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    a = await reserve(h, "run-1", "att-1")
    await h.ledger.mark_executing(a)
    await h.ledger.mark_executing(a)  # no-op
    await h.ledger.mark_uncertain(a, reason="timeout")
    await h.ledger.mark_uncertain(a, reason="timeout")  # no-op: never double-booked
    b = await reserve(h, "run-1", "att-2")
    await h.ledger.mark_executing(b)
    await h.ledger.reconcile(b, actual_usd=Decimal("0.001"))
    await h.ledger.reconcile(b, actual_usd=Decimal("0.001"))  # no-op
    with pytest.raises(ReservationStateError):
        await h.ledger.reconcile(b, actual_usd=Decimal("0.002"))  # disagreeing repeat
    all_equal(await counters(h, "run-1", day), (Z, Decimal("0.001"), EST))


async def sc_run_cap_blocks_with_zero_side_effects(h: LedgerHarness) -> None:
    cap = Decimal("0.03")
    day = await h.open_run("run-1", cap=cap)
    await reserve(h, "run-1", "att-1")
    remaining = cap - EST
    assert remaining < EST  # the next estimate does not fit (asserted, not hard-coded)
    with pytest.raises(BudgetExceededError) as info:
        await reserve(h, "run-1", "att-2")
    assert info.value.http_status == 402
    assert "run budget" in info.value.safe_message
    all_equal(await counters(h, "run-1", day), (EST, Z, Z))


async def sc_exact_fit_is_admitted(h: LedgerHarness) -> None:
    day = await h.open_run("run-1", cap=EST * 2)
    await reserve(h, "run-1", "att-1")
    await reserve(h, "run-1", "att-2")  # settled + reserved + uncertain + est == cap
    with pytest.raises(BudgetExceededError):
        await reserve(h, "run-1", "att-3")
    all_equal(await counters(h, "run-1", day), (EST * 2, Z, Z))


async def _fill(h: LedgerHarness, run_id: str, count: int) -> tuple[int, list[str]]:
    """Try ``count`` 0.18 USD reservations (10x tokens); return successes and refusals."""
    ok = 0
    refused: list[str] = []
    for n in range(count):
        try:
            await h.ledger.reserve(
                run_id=run_id,
                attempt_id=f"{run_id}-{n}",
                tier="l1",
                alias="l1-primary",
                est_input_tokens=EST_IN * 10,
                max_output_tokens=EST_OUT * 10,
            )
            ok += 1
        except BudgetExceededError as exc:
            refused.append(exc.safe_message)
    return ok, refused


async def sc_caller_and_global_caps_apply_across_runs(h: LedgerHarness) -> None:
    big = EST * 10  # 0.18
    day = await h.open_run("run-1")
    await h.open_run("run-2")
    await h.open_run("run-3")
    # Caller cap 2.00 spread over three 1.00 runs: 5 + 5 + 1 fit (11 x 0.18 = 1.98).
    assert await _fill(h, "run-1", 5) == (5, [])
    assert await _fill(h, "run-2", 5) == (5, [])
    ok, refused = await _fill(h, "run-3", 3)
    assert ok == 1
    assert refused
    assert all("caller" in m for m in refused)
    caller = await h.ledger.caller_counters(CALLER, day)
    assert caller is not None
    assert caller.reserved_usd == big * 11 == Decimal("1.98")
    # Global cap 3.00: the other caller gets 1.02 at most -> 5 more (2.88), then "global".
    await h.open_run("run-b", caller_id=OTHER_CALLER)
    ok, refused = await _fill(h, "run-b", 6)
    assert ok == 5
    assert len(refused) == 1
    assert "global" in refused[0]
    daily = await h.ledger.daily_counters(day)
    assert daily is not None
    assert daily.reserved_usd == big * 16 == Decimal("2.88")


async def sc_overrun_is_recorded_honestly(h: LedgerHarness) -> None:
    day = await h.open_run("run-1", cap=Decimal("0.02"))
    rid = await reserve(h, "run-1", "att-1")
    await h.ledger.mark_executing(rid)
    actual = Decimal("0.05")  # provider billed more than the worst-case estimate
    await h.ledger.reconcile(rid, actual_usd=actual)
    run = await h.ledger.run_counters("run-1")
    assert run is not None
    counters_row, overrun = run
    assert overrun is True
    assert counters_row.settled_usd == actual
    assert counters_row.over_cap
    all_equal(await counters(h, "run-1", day), (Z, actual, Z))


async def sc_reaper_releases_reserved_and_never_refunds_executing(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    stale_reserved = await reserve(h, "run-1", "att-1")
    stale_exec = await reserve(h, "run-1", "att-2")
    await h.ledger.mark_executing(stale_exec)
    fresh_exec = await reserve(h, "run-1", "att-3")
    await h.ledger.mark_executing(fresh_exec)
    await h.age(stale_reserved, 600)
    await h.age(stale_exec, 600)
    result = await h.ledger.reap_stale(ttl_s=120)
    assert (result.released_unexecuted, result.uncertain, result.skipped) == (1, 1, 0)
    statuses = []
    for rid in (stale_reserved, stale_exec, fresh_exec):
        record = await h.ledger.get_reservation(rid)
        assert record is not None
        statuses.append(record.status)
    assert statuses == ["released_unexecuted", "uncertain", "executing"]
    # reserved: only the fresh one; uncertain: the stale executing estimate stays booked.
    all_equal(await counters(h, "run-1", day), (EST, Z, EST))
    again = await h.ledger.reap_stale(ttl_s=120)
    assert again.total == 0
    with pytest.raises(ReservationStateError):
        await h.ledger.mark_executing(stale_reserved)  # reaped: must never be dispatched
    with pytest.raises(InternalError):
        await h.ledger.reap_stale(ttl_s=5)  # below the safe TTL floor


async def sc_operator_resolves_uncertain(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    rid = await reserve(h, "run-1", "att-1")
    await h.ledger.mark_executing(rid)
    await h.ledger.mark_uncertain(rid, reason="cancelled")
    await h.ledger.resolve_uncertain(rid, actual_usd=Decimal("0.004"), reason="invoice-2026-12")
    record = await h.ledger.get_reservation(rid)
    assert record is not None
    assert (record.status, record.actual_usd) == ("reconciled", Decimal("0.004"))
    all_equal(await counters(h, "run-1", day), (Z, Decimal("0.004"), Z))
    with pytest.raises(ReservationStateError):
        await h.ledger.resolve_uncertain(rid, actual_usd=Decimal("0.004"), reason="again")


async def sc_numeric_12_8_is_exact(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    actuals = [Decimal("0.10000001"), Decimal("0.20000002"), Decimal("0.00000001")]
    for n, actual in enumerate(actuals):
        rid = await reserve(h, "run-1", f"att-{n}")
        await h.ledger.mark_executing(rid)
        await h.ledger.reconcile(rid, actual_usd=actual)
    daily, caller, run = await counters(h, "run-1", day)
    assert daily.settled_usd == caller.settled_usd == run.settled_usd == Decimal("0.30000004")
    assert str(run.settled_usd.normalize()) == "0.30000004"


async def sc_free_and_unpriced_aliases(h: LedgerHarness) -> None:
    day = await h.open_run("run-1")
    free = await reserve(h, "run-1", "att-free", alias="l1-backup")
    record = await h.ledger.get_reservation(free)
    assert record is not None
    assert record.estimate_usd == Z
    with pytest.raises(UnpricedAliasError):
        await reserve(h, "run-1", "att-unpriced", alias="l2-backup")
    all_equal(await counters(h, "run-1", day), (Z, Z, Z))


async def sc_unknown_or_finished_run_and_duplicate_attempt(h: LedgerHarness) -> None:
    await h.open_run("run-1")
    await reserve(h, "run-1", "att-1")
    with pytest.raises(InternalError):
        await reserve(h, "run-1", "att-1")  # one reservation per attempt_id
    with pytest.raises(InternalError):
        await reserve(h, "no-such-run", "att-2")
    await h.finish_run("run-1")
    with pytest.raises(InternalError):
        await reserve(h, "run-1", "att-3")


LEDGER_SCENARIOS: tuple[Callable[[LedgerHarness], Awaitable[None]], ...] = (
    sc_reserve_books_estimate_on_all_three_rows,
    sc_reconcile_moves_estimate_to_actual,
    sc_release_before_dispatch_restores_reserved,
    sc_executing_failure_becomes_uncertain_never_refunded,
    sc_forbidden_transitions_change_nothing,
    sc_repeated_settlement_is_a_noop,
    sc_run_cap_blocks_with_zero_side_effects,
    sc_exact_fit_is_admitted,
    sc_caller_and_global_caps_apply_across_runs,
    sc_overrun_is_recorded_honestly,
    sc_reaper_releases_reserved_and_never_refunds_executing,
    sc_operator_resolves_uncertain,
    sc_numeric_12_8_is_exact,
    sc_free_and_unpriced_aliases,
    sc_unknown_or_finished_run_and_duplicate_attempt,
)


# --------------------------------------------------------------------------- run store
class StoreHarness(Protocol):
    @property
    def store(self) -> RunStore: ...
    async def pass_time(self, seconds: float) -> None: ...


class MockStoreHarness:
    def __init__(self) -> None:
        self.now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
        self._store = MockStore(clock=lambda: self.now)

    @property
    def store(self) -> MockStore:
        return self._store

    async def pass_time(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


HASH_A = "a" * 64
HASH_B = "b" * 64
KEY = "client-key-0000000001"
LEASE_S = 0.5


async def start(h: StoreHarness, run_id: str, *, request_hash: str = HASH_A, key: str = KEY) -> Any:
    return await h.store.start_run(
        run_id=run_id,
        caller_id=CALLER,
        mode="full",
        cap_usd=RUN_CAP,
        task_sha256="c" * 64,
        pricing_version="synthetic-test",
        retention_days=30,
        claim=IdempotencyClaim(key, request_hash),
        lease_s=LEASE_S,
    )


async def sc_new_then_in_progress_then_replay(h: StoreHarness) -> None:
    first = await start(h, "run-1")
    assert (first.outcome, first.run_id) == (IdempotencyOutcome.NEW, "run-1")
    second = await start(h, "run-2")
    assert (second.outcome, second.run_id) == (IdempotencyOutcome.IN_PROGRESS, "run-1")
    assert await h.store.get_run("run-2") is None  # nothing written for the duplicate
    body = json.dumps({"run_id": "run-1", "status": "ok", "cost": {"settled_usd": "0.01"}})
    await h.store.complete_run("run-1", status="ok", response_json=body)
    replay = await start(h, "run-3")
    assert (replay.outcome, replay.run_id) == (IdempotencyOutcome.REPLAY, "run-1")
    assert replay.response_json is not None
    assert json.loads(replay.response_json) == json.loads(body)
    assert await h.store.get_run("run-3") is None


async def sc_different_payload_conflicts(h: StoreHarness) -> None:
    await start(h, "run-1")
    with pytest.raises(IdempotencyConflictError) as info:
        await start(h, "run-2", request_hash=HASH_B)
    assert info.value.http_status == 409
    assert await h.store.get_run("run-2") is None
    await h.store.complete_run("run-1", status="ok", response_json="{}")
    with pytest.raises(IdempotencyConflictError):
        await start(h, "run-3", request_hash=HASH_B)


async def sc_expired_lease_is_taken_over(h: StoreHarness) -> None:
    await start(h, "run-1")
    await h.pass_time(LEASE_S + 0.5)
    takeover = await start(h, "run-2")
    assert (takeover.outcome, takeover.run_id) == (IdempotencyOutcome.NEW, "run-2")
    abandoned = await h.store.get_run("run-1")
    assert abandoned is not None
    assert (abandoned.status, abandoned.error_code) == ("failed", "idempotency_lease_expired")
    again = await start(h, "run-3")
    assert (again.outcome, again.run_id) == (IdempotencyOutcome.IN_PROGRESS, "run-2")


async def sc_keys_are_scoped_per_caller(h: StoreHarness) -> None:
    await start(h, "run-1")
    other = await h.store.start_run(
        run_id="run-2",
        caller_id=OTHER_CALLER,
        mode="full",
        cap_usd=RUN_CAP,
        task_sha256="c" * 64,
        pricing_version="synthetic-test",
        retention_days=30,
        claim=IdempotencyClaim(KEY, HASH_B),
    )
    assert (other.outcome, other.run_id) == (IdempotencyOutcome.NEW, "run-2")


async def sc_complete_run_is_once_only(h: StoreHarness) -> None:
    await start(h, "run-1")
    await h.store.complete_run("run-1", status="failed", response_json="{}", error_code="x")
    with pytest.raises(InternalError):
        await h.store.complete_run("run-1", status="ok", response_json="{}")
    with pytest.raises(InternalError):
        await h.store.complete_run("missing", status="ok", response_json="{}")


async def sc_concurrent_first_requests_execute_once(h: StoreHarness) -> None:
    results = await asyncio.gather(*(start(h, f"run-{n}") for n in range(8)))
    outcomes = sorted(r.outcome.value for r in results)
    assert outcomes.count("new") == 1
    assert outcomes.count("in_progress") == 7
    winner = next(r.run_id for r in results if r.outcome == IdempotencyOutcome.NEW)
    assert {r.run_id for r in results} == {winner}
    created = [n for n in range(8) if await h.store.get_run(f"run-{n}") is not None]
    assert len(created) == 1


STORE_SCENARIOS: tuple[Callable[[StoreHarness], Awaitable[None]], ...] = (
    sc_new_then_in_progress_then_replay,
    sc_different_payload_conflicts,
    sc_expired_lease_is_taken_over,
    sc_keys_are_scoped_per_caller,
    sc_complete_run_is_once_only,
    sc_concurrent_first_requests_execute_once,
)


def scenario_id(fn: Callable[..., Any]) -> str:
    return fn.__name__.removeprefix("sc_")
