"""Authoritative PostgreSQL persistence: budget ledger, runs, idempotency, telemetry.

Three pieces share one ``PostgresDatabase`` (an ``AsyncConnectionPool``):

* ``PostgresLedger`` implements Gate 3's ``ReservationPort`` (plus the reaper and
  operator resolution of ``budgets.ledger.BudgetLedger``) with the spec 6.2
  protocol: short transactions only, ``lock_timeout`` 2 s and
  ``statement_timeout`` 5 s set per transaction, and row locks taken in ONE
  canonical order everywhere:

      idempotency_keys -> daily_budgets -> caller_daily_budgets -> runs
      -> budget_reservations

  No transaction is ever open while a model call is in flight: ``reserve``
  commits before dispatch, ``mark_executing`` commits immediately before
  dispatch, and settlement runs in a fresh transaction afterwards.
* ``PostgresRunStore`` implements ``persistence.ports.RunStore`` (runs,
  atomic run + Idempotency-Key claim, telemetry rows).
* ``reap_stale_reservations`` backs ``meridian reap-reservations``.

Every counter movement also appends one row to ``operation_ledger_events``
(append-only, enforced by a trigger), in the same transaction.

Errors: database failures surface as ``DependencyUnavailableError`` before a
paid call (fail closed, zero provider calls) and ``PersistenceFailedError``
after one. Messages are fixed strings: no DSN, host, SQL text or driver text.
On Windows, psycopg's async mode needs a selector event loop; see
``run_async``.
"""

from __future__ import annotations

import asyncio
import logging
import re
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Final, Literal

import psycopg
from psycopg import AsyncConnection
from psycopg import errors as pg_errors
from psycopg.rows import TupleRow
from psycopg_pool import AsyncConnectionPool

from meridian.budgets.estimates import (
    MAX_LEDGER_USD,
    estimate_attempt_usd,
    pricing_for,
    quantize_usd,
)
from meridian.budgets.ledger import CallerCapLookup, log_overrun
from meridian.budgets.reservations import (
    DEFAULT_RESERVATION_TTL_S,
    MIN_RESERVATION_TTL_S,
    BudgetCounters,
    Delta,
    LedgerActor,
    ReapResult,
    ReservationNotFoundError,
    ReservationRecord,
    ReservationStateError,
    RunCostSnapshot,
    budget_exceeded,
    check_transition,
    reaper_target,
    transition_delta,
)
from meridian.config import PricingConfig
from meridian.errors import (
    DependencyUnavailableError,
    IdempotencyConflictError,
    InternalError,
    MeridianError,
    PersistenceFailedError,
)
from meridian.execution.idempotency import DEFAULT_IDEMPOTENCY_LEASE_S, IdempotencyClaim
from meridian.persistence.ports import (
    LEASE_EXPIRED_ERROR_CODE,
    IdempotencyOutcome,
    IdempotencyResult,
    RunRecord,
)
from meridian.schemas.common import OutcomeStatus, RequestMode, ReservationStatus, TierName
from meridian.schemas.responses import AttemptRecord, NodeEvent

logger = logging.getLogger("meridian.persistence")

LOCK_TIMEOUT_MS: Final = 2000  # spec 6.2: SET LOCAL lock_timeout = '2s'
STATEMENT_TIMEOUT_MS: Final = 5000  # spec 6.2: SET LOCAL statement_timeout = '5s'
_SCHEMA_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_ZERO: Final = Decimal("0")

Conn = AsyncConnection[TupleRow]
FailureClass = type[MeridianError]

# psycopg errors that mean "the database is unreachable / too slow / busy",
# as opposed to bugs (ProgrammingError, DataError, IntegrityError).
_UNAVAILABLE: Final = (
    psycopg.OperationalError,  # includes PoolTimeout, LockNotAvailable, QueryCanceled
    psycopg.InterfaceError,
    pg_errors.TransactionRollback,  # deadlock / serialization (should never happen)
)


def run_async[T](coro: Awaitable[T]) -> T:
    """``asyncio.run`` with an event loop psycopg supports on every platform.

    psycopg's async mode refuses Windows' default ProactorEventLoop.
    """

    async def _main() -> T:
        return await coro

    loop_factory = asyncio.SelectorEventLoop if sys.platform == "win32" else None
    return asyncio.run(_main(), loop_factory=loop_factory)


@contextmanager
def _db_errors(failure: FailureClass, operation: str) -> Iterator[None]:
    """Map driver errors to safe MeridianErrors (``from None``: drop driver text)."""
    try:
        yield
    except MeridianError:
        raise
    except _UNAVAILABLE:
        logger.warning("postgres_unavailable", extra={"operation": operation})
        raise failure(failed_layer="persistence") from None
    except psycopg.Error:
        # Not logger.exception: driver text/tracebacks can carry connection details.
        logger.error("postgres_error", extra={"operation": operation})  # noqa: TRY400
        raise InternalError("A database operation failed.") from None


# --------------------------------------------------------------------------- database
class PostgresDatabase:
    """Owns the async connection pool (open / close lifecycle)."""

    def __init__(
        self,
        pool: AsyncConnectionPool[Conn],
        *,
        lock_timeout_ms: int = LOCK_TIMEOUT_MS,
        statement_timeout_ms: int = STATEMENT_TIMEOUT_MS,
    ) -> None:
        self._pool = pool
        self._lock_timeout = f"{int(lock_timeout_ms)}ms"
        self._statement_timeout = f"{int(statement_timeout_ms)}ms"

    @classmethod
    async def open(
        cls,
        dsn: str,
        *,
        min_size: int = 1,
        max_size: int = 10,
        pool_timeout_s: float = 5.0,
        connect_timeout_s: int = 5,
        schema: str | None = None,
        lock_timeout_ms: int = LOCK_TIMEOUT_MS,
        statement_timeout_ms: int = STATEMENT_TIMEOUT_MS,
    ) -> PostgresDatabase:
        """Open a pool and wait for ``min_size`` connections (fail closed on timeout).

        ``schema`` pins ``search_path`` (used by the integration tests to work in
        a throwaway schema); it must be a plain lower-case identifier.
        """
        kwargs: dict[str, Any] = {
            "autocommit": True,  # explicit conn.transaction() blocks own every TX
            "connect_timeout": connect_timeout_s,
            "application_name": "meridian",
        }
        if schema is not None:
            if not _SCHEMA_NAME.fullmatch(schema):
                raise InternalError("schema must be a lower-case SQL identifier")
            kwargs["options"] = f"-c search_path={schema}"
        pool: AsyncConnectionPool[Conn] = AsyncConnectionPool(
            dsn,
            kwargs=kwargs,
            min_size=min_size,
            max_size=max_size,
            timeout=pool_timeout_s,
            open=False,
            name="meridian",
        )
        with _db_errors(DependencyUnavailableError, "pool_open"):
            try:
                await pool.open(wait=True, timeout=pool_timeout_s)
            except BaseException:
                await pool.close()
                raise
        return cls(pool, lock_timeout_ms=lock_timeout_ms, statement_timeout_ms=statement_timeout_ms)

    async def close(self) -> None:
        await self._pool.close()

    async def __aenter__(self) -> PostgresDatabase:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    @asynccontextmanager
    async def connection(
        self, *, failure: FailureClass = DependencyUnavailableError, operation: str = "query"
    ) -> AsyncIterator[Conn]:
        """An autocommit connection: each statement commits on its own."""
        with _db_errors(failure, operation):
            async with self._pool.connection() as conn:
                yield conn

    @asynccontextmanager
    async def transaction(
        self, *, failure: FailureClass = DependencyUnavailableError, operation: str = "tx"
    ) -> AsyncIterator[Conn]:
        """One short transaction with SET LOCAL lock_timeout / statement_timeout."""
        with _db_errors(failure, operation):
            async with self._pool.connection() as conn, conn.transaction():
                await conn.execute(
                    "SELECT set_config('lock_timeout', %s, true),"
                    " set_config('statement_timeout', %s, true)",
                    (self._lock_timeout, self._statement_timeout),
                )
                yield conn


async def _fetchone(conn: Conn, query: str, params: tuple[Any, ...]) -> TupleRow | None:
    cur = await conn.execute(query, params)
    return await cur.fetchone()


async def _fetchall(conn: Conn, query: str, params: tuple[Any, ...]) -> list[TupleRow]:
    cur = await conn.execute(query, params)
    return await cur.fetchall()


def _counters(row: TupleRow) -> BudgetCounters:
    return BudgetCounters(
        cap_usd=row[0], reserved_usd=row[1], settled_usd=row[2], uncertain_usd=row[3]
    )


# --------------------------------------------------------------------------- ledger SQL
_COUNTER_COLS: Final = "cap_usd, reserved_usd, settled_usd, uncertain_usd"
_LOCK_DAILY: Final = f"SELECT {_COUNTER_COLS} FROM daily_budgets WHERE budget_date = %s FOR UPDATE"
_LOCK_CALLER: Final = (
    f"SELECT {_COUNTER_COLS} FROM caller_daily_budgets"
    " WHERE caller_id = %s AND budget_date = %s FOR UPDATE"
)
_LOCK_RUN: Final = f"SELECT {_COUNTER_COLS}, status FROM runs WHERE run_id = %s FOR UPDATE"
_RESERVATION_COLS: Final = (
    "reservation_id, run_id, attempt_id, caller_id, budget_date, tier, alias,"
    " estimate_usd, actual_usd, status, reason, created_at, updated_at"
)


def _reservation(row: TupleRow) -> ReservationRecord:
    return ReservationRecord(
        reservation_id=row[0],
        run_id=row[1],
        attempt_id=row[2],
        caller_id=row[3],
        budget_date=row[4],
        tier=row[5],
        alias=row[6],
        estimate_usd=row[7],
        actual_usd=row[8],
        status=row[9],
        reason=row[10],
        created_at=row[11],
        updated_at=row[12],
    )


async def _apply_delta(
    conn: Conn, *, caller_id: str, budget_date: date, run_id: str, delta: Delta
) -> list[str]:
    """Apply one delta to the three locked counter rows; return the scopes now over cap."""
    params = (delta.reserved, delta.settled, delta.uncertain)
    set_clause = (
        "reserved_usd = reserved_usd + %s, settled_usd = settled_usd + %s,"
        " uncertain_usd = uncertain_usd + %s"
    )
    rows = [
        await _fetchone(
            conn,
            f"UPDATE daily_budgets SET {set_clause}, updated_at = now()"
            f" WHERE budget_date = %s RETURNING {_COUNTER_COLS}",
            (*params, budget_date),
        ),
        await _fetchone(
            conn,
            f"UPDATE caller_daily_budgets SET {set_clause}, updated_at = now()"
            f" WHERE caller_id = %s AND budget_date = %s RETURNING {_COUNTER_COLS}",
            (*params, caller_id, budget_date),
        ),
        await _fetchone(
            conn,
            f"UPDATE runs SET {set_clause} WHERE run_id = %s RETURNING {_COUNTER_COLS}",
            (*params, run_id),
        ),
    ]
    over: list[str] = []
    for scope, row in zip(("daily", "caller", "run"), rows, strict=True):
        if row is None:
            raise InternalError("budget counter row disappeared")
        if _counters(row).over_cap:
            over.append(scope)
    return over


async def _append_event(
    conn: Conn,
    *,
    record: ReservationRecord,
    from_state: ReservationStatus | None,
    to_state: ReservationStatus,
    delta: Delta,
    actor: LedgerActor,
    reason: str | None,
) -> None:
    await conn.execute(
        "INSERT INTO operation_ledger_events (reservation_id, run_id, caller_id, budget_date,"
        " from_state, to_state, reserved_delta, reconciled_delta, uncertain_delta, actor, reason)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            record.reservation_id,
            record.run_id,
            record.caller_id,
            record.budget_date,
            from_state,
            to_state,
            delta.reserved,
            delta.settled,
            delta.uncertain,
            actor,
            reason,
        ),
    )


_SettleOutcome = Literal["applied", "noop", "skipped"]


async def _settle(
    db: PostgresDatabase,
    reservation_id: str,
    target: ReservationStatus,
    *,
    actor: LedgerActor,
    actual: Decimal | None = None,
    reason: str | None = None,
    require_from: frozenset[ReservationStatus] | None = None,
    stale_after_s: float | None = None,
) -> _SettleOutcome:
    """Move one reservation (and its three counter rows) in one short transaction.

    ``require_from``: the reservation must currently be in one of these states;
    otherwise the reaper skips it (``stale_after_s`` set) and the operator path
    raises. ``stale_after_s``: re-checked under the row lock so the reaper never
    races a worker that just moved the row.
    """
    operation = f"settle_{target}"
    try:
        async with db.connection(failure=PersistenceFailedError, operation=operation) as conn:
            row = await _fetchone(
                conn,
                f"SELECT {_RESERVATION_COLS} FROM budget_reservations WHERE reservation_id = %s",
                (reservation_id,),
            )
        if row is None:
            raise ReservationNotFoundError()
        record = _reservation(row)
        overrun: list[str] = []
        async with db.transaction(failure=PersistenceFailedError, operation=operation) as conn:
            # Canonical lock order: daily -> caller -> run -> reservation.
            await conn.execute(_LOCK_DAILY, (record.budget_date,))
            await conn.execute(_LOCK_CALLER, (record.caller_id, record.budget_date))
            await conn.execute(_LOCK_RUN, (record.run_id,))
            locked = await _fetchone(
                conn,
                f"SELECT {_RESERVATION_COLS},"
                " updated_at < now() - make_interval(secs => %s)"
                " FROM budget_reservations WHERE reservation_id = %s FOR UPDATE",
                (float(stale_after_s or 0.0), reservation_id),
            )
            if locked is None:
                raise ReservationNotFoundError()
            record = _reservation(locked)
            current = record.status
            if stale_after_s is not None and (
                not locked[13] or (require_from is not None and current not in require_from)
            ):
                return "skipped"
            if require_from is not None and current not in require_from:
                raise ReservationStateError(current, target)
            if current == target:
                # A repeated settlement is a no-op (never a second charge) unless
                # it disagrees with what was recorded.
                if target == "reconciled" and record.actual_usd != actual:
                    raise ReservationStateError(current, target)
                return "noop"
            delta = transition_delta(current, target, estimate=record.estimate_usd, actual=actual)
            overrun = await _apply_delta(
                conn,
                caller_id=record.caller_id,
                budget_date=record.budget_date,
                run_id=record.run_id,
                delta=delta,
            )
            await conn.execute(
                "UPDATE budget_reservations SET status = %s, actual_usd = %s, uncertain_usd = %s,"
                " reason = COALESCE(%s, reason), updated_at = now() WHERE reservation_id = %s",
                (
                    target,
                    actual if target == "reconciled" else None,
                    record.estimate_usd if target == "uncertain" else None,
                    reason,
                    reservation_id,
                ),
            )
            await _append_event(
                conn,
                record=record,
                from_state=current,
                to_state=target,
                delta=delta,
                actor=actor,
                reason=reason,
            )
            overrun = overrun if target == "reconciled" else []
            if overrun:
                await conn.execute(
                    "UPDATE runs SET budget_overrun = true WHERE run_id = %s", (record.run_id,)
                )
    except PersistenceFailedError:
        # Emergency record for operators: identifiers only, never prompt data.
        logger.error(  # noqa: TRY400 - ids only, no driver traceback
            "ledger_settlement_failed",
            extra={"reservation_id": reservation_id, "target_status": target, "actor": actor},
        )
        raise
    if overrun:
        log_overrun(run_id=record.run_id, reservation_id=reservation_id, scopes=overrun)
    return "applied"


async def count_stale_reservations(
    db: PostgresDatabase, *, ttl_s: float = DEFAULT_RESERVATION_TTL_S
) -> dict[str, int]:
    """Stale in-flight reservations by status, without changing anything."""
    _check_ttl(ttl_s)
    async with db.connection(operation="count_stale") as conn:
        rows = await _fetchall(
            conn,
            "SELECT status, count(*) FROM budget_reservations"
            " WHERE status IN ('reserved', 'executing')"
            " AND updated_at < now() - make_interval(secs => %s) GROUP BY status",
            (float(ttl_s),),
        )
    counts = {"reserved": 0, "executing": 0}
    counts.update({str(r[0]): int(r[1]) for r in rows})
    return counts


async def reap_stale_reservations(
    db: PostgresDatabase, *, ttl_s: float = DEFAULT_RESERVATION_TTL_S, limit: int = 500
) -> ReapResult:
    """Resolve in-flight reservations older than ``ttl_s`` (spec 6.2 reaper).

    stale ``reserved``  -> ``released`` (never dispatched: refund estimate)
    stale ``executing`` -> ``uncertain`` (may have been billed: estimate stays
    booked; NEVER refunded). Each row is settled in its own short transaction
    with the staleness and status re-checked under lock, so a row that a worker
    moves concurrently is skipped instead of being charged twice.
    """
    _check_ttl(ttl_s)
    if limit < 1:
        raise InternalError("limit must be >= 1")
    async with db.connection(failure=PersistenceFailedError, operation="reap_scan") as conn:
        candidates = await _fetchall(
            conn,
            "SELECT reservation_id, status FROM budget_reservations"
            " WHERE status IN ('reserved', 'executing')"
            " AND updated_at < now() - make_interval(secs => %s)"
            " ORDER BY updated_at LIMIT %s",
            (float(ttl_s), limit),
        )
    released = uncertain = skipped = 0
    for reservation_id, status in candidates:
        target = reaper_target(status)
        outcome = await _settle(
            db,
            reservation_id,
            target,
            actor="reaper",
            reason="reaper_ttl_expired",
            require_from=frozenset({status}),
            stale_after_s=ttl_s,
        )
        if outcome != "applied":
            skipped += 1
        elif target == "uncertain":
            uncertain += 1
        else:
            released += 1
    return ReapResult(released_unexecuted=released, uncertain=uncertain, skipped=skipped)


def _check_ttl(ttl_s: float) -> None:
    if ttl_s < MIN_RESERVATION_TTL_S:
        raise InternalError(f"reservation TTL must be >= {MIN_RESERVATION_TTL_S} seconds")


# --------------------------------------------------------------------------- ledger
class PostgresLedger:
    """Authoritative per-attempt budget ledger (``ReservationPort`` + reaper)."""

    def __init__(
        self,
        db: PostgresDatabase,
        *,
        pricing: PricingConfig,
        global_daily_cap_usd: Decimal,
        caller_daily_cap: CallerCapLookup,
        new_id: Callable[[], str] = lambda: uuid.uuid4().hex,
    ) -> None:
        if not isinstance(global_daily_cap_usd, Decimal) or global_daily_cap_usd <= 0:
            raise InternalError("global daily cap must be a positive Decimal")
        self._db = db
        self._pricing = pricing
        self._global_cap = global_daily_cap_usd
        self._caller_cap = caller_daily_cap
        self._new_id = new_id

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
        db = self._db
        async with db.connection(operation="reserve_prepare") as conn:
            run = await _fetchone(
                conn, "SELECT caller_id, budget_date, status FROM runs WHERE run_id = %s", (run_id,)
            )
            if run is None or run[2] != "running":
                raise InternalError("reservation requested for an unknown or finished run")
            caller_id: str = run[0]
            budget_date: date = run[1]
            caller_cap = self._caller_cap(caller_id)
            if caller_cap is None:
                raise InternalError("no daily cap is configured for this caller")
            # Pre-insert the counter rows idempotently, each in its own autocommit
            # statement, so the locking transaction below only ever SELECTs FOR UPDATE.
            await conn.execute(
                "INSERT INTO daily_budgets (budget_date, cap_usd) VALUES (%s, %s)"
                " ON CONFLICT (budget_date) DO NOTHING",
                (budget_date, self._global_cap),
            )
            await conn.execute(
                "INSERT INTO caller_daily_budgets (caller_id, budget_date, cap_usd)"
                " VALUES (%s, %s, %s) ON CONFLICT (caller_id, budget_date) DO NOTHING",
                (caller_id, budget_date, caller_cap),
            )
        reservation_id = self._new_id()
        async with db.transaction(operation="reserve") as conn:
            daily_row = await _fetchone(conn, _LOCK_DAILY, (budget_date,))
            caller_row = await _fetchone(conn, _LOCK_CALLER, (caller_id, budget_date))
            run_row = await _fetchone(conn, _LOCK_RUN, (run_id,))
            if daily_row is None or caller_row is None or run_row is None:
                raise InternalError("budget counter rows are missing")
            if run_row[4] != "running":
                raise InternalError("reservation requested for an unknown or finished run")
            daily = await self._refresh_cap(
                conn, "daily", _counters(daily_row), budget_date=budget_date
            )
            caller = await self._refresh_cap(
                conn,
                "caller",
                _counters(caller_row),
                budget_date=budget_date,
                caller_id=caller_id,
                caller_cap=caller_cap,
            )
            run_counters = _counters(run_row)
            if not daily.admits(estimate):
                raise budget_exceeded("daily")
            if not caller.admits(estimate):
                raise budget_exceeded("caller")
            if not run_counters.admits(estimate):
                raise budget_exceeded("run")
            try:
                await conn.execute(
                    "INSERT INTO budget_reservations (reservation_id, run_id, attempt_id,"
                    " caller_id, budget_date, tier, alias, estimate_usd, max_usd,"
                    " is_legacy, status)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, true, 'reserved')",
                    (
                        reservation_id,
                        run_id,
                        attempt_id,
                        caller_id,
                        budget_date,
                        tier,
                        alias,
                        estimate,
                        estimate,
                    ),
                )
            except pg_errors.UniqueViolation:
                raise InternalError("attempt_id already has a reservation") from None
            delta = transition_delta(None, "reserved", estimate=estimate)
            await _apply_delta(
                conn, caller_id=caller_id, budget_date=budget_date, run_id=run_id, delta=delta
            )
            row = await _fetchone(
                conn,
                f"SELECT {_RESERVATION_COLS} FROM budget_reservations WHERE reservation_id = %s",
                (reservation_id,),
            )
            if row is None:  # pragma: no cover - inserted just above
                raise InternalError("reservation row disappeared")
            await _append_event(
                conn,
                record=_reservation(row),
                from_state=None,
                to_state="reserved",
                delta=delta,
                actor="worker",
                reason=None,
            )
        return reservation_id

    async def _refresh_cap(
        self,
        conn: Conn,
        scope: Literal["daily", "caller"],
        counters: BudgetCounters,
        *,
        budget_date: date,
        caller_id: str | None = None,
        caller_cap: Decimal | None = None,
    ) -> BudgetCounters:
        """The configured cap is authoritative; update the locked row if it changed."""
        configured = self._global_cap if scope == "daily" else caller_cap
        if configured is None or counters.cap_usd == configured:
            return counters
        if scope == "daily":
            await conn.execute(
                "UPDATE daily_budgets SET cap_usd = %s, updated_at = now() WHERE budget_date = %s",
                (configured, budget_date),
            )
        else:
            await conn.execute(
                "UPDATE caller_daily_budgets SET cap_usd = %s, updated_at = now()"
                " WHERE caller_id = %s AND budget_date = %s",
                (configured, caller_id, budget_date),
            )
        return BudgetCounters(
            cap_usd=configured,
            reserved_usd=counters.reserved_usd,
            settled_usd=counters.settled_usd,
            uncertain_usd=counters.uncertain_usd,
        )

    # ---------------------------------------------------------- transitions
    async def mark_executing(self, reservation_id: str) -> None:
        """reserved -> executing, committed immediately before HTTP dispatch.

        Touches only the reservation row (no counter change), so it never waits
        on the counter locks. If the reaper already released the row, this raises
        and the attempt is never dispatched.
        """
        async with self._db.transaction(operation="mark_executing") as conn:
            row = await _fetchone(
                conn,
                "UPDATE budget_reservations SET status = 'executing', updated_at = now()"
                " WHERE reservation_id = %s AND status = 'reserved'"
                f" RETURNING {_RESERVATION_COLS}",
                (reservation_id,),
            )
            if row is not None:
                record = _reservation(row)
                await _append_event(
                    conn,
                    record=record,
                    from_state="reserved",
                    to_state="executing",
                    delta=Delta(),
                    actor="worker",
                    reason=None,
                )
                return
            current = await _fetchone(
                conn,
                "SELECT status FROM budget_reservations WHERE reservation_id = %s",
                (reservation_id,),
            )
        if current is None:
            raise ReservationNotFoundError()
        if current[0] != "executing":  # already executing: repeated call is a no-op
            check_transition(current[0], "executing")

    async def reconcile(self, reservation_id: str, *, actual_usd: Decimal) -> None:
        await _settle(self._db, reservation_id, "reconciled", actor="worker", actual=actual_usd)

    async def mark_uncertain(self, reservation_id: str, *, reason: str) -> None:
        await _settle(self._db, reservation_id, "uncertain", actor="worker", reason=reason)

    async def release_unexecuted(self, reservation_id: str, *, reason: str) -> None:
        await _settle(
            self._db,
            reservation_id,
            "released",
            actor="worker",
            reason=reason,
            require_from=frozenset({"reserved", "released"}),
        )

    async def resolve_uncertain(
        self, reservation_id: str, *, actual_usd: Decimal, reason: str
    ) -> None:
        """Operator-only: uncertain -> reconciled after an invoice/provider check."""
        await _settle(
            self._db,
            reservation_id,
            "reconciled",
            actor="operator",
            actual=actual_usd,
            reason=reason,
            require_from=frozenset({"uncertain"}),
        )

    async def reap_stale(
        self, *, ttl_s: float = DEFAULT_RESERVATION_TTL_S, limit: int = 500
    ) -> ReapResult:
        return await reap_stale_reservations(self._db, ttl_s=ttl_s, limit=limit)

    # ----------------------------------------------------------- read views
    async def get_reservation(self, reservation_id: str) -> ReservationRecord | None:
        async with self._db.connection(operation="get_reservation") as conn:
            row = await _fetchone(
                conn,
                f"SELECT {_RESERVATION_COLS} FROM budget_reservations WHERE reservation_id = %s",
                (reservation_id,),
            )
        return None if row is None else _reservation(row)

    async def daily_counters(self, budget_date: date) -> BudgetCounters | None:
        async with self._db.connection(operation="daily_counters") as conn:
            row = await _fetchone(
                conn,
                f"SELECT {_COUNTER_COLS} FROM daily_budgets WHERE budget_date = %s",
                (budget_date,),
            )
        return None if row is None else _counters(row)

    async def caller_counters(self, caller_id: str, budget_date: date) -> BudgetCounters | None:
        async with self._db.connection(operation="caller_counters") as conn:
            row = await _fetchone(
                conn,
                f"SELECT {_COUNTER_COLS} FROM caller_daily_budgets"
                " WHERE caller_id = %s AND budget_date = %s",
                (caller_id, budget_date),
            )
        return None if row is None else _counters(row)

    async def run_counters(self, run_id: str) -> tuple[BudgetCounters, bool] | None:
        async with self._db.connection(operation="run_counters") as conn:
            row = await _fetchone(
                conn,
                f"SELECT {_COUNTER_COLS}, budget_overrun FROM runs WHERE run_id = %s",
                (run_id,),
            )
        return None if row is None else (_counters(row), bool(row[4]))

    async def run_cost(self, run_id: str) -> RunCostSnapshot | None:
        """The run's authoritative ledger totals (one read-only statement)."""
        async with self._db.connection(
            failure=PersistenceFailedError, operation="run_cost"
        ) as conn:
            row = await _fetchone(
                conn,
                "SELECT r.reserved_usd, r.settled_usd, r.uncertain_usd, r.budget_overrun,"
                " COALESCE((SELECT sum(b.estimate_usd) FROM budget_reservations b"
                "  WHERE b.run_id = r.run_id AND b.status <> 'released'), 0)"
                " FROM runs r WHERE r.run_id = %s",
                (run_id,),
            )
        if row is None:
            return None
        return RunCostSnapshot(
            reserved_usd=row[0],
            settled_usd=row[1],
            uncertain_usd=row[2],
            budget_overrun=bool(row[3]),
            estimated_usd=row[4],
        )


# --------------------------------------------------------------------------- operator views
@dataclass(frozen=True, slots=True)
class UncertainReservation:
    """Operator listing row: identifiers and amounts only (no prompt data)."""

    reservation_id: str
    run_id: str
    caller_id: str
    budget_date: date
    tier: str
    alias: str
    estimate_usd: Decimal
    reason: str | None
    updated_at: datetime


async def list_uncertain_reservations(
    db: PostgresDatabase, *, limit: int = 100
) -> list[UncertainReservation]:
    """Oldest-first ``uncertain`` reservations awaiting an operator invoice check."""
    if limit < 1:
        raise InternalError("limit must be >= 1")
    async with db.connection(operation="list_uncertain") as conn:
        rows = await _fetchall(
            conn,
            "SELECT reservation_id, run_id, caller_id, budget_date, tier, alias, estimate_usd,"
            " reason, updated_at FROM budget_reservations WHERE status = 'uncertain'"
            " ORDER BY updated_at, reservation_id LIMIT %s",
            (limit,),
        )
    return [UncertainReservation(*row) for row in rows]


async def fetch_reservation(db: PostgresDatabase, reservation_id: str) -> ReservationRecord | None:
    async with db.connection(operation="get_reservation") as conn:
        row = await _fetchone(
            conn,
            f"SELECT {_RESERVATION_COLS} FROM budget_reservations WHERE reservation_id = %s",
            (reservation_id,),
        )
    return None if row is None else _reservation(row)


async def resolve_uncertain_reservation(
    db: PostgresDatabase, reservation_id: str, *, actual_usd: Decimal, reason: str
) -> ReservationRecord:
    """Operator-only settlement: ``uncertain`` -> ``reconciled`` at ``actual_usd``.

    The estimate leaves ``uncertain_usd`` and ``actual_usd`` is added to
    ``settled_usd`` on the daily, caller and run rows, in the canonical lock
    order, with one ``operation_ledger_events`` row (actor ``operator``). Any other
    current status raises ``ReservationStateError``; nothing is changed.
    """
    if not isinstance(actual_usd, Decimal) or not actual_usd.is_finite() or actual_usd < 0:
        raise InternalError("actual_usd must be a non-negative Decimal")
    if actual_usd > MAX_LEDGER_USD or actual_usd != quantize_usd(actual_usd):
        raise InternalError("actual_usd must fit NUMERIC(12, 8)")
    await _settle(
        db,
        reservation_id,
        "reconciled",
        actor="operator",
        actual=actual_usd,
        reason=reason,
        require_from=frozenset({"uncertain"}),
    )
    record = await fetch_reservation(db, reservation_id)
    if record is None:  # pragma: no cover - the row was just settled
        raise ReservationNotFoundError()
    return record


async def ping(db: PostgresDatabase, *, timeout_s: float) -> bool:
    """Readiness probe: ``SELECT 1`` within ``timeout_s``. Never raises."""
    try:
        async with asyncio.timeout(timeout_s):
            async with db.connection(operation="ping") as conn:
                row = await _fetchone(conn, "SELECT 1", ())
    except (TimeoutError, MeridianError):
        return False
    return row is not None and row[0] == 1


# --------------------------------------------------------------------------- run store
_RUN_COLS: Final = (
    "run_id, caller_id, budget_date, mode, status, cap_usd, task_sha256, pricing_version,"
    " expires_at, created_at, reserved_usd, settled_usd, uncertain_usd, budget_overrun,"
    " response_json::text, error_code, completed_at"
)
_INSERT_RUN: Final = (
    "INSERT INTO runs (run_id, caller_id, budget_date, mode, status, cap_usd, task_sha256,"
    " pricing_version, expires_at)"
    " VALUES (%s, %s, (now() AT TIME ZONE 'UTC')::date, %s, 'running', %s, %s, %s,"
    " now() + make_interval(days => %s))"
    f" RETURNING {_RUN_COLS}"
)
_ATTEMPT_COLS: Final = (
    "attempt_id, run_id, reservation_id, tier, requested_alias, actual_model, provider,"
    " attempt_number, retry_reason, fallback_reason, est_input_tokens, actual_input_tokens,"
    " actual_output_tokens, computed_cost_usd, cost_source, latency_ms, http_status, status,"
    " reconciliation_state, created_at"
)
_EVENT_COLS: Final = "event_id, run_id, node_name, phase, duration_ms, outcome, created_at"


def _run_record(row: TupleRow) -> RunRecord:
    return RunRecord(
        run_id=row[0],
        caller_id=row[1],
        budget_date=row[2],
        mode=row[3],
        status=row[4],
        cap_usd=row[5],
        task_sha256=row[6],
        pricing_version=row[7],
        expires_at=row[8],
        created_at=row[9],
        reserved_usd=row[10],
        settled_usd=row[11],
        uncertain_usd=row[12],
        budget_overrun=row[13],
        response_json=row[14],
        error_code=row[15],
        completed_at=row[16],
    )


class _KeyRaceLost(Exception):  # noqa: N818 - internal control flow, never escapes
    """Another transaction inserted the same Idempotency-Key first: look again."""


@dataclass(frozen=True, slots=True)
class _NewRun:
    run_id: str
    caller_id: str
    mode: RequestMode
    cap_usd: Decimal
    task_sha256: str
    pricing_version: str
    retention_days: int

    def params(self) -> tuple[Any, ...]:
        return (
            self.run_id,
            self.caller_id,
            self.mode,
            self.cap_usd,
            self.task_sha256,
            self.pricing_version,
            self.retention_days,
        )


class PostgresRunStore:
    """Runs, atomic Idempotency-Key claims and telemetry rows (``RunStore``)."""

    def __init__(self, db: PostgresDatabase) -> None:
        self._db = db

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
        new = _NewRun(
            run_id, caller_id, mode, cap_usd, task_sha256, pricing_version, retention_days
        )
        _check_new_run(new)
        async with self._db.transaction(operation="create_run") as conn:
            return await _insert_run(conn, new)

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
        """Create the run and claim its Idempotency-Key atomically (spec 6.4).

        * new key        -> run + key (in_progress, lease) inserted: NEW
        * other hash     -> ``IdempotencyConflictError`` (409), nothing written
        * in_progress    -> IN_PROGRESS (409 + Retry-After at the API), nothing written
        * completed      -> REPLAY with the stored response_json, nothing written
        * lease expired  -> the key moves to this new run (NEW); the abandoned run
          is marked failed. Its reservations are left to the reaper (an
          executing one becomes uncertain, never refunded).

        Two concurrent first requests race on the primary key: the loser's
        ``INSERT ... ON CONFLICT DO NOTHING`` waits for the winner's commit,
        inserts nothing, rolls back its run row and re-reads the winner's key.
        """
        new = _NewRun(
            run_id, caller_id, mode, cap_usd, task_sha256, pricing_version, retention_days
        )
        _check_new_run(new)
        if claim is None:
            await self.create_run(
                run_id=run_id,
                caller_id=caller_id,
                mode=mode,
                cap_usd=cap_usd,
                task_sha256=task_sha256,
                pricing_version=pricing_version,
                retention_days=retention_days,
            )
            return IdempotencyResult(IdempotencyOutcome.NEW, run_id)
        for _ in range(3):
            try:
                return await self._claim(new, claim, lease_s)
            except _KeyRaceLost:
                continue
        raise DependencyUnavailableError(failed_layer="persistence")  # pragma: no cover

    async def _claim(
        self, new: _NewRun, claim: IdempotencyClaim, lease_s: float
    ) -> IdempotencyResult:
        key = (new.caller_id, claim.idempotency_key)
        async with self._db.transaction(operation="idempotency_claim") as conn:
            row = await _fetchone(
                conn,
                "SELECT request_hash, run_id, state, lease_expires_at <= now()"
                " FROM idempotency_keys WHERE caller_id = %s AND idempotency_key = %s"
                " FOR UPDATE",
                key,
            )
            if row is None:
                await _insert_run(conn, new)
                inserted = await _fetchone(
                    conn,
                    "INSERT INTO idempotency_keys (caller_id, idempotency_key, request_hash,"
                    " run_id, state, lease_expires_at)"
                    " VALUES (%s, %s, %s, %s, 'in_progress', now() + make_interval(secs => %s))"
                    " ON CONFLICT (caller_id, idempotency_key) DO NOTHING RETURNING run_id",
                    (*key, claim.request_hash, new.run_id, float(lease_s)),
                )
                if inserted is None:
                    raise _KeyRaceLost  # rolls back our run row too
                return IdempotencyResult(IdempotencyOutcome.NEW, new.run_id)
            stored_hash, stored_run_id, state, lease_expired = row
            if stored_hash != claim.request_hash:
                raise IdempotencyConflictError()
            if state == "completed":
                stored = await _fetchone(
                    conn, "SELECT response_json::text FROM runs WHERE run_id = %s", (stored_run_id,)
                )
                if stored is None or stored[0] is None:
                    raise InternalError("completed idempotency key has no stored response")
                return IdempotencyResult(IdempotencyOutcome.REPLAY, stored_run_id, stored[0])
            if not lease_expired:
                return IdempotencyResult(IdempotencyOutcome.IN_PROGRESS, stored_run_id)
            # Lease expired: the worker that held it is gone. Take the key over.
            await conn.execute(
                "UPDATE runs SET status = 'failed', error_code = %s, completed_at = now()"
                " WHERE run_id = %s AND status = 'running'",
                (LEASE_EXPIRED_ERROR_CODE, stored_run_id),
            )
            await _insert_run(conn, new)
            await conn.execute(
                "UPDATE idempotency_keys SET run_id = %s, state = 'in_progress',"
                " lease_expires_at = now() + make_interval(secs => %s)"
                " WHERE caller_id = %s AND idempotency_key = %s",
                (new.run_id, float(lease_s), *key),
            )
            return IdempotencyResult(IdempotencyOutcome.NEW, new.run_id)

    async def get_run(self, run_id: str) -> RunRecord | None:
        async with self._db.connection(operation="get_run") as conn:
            row = await _fetchone(
                conn, f"SELECT {_RUN_COLS} FROM runs WHERE run_id = %s", (run_id,)
            )
        return None if row is None else _run_record(row)

    async def complete_run(
        self,
        run_id: str,
        *,
        status: OutcomeStatus,
        response_json: str,
        error_code: str | None = None,
    ) -> RunRecord:
        """Store the final response and complete its Idempotency-Key in ONE transaction."""
        async with self._db.transaction(
            failure=PersistenceFailedError, operation="complete_run"
        ) as conn:
            # Lock order: idempotency_keys before runs.
            await conn.execute(
                "UPDATE idempotency_keys SET state = 'completed' WHERE run_id = %s", (run_id,)
            )
            row = await _fetchone(
                conn,
                "UPDATE runs SET status = %s, response_json = %s::jsonb, error_code = %s,"
                " completed_at = now() WHERE run_id = %s AND status = 'running'"
                f" RETURNING {_RUN_COLS}",
                (status, response_json, error_code, run_id),
            )
            if row is None:
                exists = await _fetchone(conn, "SELECT 1 FROM runs WHERE run_id = %s", (run_id,))
                raise InternalError("run already completed" if exists else "unknown run_id")
            return _run_record(row)

    async def complete_idempotent(self, *, caller_id: str, idempotency_key: str) -> None:
        """Parity with ``MockStore``; ``complete_run`` already completes the key."""
        async with self._db.transaction(
            failure=PersistenceFailedError, operation="complete_key"
        ) as conn:
            row = await _fetchone(
                conn,
                "UPDATE idempotency_keys SET state = 'completed'"
                " WHERE caller_id = %s AND idempotency_key = %s RETURNING run_id",
                (caller_id, idempotency_key),
            )
        if row is None:
            raise InternalError("unknown idempotency key")

    # ------------------------------------------------------------- telemetry
    async def record_attempt(self, attempt: AttemptRecord) -> None:
        a = attempt
        async with self._db.transaction(
            failure=PersistenceFailedError, operation="record_attempt"
        ) as conn:
            try:
                await conn.execute(
                    f"INSERT INTO model_attempts ({_ATTEMPT_COLS}) VALUES"
                    " (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
                    " %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        a.attempt_id,
                        a.run_id,
                        a.reservation_id,
                        a.tier,
                        a.requested_alias,
                        a.actual_model,
                        a.provider,
                        a.attempt_number,
                        a.retry_reason,
                        a.fallback_reason,
                        a.est_input_tokens,
                        a.actual_input_tokens,
                        a.actual_output_tokens,
                        a.computed_cost_usd,
                        a.cost_source,
                        a.latency_ms,
                        a.http_status,
                        a.status,
                        a.reconciliation_status,
                        a.ts,
                    ),
                )
            except pg_errors.IntegrityError:
                raise _rejected_row("attempt") from None

    async def record_node_event(self, event: NodeEvent) -> None:
        e = event
        async with self._db.transaction(
            failure=PersistenceFailedError, operation="record_node_event"
        ) as conn:
            try:
                await conn.execute(
                    f"INSERT INTO node_events ({_EVENT_COLS}) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (e.event_id, e.run_id, e.node_name, e.phase, e.duration_ms, e.outcome, e.ts),
                )
            except pg_errors.IntegrityError:
                raise _rejected_row("node event") from None

    async def list_attempts(self, run_id: str) -> list[AttemptRecord]:
        async with self._db.connection(operation="list_attempts") as conn:
            rows = await _fetchall(
                conn,
                f"SELECT {_ATTEMPT_COLS} FROM model_attempts"
                " WHERE run_id = %s ORDER BY created_at, attempt_id",
                (run_id,),
            )
        names = [c.strip() for c in _ATTEMPT_COLS.split(",")]
        records: list[AttemptRecord] = []
        for row in rows:
            data = dict(zip(names, row, strict=True))
            data["reconciliation_status"] = data.pop("reconciliation_state")
            data["ts"] = data.pop("created_at")
            records.append(AttemptRecord.model_validate(data))
        return records

    async def list_node_events(self, run_id: str) -> list[NodeEvent]:
        async with self._db.connection(operation="list_node_events") as conn:
            rows = await _fetchall(
                conn,
                f"SELECT {_EVENT_COLS} FROM node_events"
                " WHERE run_id = %s ORDER BY created_at, event_id",
                (run_id,),
            )
        names = [c.strip() for c in _EVENT_COLS.split(",")]
        events: list[NodeEvent] = []
        for row in rows:
            data = dict(zip(names, row, strict=True))
            data["ts"] = data.pop("created_at")
            events.append(NodeEvent.model_validate(data))
        return events


def _check_new_run(new: _NewRun) -> None:
    if not isinstance(new.cap_usd, Decimal) or new.cap_usd <= 0:
        raise InternalError("run cap must be a positive Decimal")
    if new.retention_days < 1:
        raise InternalError("retention_days must be >= 1")


async def _insert_run(conn: Conn, new: _NewRun) -> RunRecord:
    try:
        async with conn.transaction():  # savepoint: keep the outer TX usable on conflict
            row = await _fetchone(conn, _INSERT_RUN, new.params())
    except pg_errors.UniqueViolation:
        raise InternalError("duplicate run_id") from None
    if row is None:  # pragma: no cover - RETURNING always yields the row
        raise InternalError("run insert returned nothing")
    return _run_record(row)


def _rejected_row(what: str) -> InternalError:
    return InternalError(f"The {what} row was rejected (duplicate id or unknown run/reservation).")


__all__ = [
    "LOCK_TIMEOUT_MS",
    "STATEMENT_TIMEOUT_MS",
    "PostgresDatabase",
    "PostgresLedger",
    "PostgresRunStore",
    "UncertainReservation",
    "count_stale_reservations",
    "fetch_reservation",
    "list_uncertain_reservations",
    "ping",
    "reap_stale_reservations",
    "resolve_uncertain_reservation",
    "run_async",
]
