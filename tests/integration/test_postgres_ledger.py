"""Gate 4 integration tests against a REAL PostgreSQL 16.

Skipped automatically unless DATABASE_URL (or MERIDIAN_TEST_DATABASE_URL) is
set; see tests/conftest.py. Each test works in its own throwaway schema
(created, migrated, then dropped), so pointing DATABASE_URL at a dev database
never touches its real tables. The role needs CREATE on the database.

Covers the spec's Gate 4 acceptance list: 10-way concurrent cap enforcement,
deadlock-free lock order, 409 idempotency conflict / in-progress / replay,
reserved -> released vs executing -> uncertain (incl. cancellation), reaper
never refunds executing, NUMERIC(12, 8) exactness, estimate > remaining ->
402 with zero gateway calls, and fail-closed behaviour on database outages.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import date
from decimal import Decimal
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import psycopg
import pytest
from psycopg import sql

from meridian.budgets.ledger import caller_caps_from
from meridian.budgets.reservations import ReservationStateError
from meridian.cli import EXIT_OK, main
from meridian.config import AppConfig, load_config
from meridian.errors import BudgetExceededError, DependencyUnavailableError
from meridian.execution.client import MockReply
from meridian.persistence.migrate import Migration, MigrationError, load_migrations, migrate
from meridian.persistence.postgres_store import (
    PostgresDatabase,
    PostgresLedger,
    PostgresRunStore,
    reap_stale_reservations,
    run_async,
)
from meridian.schemas.common import TierName
from meridian.schemas.responses import AttemptRecord, NodeEvent
from tests.budget_helpers import (
    CALLER,
    CALLER_CAPS,
    EST,
    EST_IN,
    EST_OUT,
    GLOBAL_CAP,
    LEDGER_SCENARIOS,
    STORE_SCENARIOS,
    LedgerHarness,
    StoreHarness,
    scenario_id,
    synthetic_pricing,
)
from tests.conftest import POSTGRES_TEST_DSN
from tests.pipeline_helpers import make_runner, request

pytestmark = pytest.mark.postgres

Z = Decimal("0")
RUNNER_CALLER = "local-mock"


def _dsn() -> str:
    assert POSTGRES_TEST_DSN is not None  # the conftest skips these tests otherwise
    return POSTGRES_TEST_DSN


@asynccontextmanager
async def fresh_schema(*, max_size: int = 12) -> AsyncIterator[tuple[PostgresDatabase, str]]:
    """A migrated throwaway schema; dropped afterwards."""
    schema = f"meridian_t_{uuid.uuid4().hex[:16]}"
    admin = await PostgresDatabase.open(_dsn(), min_size=1, max_size=1)
    try:
        async with admin.connection() as conn:
            await conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        db = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=max_size)
        try:
            await migrate(db)
            yield db, schema
        finally:
            await db.close()
    finally:
        async with admin.connection() as conn:
            await conn.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema))
            )
        await admin.close()


class PostgresHarness:
    def __init__(self, db: PostgresDatabase, *, global_cap: Decimal = GLOBAL_CAP) -> None:
        self.db = db
        self._store = PostgresRunStore(db)
        caps = {**CALLER_CAPS, RUNNER_CALLER: Decimal("2.00")}
        self._ledger = PostgresLedger(
            db,
            pricing=synthetic_pricing(free=("l1-backup",), unpriced=("l2-backup",)),
            global_daily_cap_usd=global_cap,
            caller_daily_cap=caller_caps_from(caps),
        )

    @property
    def ledger(self) -> PostgresLedger:
        return self._ledger

    @property
    def store(self) -> PostgresRunStore:
        return self._store

    async def open_run(
        self, run_id: str, *, caller_id: str = CALLER, cap: Decimal = Decimal("1.00")
    ) -> date:
        record = await self._store.create_run(
            run_id=run_id,
            caller_id=caller_id,
            mode="full",
            cap_usd=cap,
            task_sha256="0" * 64,
            pricing_version="synthetic-test",
            retention_days=30,
        )
        return record.budget_date

    async def finish_run(self, run_id: str) -> None:
        await self._store.complete_run(run_id, status="ok", response_json="{}")

    async def age(self, reservation_id: str, seconds: float) -> None:
        async with self.db.connection() as conn:
            await conn.execute(
                "UPDATE budget_reservations SET updated_at = updated_at"
                " - make_interval(secs => %s) WHERE reservation_id = %s",
                (float(seconds), reservation_id),
            )

    async def pass_time(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


async def scalar(db: PostgresDatabase, query: str, params: tuple[Any, ...] = ()) -> Any:
    async with db.connection() as conn:
        cur = await conn.execute(query, params)
        row = await cur.fetchone()
    assert row is not None
    return row[0]


async def assert_journal_matches_counters(db: PostgresDatabase) -> None:
    """The append-only journal and the three counter tables must agree exactly."""
    checks = {
        "daily": (
            "SELECT count(*) FROM daily_budgets d FULL JOIN ("
            " SELECT budget_date, sum(reserved_delta) r, sum(reconciled_delta) s,"
            " sum(uncertain_delta) u FROM operation_ledger_events GROUP BY budget_date) e"
            " USING (budget_date)"
            " WHERE (d.reserved_usd, d.settled_usd, d.uncertain_usd)"
            " IS DISTINCT FROM (coalesce(e.r, 0), coalesce(e.s, 0), coalesce(e.u, 0))"
        ),
        "caller": (
            "SELECT count(*) FROM caller_daily_budgets c FULL JOIN ("
            " SELECT caller_id, budget_date, sum(reserved_delta) r, sum(reconciled_delta) s,"
            " sum(uncertain_delta) u FROM operation_ledger_events"
            " GROUP BY caller_id, budget_date) e"
            " USING (caller_id, budget_date)"
            " WHERE (c.reserved_usd, c.settled_usd, c.uncertain_usd)"
            " IS DISTINCT FROM (coalesce(e.r, 0), coalesce(e.s, 0), coalesce(e.u, 0))"
        ),
        "run": (
            "SELECT count(*) FROM runs x LEFT JOIN ("
            " SELECT run_id, sum(reserved_delta) r, sum(reconciled_delta) s,"
            " sum(uncertain_delta) u FROM operation_ledger_events GROUP BY run_id) e USING (run_id)"
            " WHERE (x.reserved_usd, x.settled_usd, x.uncertain_usd)"
            " IS DISTINCT FROM (coalesce(e.r, 0), coalesce(e.s, 0), coalesce(e.u, 0))"
        ),
        "reserved": (
            "SELECT count(*) FROM runs x WHERE x.reserved_usd <> coalesce((SELECT"
            " sum(estimate_usd) FROM budget_reservations b WHERE b.run_id = x.run_id"
            " AND b.status IN ('reserved', 'executing')), 0)"
        ),
    }
    for name, query in checks.items():
        assert await scalar(db, query) == 0, f"journal/counter mismatch: {name}"


# --------------------------------------------------------------------------- contracts
@pytest.mark.parametrize("scenario", LEDGER_SCENARIOS, ids=scenario_id)
def test_postgres_ledger_contract(scenario: Callable[[LedgerHarness], Awaitable[None]]) -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            await scenario(PostgresHarness(db))
            await assert_journal_matches_counters(db)

    run_async(body())


@pytest.mark.parametrize("scenario", STORE_SCENARIOS, ids=scenario_id)
def test_postgres_store_contract(scenario: Callable[[StoreHarness], Awaitable[None]]) -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            await scenario(PostgresHarness(db))

    run_async(body())


# --------------------------------------------------------------------------- concurrency
async def _reserve(h: PostgresHarness, run_id: str, attempt_id: str, *, scale: int = 1) -> str:
    tier: TierName = "l1"
    return await h.ledger.reserve(
        run_id=run_id,
        attempt_id=attempt_id,
        tier=tier,
        alias="l1-primary",
        est_input_tokens=EST_IN * scale,
        max_output_tokens=EST_OUT * scale,
    )


def test_ten_way_concurrent_reservations_on_one_run() -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            await h.open_run("run-1", cap=EST * 3)
            results = await asyncio.gather(
                *(_reserve(h, "run-1", f"att-{n}") for n in range(10)), return_exceptions=True
            )
            ok = [r for r in results if isinstance(r, str)]
            refused = [r for r in results if isinstance(r, BudgetExceededError)]
            assert (len(ok), len(refused)) == (3, 7)
            assert await scalar(db, "SELECT reserved_usd FROM runs") == EST * 3
            assert await scalar(db, "SELECT count(*) FROM budget_reservations") == 3
            await assert_journal_matches_counters(db)

    run_async(body())


def test_concurrent_caller_cap_across_ten_runs() -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            for n in range(10):
                await h.open_run(f"run-{n}")
            # Caller cap 2.00, 0.18 per reservation -> exactly 11 of 20 fit.
            results = await asyncio.gather(
                *(_reserve(h, f"run-{n % 10}", f"att-{n}", scale=10) for n in range(20)),
                return_exceptions=True,
            )
            assert sum(isinstance(r, str) for r in results) == 11
            assert all(isinstance(r, str | BudgetExceededError) for r in results)
            caller = await scalar(db, "SELECT reserved_usd FROM caller_daily_budgets")
            assert caller == Decimal("1.98")
            await assert_journal_matches_counters(db)

    run_async(body())


def test_mixed_workload_with_reaper_is_deadlock_free() -> None:
    """Concurrent reserve / execute / settle on shared rows plus reaper passes."""

    async def lifecycle(h: PostgresHarness, n: int) -> None:
        run_id = f"run-{n % 6}"
        try:
            rid = await _reserve(h, run_id, f"att-{n}")
        except BudgetExceededError:
            return
        if n % 4 == 0:
            await h.ledger.release_unexecuted(rid, reason="cancelled")
            return
        await h.ledger.mark_executing(rid)
        if n % 4 == 1:
            await h.ledger.reconcile(rid, actual_usd=Decimal("0.00123457"))
        elif n % 4 == 2:
            await h.ledger.mark_uncertain(rid, reason="timeout")
        # n % 4 == 3: left executing (a "crashed" worker)

    async def body() -> None:
        async with fresh_schema(max_size=16) as (db, _):
            h = PostgresHarness(db)
            for n in range(6):
                await h.open_run(f"run-{n}", caller_id=CALLER if n % 2 else "caller-b")
            stale = [await _reserve(h, f"run-{n % 6}", f"stale-{n}") for n in range(8)]
            for rid in stale[:4]:
                await h.ledger.mark_executing(rid)
            for rid in stale:
                await h.age(rid, 600)
            jobs: list[Awaitable[object]] = [lifecycle(h, n) for n in range(48)]
            jobs += [reap_stale_reservations(db, ttl_s=120) for _ in range(4)]
            results = await asyncio.wait_for(
                asyncio.gather(*jobs, return_exceptions=True), timeout=60
            )
            errors = [r for r in results if isinstance(r, BaseException)]
            assert errors == []
            statuses = await scalar(
                db,
                "SELECT string_agg(status || ':' || n, ',' ORDER BY status) FROM"
                " (SELECT status, count(*) n FROM budget_reservations"
                " WHERE attempt_id LIKE 'stale-%%' GROUP BY status) s",
            )
            assert statuses == "released:4,uncertain:4"
            await assert_journal_matches_counters(db)

    run_async(body())


def test_lock_timeout_fails_closed_instead_of_waiting() -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            day = await h.open_run("run-1")
            await _reserve(h, "run-1", "att-0")  # creates the daily row
            async with db.transaction() as blocker:
                await blocker.execute(
                    "SELECT 1 FROM daily_budgets WHERE budget_date = %s FOR UPDATE", (day,)
                )
                started = asyncio.get_running_loop().time()
                with pytest.raises(DependencyUnavailableError):
                    await _reserve(h, "run-1", "att-1")
                waited = asyncio.get_running_loop().time() - started
            assert 1.5 < waited < 4.5  # SET LOCAL lock_timeout = 2s
            assert await scalar(db, "SELECT count(*) FROM budget_reservations") == 1

    run_async(body())


# --------------------------------------------------------------------------- schema
def test_ledger_journal_is_append_only() -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            await h.open_run("run-1")
            await _reserve(h, "run-1", "att-1")
            async with db.connection() as conn:
                for statement in (
                    "UPDATE operation_ledger_events SET reserved_delta = 0",
                    "DELETE FROM operation_ledger_events",
                ):
                    with pytest.raises(psycopg.errors.RestrictViolation):
                        await conn.execute(statement)
            assert await scalar(db, "SELECT count(*) FROM operation_ledger_events") == 1

    run_async(body())


def test_actual_usd_only_on_reconciled_rows() -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            await h.open_run("run-1")
            rid = await _reserve(h, "run-1", "att-1")
            async with db.connection() as conn:
                with pytest.raises(psycopg.errors.CheckViolation):
                    await conn.execute(
                        "UPDATE budget_reservations SET actual_usd = 0 WHERE reservation_id = %s",
                        (rid,),
                    )
                with pytest.raises(psycopg.errors.CheckViolation):
                    await conn.execute("UPDATE runs SET reserved_usd = -0.00000001")

    run_async(body())


def test_migrations_are_idempotent_checksummed_and_concurrency_safe() -> None:
    async def body() -> None:
        async with fresh_schema() as (db, schema):
            again = await migrate(db)
            assert again.applied == ()
            assert again.already_applied == ("0001_initial.sql", "0002_operations.sql")
            original = load_migrations()[0]
            edited = Migration(original.version, original.name, original.sql + "\n-- edit\n")
            with pytest.raises(MigrationError, match="changed after it was applied"):
                await migrate(db, migrations=(edited,))
            # Two runners racing on an empty schema apply each file exactly once.
            other = f"{schema}_b"
            async with db.connection() as conn:
                await conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(other)))
            try:
                dbs = [
                    await PostgresDatabase.open(_dsn(), schema=other, min_size=1, max_size=1)
                    for _ in range(2)
                ]
                reports = await asyncio.gather(*(migrate(d) for d in dbs))
                assert sorted(len(r.applied) for r in reports) == [0, 2]
                for d in dbs:
                    await d.close()
            finally:
                async with db.connection() as conn:
                    await conn.execute(
                        sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(other))
                    )

    run_async(body())


# --------------------------------------------------------------------------- runner
@pytest.fixture
def config(clean_env: pytest.MonkeyPatch) -> AppConfig:
    return load_config(environ={})


def test_pipeline_run_persists_everything(config: AppConfig) -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            runner, client = make_runner(config, store=h.store, reservations=h.ledger)
            result = await runner.execute(request())
            assert result.response.status == "ok"
            run_id = result.response.run_id
            stored = await h.store.get_run(run_id)
            assert stored is not None
            assert stored.status == "ok"
            assert stored.response_json is not None
            attempts = await h.store.list_attempts(run_id)
            assert len(attempts) == len(client.calls) == 4
            assert all(isinstance(a, AttemptRecord) for a in attempts)
            events = await h.store.list_node_events(run_id)
            assert events
            assert all(isinstance(e, NodeEvent) for e in events)
            # Mock calls cost exactly $0 and every reservation is reconciled.
            assert (
                await scalar(
                    db, "SELECT count(*) FROM budget_reservations WHERE status <> 'reconciled'"
                )
                == 0
            )
            assert await scalar(db, "SELECT settled_usd + reserved_usd FROM runs") == Z
            await assert_journal_matches_counters(db)

    run_async(body())


def test_estimate_above_remaining_cap_is_402_with_zero_gateway_calls(config: AppConfig) -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db, global_cap=Decimal("0.001"))
            runner, client = make_runner(config, store=h.store, reservations=h.ledger)
            l1_out = config.models.tiers["l1"].max_output_tokens
            smallest = Decimal(l1_out) * Decimal("15.00") / Decimal(1_000_000)
            assert smallest > Decimal("0.001")  # estimate > remaining, asserted explicitly
            result = await runner.execute(request())
            error = result.response.error
            assert error is not None
            assert (error.code, result.response.status) == ("budget_exceeded", "failed")
            assert client.calls == []
            assert await scalar(db, "SELECT count(*) FROM budget_reservations") == 0
            assert await scalar(db, "SELECT reserved_usd FROM daily_budgets") == Z
            stored = await h.store.get_run(result.response.run_id)
            assert stored is not None
            assert (stored.status, stored.error_code) == ("failed", "budget_exceeded")

    run_async(body())


def test_cancel_during_http_call_marks_uncertain(config: AppConfig) -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            runner, client = make_runner(
                config, {"l1": [MockReply(hang=True)]}, store=h.store, reservations=h.ledger
            )
            task = asyncio.ensure_future(runner.execute(request()))
            while not client.calls:
                await asyncio.sleep(0.01)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            status, reason, estimate = await _only_reservation(db)
            assert (status, reason) == ("uncertain", "cancelled")
            assert await scalar(db, "SELECT uncertain_usd FROM runs") == estimate > Z
            assert await scalar(db, "SELECT reserved_usd FROM runs") == Z
            await assert_journal_matches_counters(db)

    run_async(body())


def test_cancel_before_dispatch_releases(config: AppConfig) -> None:
    class SlowExecuting(PostgresLedger):
        entered: asyncio.Event

        async def mark_executing(self, reservation_id: str) -> None:
            self.entered.set()
            await asyncio.Event().wait()  # cancelled here, before any dispatch

    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            ledger = SlowExecuting(
                db,
                pricing=synthetic_pricing(),
                global_daily_cap_usd=GLOBAL_CAP,
                caller_daily_cap=caller_caps_from({RUNNER_CALLER: Decimal("2.00")}),
            )
            ledger.entered = asyncio.Event()
            runner, client = make_runner(config, store=h.store, reservations=ledger)
            task = asyncio.ensure_future(runner.execute(request()))
            await ledger.entered.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert client.calls == []
            status, reason, _ = await _only_reservation(db)
            assert (status, reason) == ("released", "cancelled")
            assert await scalar(db, "SELECT reserved_usd + uncertain_usd FROM runs") == Z
            await assert_journal_matches_counters(db)

    run_async(body())


async def _only_reservation(db: PostgresDatabase) -> tuple[str, str, Decimal]:
    async with db.connection() as conn:
        cur = await conn.execute("SELECT status, reason, estimate_usd FROM budget_reservations")
        rows = await cur.fetchall()
    assert len(rows) == 1
    status, reason, estimate = rows[0]
    return str(status), str(reason), Decimal(estimate)


def test_database_down_before_run_fails_closed_with_zero_calls(config: AppConfig) -> None:
    async def body() -> None:
        async with fresh_schema() as (db, schema):
            dead = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=1)
            await dead.close()  # outage: every call now fails
            h = PostgresHarness(dead)
            runner, client = make_runner(config, store=h.store, reservations=h.ledger)
            result = await runner.execute(request())
            assert result.response.error is not None
            assert result.response.error.code == "dependency_unavailable"
            assert client.calls == []
            assert await scalar(db, "SELECT count(*) FROM runs") == 0

    run_async(body())


def test_database_down_at_final_write_never_reruns_the_model(
    config: AppConfig, caplog: pytest.LogCaptureFixture
) -> None:
    task_text = "Rewrite formally: PRIVATE-PROMPT-MARKER meeting moved to 3."

    class DiesBeforeTelemetry(PostgresRunStore):
        async def record_attempt(self, attempt: AttemptRecord) -> None:
            await self.db_to_kill.close()
            await super().record_attempt(attempt)

        db_to_kill: PostgresDatabase

    async def body() -> None:
        async with fresh_schema() as (db, schema):
            doomed = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=2)
            store = DiesBeforeTelemetry(doomed)
            store.db_to_kill = doomed
            ledger = PostgresHarness(db).ledger
            runner, client = make_runner(config, store=store, reservations=ledger)
            with caplog.at_level(logging.DEBUG):
                result = await runner.execute(request(task_text))
            assert result.response.error is not None
            assert result.response.error.code == "persistence_failed"
            assert result.response.cost.reconciliation_status == "uncertain"
            assert len(client.calls) == 4  # the paid chain ran once; nothing re-ran
            assert "PRIVATE-PROMPT-MARKER" not in caplog.text

    run_async(body())


def test_bad_credentials_never_leak(caplog: pytest.LogCaptureFixture) -> None:
    parts = urlsplit(_dsn())
    netloc = f"{parts.username or 'x'}:WRONG-PASSWORD-MARKER@{parts.hostname}:{parts.port or 5432}"
    bad = urlunsplit(parts._replace(netloc=netloc))
    with pytest.raises(DependencyUnavailableError) as info:
        run_async(PostgresDatabase.open(bad, pool_timeout_s=1.0))
    assert "WRONG-PASSWORD-MARKER" not in str(info.value)
    assert "WRONG-PASSWORD-MARKER" not in caplog.text


# --------------------------------------------------------------------------- CLI
def _cli_env(monkeypatch: pytest.MonkeyPatch, schema: str) -> None:
    joiner = "&" if "?" in _dsn() else "?"
    options = quote(f"-c search_path={schema}", safe="")
    monkeypatch.setenv("MOCK_LLM", "false")
    monkeypatch.setenv("DATABASE_URL", f"{_dsn()}{joiner}options={options}")


async def _admin_schema(schema: str, *, drop: bool) -> None:
    admin = await PostgresDatabase.open(_dsn(), min_size=1, max_size=1)
    try:
        template = "DROP SCHEMA {} CASCADE" if drop else "CREATE SCHEMA {}"
        async with admin.connection() as conn:
            await conn.execute(sql.SQL(template).format(sql.Identifier(schema)))
    finally:
        await admin.close()


async def _crash_after_executing(schema: str) -> tuple[str, str]:
    """A worker commits 'executing' (and another only 'reserved'), then dies."""
    db = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=2)
    try:
        h = PostgresHarness(db)
        await h.open_run("run-1")
        executing = await _reserve(h, "run-1", "att-1")
        await h.ledger.mark_executing(executing)  # ... and the worker dies here
        never_sent = await _reserve(h, "run-1", "att-2")
        await h.age(executing, 600)
        await h.age(never_sent, 600)
        return executing, never_sent
    finally:
        await db.close()


async def _statuses(schema: str) -> tuple[dict[str, str], Decimal, Decimal]:
    db = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=1)
    try:
        async with db.connection() as conn:
            cur = await conn.execute("SELECT reservation_id, status FROM budget_reservations")
            rows = await cur.fetchall()
            cur = await conn.execute("SELECT reserved_usd, uncertain_usd FROM runs")
            money = await cur.fetchone()
        assert money is not None
        await assert_journal_matches_counters(db)
        return {str(r[0]): str(r[1]) for r in rows}, money[0], money[1]
    finally:
        await db.close()


def test_cli_migrate_and_reaper_after_worker_crash(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A worker crashes after committing 'executing': the reaper marks it uncertain."""
    schema = f"meridian_t_{uuid.uuid4().hex[:16]}"
    run_async(_admin_schema(schema, drop=False))
    try:
        _cli_env(monkeypatch, schema)
        assert main(["migrate", "--dry-run"]) == EXIT_OK
        assert "pending: 0001_initial.sql, 0002_operations.sql" in capsys.readouterr().out
        assert main(["migrate"]) == EXIT_OK
        assert "applied: 0001_initial.sql, 0002_operations.sql" in capsys.readouterr().out
        assert main(["migrate"]) == EXIT_OK
        assert "up to date" in capsys.readouterr().out
        executing, never_sent = run_async(_crash_after_executing(schema))
        assert main(["reap-reservations", "--dry-run"]) == EXIT_OK
        assert "reserved=1 executing=1" in capsys.readouterr().out
        assert main(["reap-reservations"]) == EXIT_OK
        captured = capsys.readouterr()
        assert "released=1 uncertain=1 skipped=0" in captured.out
        assert "never refunded" in captured.err
        statuses, reserved, uncertain = run_async(_statuses(schema))
        assert statuses == {executing: "uncertain", never_sent: "released"}
        assert (reserved, uncertain) == (Z, EST)  # estimate stays booked: never refunded
        assert main(["reap-reservations"]) == EXIT_OK
        assert "released=0 uncertain=0" in capsys.readouterr().out
    finally:
        run_async(_admin_schema(schema, drop=True))


def test_late_worker_cannot_dispatch_after_reaper_release() -> None:
    async def body() -> None:
        async with fresh_schema() as (db, _):
            h = PostgresHarness(db)
            await h.open_run("run-1")
            rid = await _reserve(h, "run-1", "att-1")
            await h.age(rid, 600)
            result = await h.ledger.reap_stale()
            assert result.released_unexecuted == 1
            with pytest.raises(ReservationStateError):
                await h.ledger.mark_executing(rid)

    run_async(body())
