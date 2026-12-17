"""Gate 5 live wiring against a REAL PostgreSQL 16 and a mocked LiteLLM transport.

``open_pipeline_runner`` in live mode builds ``LiteLLMClient`` +
``PostgresRunStore`` + ``PostgresLedger``. Here the HTTP side is
``httpx.MockTransport`` (a fake LiteLLM proxy, zero sockets) and the database
side is a real throwaway schema, so these tests prove the paid-call path end
to end: reserve -> executing -> one HTTP call -> reconcile with pricing-table
cost (or uncertain on failure, never refunded), all committed in Postgres.

Skipped unless DATABASE_URL (or MERIDIAN_TEST_DATABASE_URL) is set. Prices are
the SYNTHETIC test values from ``tests/budget_helpers.py``.
"""

from __future__ import annotations

import dataclasses
from decimal import Decimal
from typing import Any

import httpx
import pytest

from meridian.budgets.estimates import cost_from_usage, estimate_attempt_usd
from meridian.config import AppConfig, CallerKeyEntry
from meridian.persistence.postgres_store import PostgresDatabase, PostgresRunStore, run_async
from meridian.pipeline.factory import open_pipeline_runner
from meridian.schemas.common import TierName
from tests.integration.test_postgres_ledger import assert_journal_matches_counters, fresh_schema
from tests.pipeline_helpers import SleepRecorder, request
from tests.unit.test_litellm_client import (
    FakeGateway,
    live_config,
    status,
    stub_litellm,
)

pytestmark = pytest.mark.postgres

CALLER = "caller-live"


def _config(clean_env: pytest.MonkeyPatch, *, caller_cap: Decimal = Decimal("2.00")) -> AppConfig:
    entry = CallerKeyEntry(caller_id=CALLER, key_sha256="0" * 64, daily_cap_usd=caller_cap)
    return dataclasses.replace(live_config(clean_env), caller_keys=(entry,))


async def _rows(db: PostgresDatabase, query: str) -> list[tuple[Any, ...]]:
    async with db.connection() as conn:
        cur = await conn.execute(query)
        return list(await cur.fetchall())


async def _run(config: AppConfig, db: PostgresDatabase, gateway: FakeGateway) -> Any:
    async with open_pipeline_runner(
        config, database=db, transport=httpx.MockTransport(gateway), sleep=SleepRecorder()
    ) as runner:
        return await runner.execute(request(), caller_id=CALLER)


def test_live_run_settles_every_attempt_in_postgres(clean_env: pytest.MonkeyPatch) -> None:
    config = _config(clean_env)
    gateway = FakeGateway(stub_litellm)

    async def body() -> None:
        async with fresh_schema() as (db, _):
            result = await _run(config, db, gateway)
            assert result.response.status == "ok"
            assert gateway.aliases() == ["l1-primary", "l2-primary", "l3-primary", "l4-primary"]
            per_call = cost_from_usage(
                config.pricing.aliases["l1-primary"], input_tokens=500, output_tokens=100
            )
            assert per_call is not None
            rows = await _rows(db, "SELECT status, actual_usd FROM budget_reservations")
            assert sorted(rows) == [("reconciled", per_call)] * 4
            runs = await _rows(
                db, "SELECT status, reserved_usd, settled_usd, uncertain_usd FROM runs"
            )
            assert runs == [("ok", Decimal("0"), per_call * 4, Decimal("0"))]
            caller = await _rows(db, "SELECT settled_usd FROM caller_daily_budgets")
            assert caller == [(per_call * 4,)]
            attempts = await PostgresRunStore(db).list_attempts(result.response.run_id)
            assert {a.cost_source for a in attempts} == {"pricing_table"}
            assert len(attempts) == 4
            await assert_journal_matches_counters(db)

    run_async(body())


def test_failed_paid_calls_stay_uncertain(clean_env: pytest.MonkeyPatch) -> None:
    """Three HTTP 500s: three reservations, all uncertain, estimates kept booked."""
    config = _config(clean_env)
    gateway = FakeGateway(status(500))

    async def body() -> None:
        async with fresh_schema() as (db, _):
            result = await _run(config, db, gateway)
            response = result.response
            assert response.status == "failed"
            assert response.error is not None
            assert response.error.code == "tier_exhausted"
            assert len(gateway.requests) == 3  # app attempts == HTTP calls
            rows = await _rows(db, "SELECT status, estimate_usd FROM budget_reservations")
            assert {r[0] for r in rows} == {"uncertain"}
            booked = sum((r[1] for r in rows), Decimal("0"))
            runs = await _rows(db, "SELECT reserved_usd, settled_usd, uncertain_usd FROM runs")
            assert runs == [(Decimal("0"), Decimal("0"), booked)]
            await assert_journal_matches_counters(db)

    run_async(body())


def test_caller_cap_blocks_before_any_http_call(clean_env: pytest.MonkeyPatch) -> None:
    config = _config(clean_env, caller_cap=Decimal("0.00000001"))
    tier: TierName = "l1"
    smallest = estimate_attempt_usd(
        config.pricing.aliases["l1-primary"],
        est_input_tokens=0,
        max_output_tokens=config.models.tiers[tier].max_output_tokens,
    )
    assert smallest > Decimal("0.00000001")
    gateway = FakeGateway(stub_litellm)

    async def body() -> None:
        async with fresh_schema() as (db, _):
            result = await _run(config, db, gateway)
            assert result.response.error is not None
            assert result.response.error.code == "budget_exceeded"
            assert gateway.requests == []  # zero gateway calls
            assert await _rows(db, "SELECT 1 FROM budget_reservations") == []

    run_async(body())
