"""Gate 6: the HTTP API in live mode against a REAL PostgreSQL 16.

The app's own lifespan opens the Postgres pool (DATABASE_URL pinned to a
throwaway, migrated schema) and the live ``LiteLLMClient``; the gateway side is
``httpx.MockTransport`` (a fake LiteLLM proxy, zero sockets). Proves: ledger
cost read-back into ``CostSummary``, idempotent replay / conflict persisted in
Postgres, 402 with zero gateway calls, readiness (DB ping + gateway
liveliness), and the operator ``settle-uncertain`` command.

Skipped unless DATABASE_URL (or MERIDIAN_TEST_DATABASE_URL) is set. Prices are
the SYNTHETIC test values from ``tests/budget_helpers.py``.
"""

from __future__ import annotations

import dataclasses
import uuid
from collections.abc import Iterator
from decimal import Decimal
from typing import Any, LiteralString
from urllib.parse import quote

import httpx
import pytest
from pydantic import SecretStr

from meridian.cli import EXIT_INVALID_REQUEST, EXIT_OK, main
from meridian.config import AppConfig
from meridian.persistence.migrate import migrate
from meridian.persistence.postgres_store import PostgresDatabase, run_async
from meridian.schemas.responses import PipelineResponse
from tests.api_helpers import ALICE, api_client, auth, body, run_headers
from tests.integration.test_postgres_ledger import (
    _admin_schema,
    _dsn,
    assert_journal_matches_counters,
)
from tests.unit.test_litellm_client import FakeGateway, live_config, status, stub_litellm

pytestmark = pytest.mark.postgres


def _schema_dsn(schema: str) -> str:
    joiner = "&" if "?" in _dsn() else "?"
    return f"{_dsn()}{joiner}options={quote(f'-c search_path={schema}', safe='')}"


async def _create_and_migrate(schema: str) -> None:
    await _admin_schema(schema, drop=False)
    db = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=1)
    try:
        await migrate(db)
    finally:
        await db.close()


async def _query(
    schema: str, query: LiteralString, params: tuple[Any, ...] = ()
) -> list[tuple[Any, ...]]:
    db = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=1)
    try:
        async with db.connection() as conn:
            cur = await conn.execute(query, params)
            return list(await cur.fetchall())
    finally:
        await db.close()


async def _journal_ok(schema: str) -> None:
    db = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=1)
    try:
        await assert_journal_matches_counters(db)
    finally:
        await db.close()


@pytest.fixture
def schema() -> Iterator[str]:
    name = f"meridian_api_{uuid.uuid4().hex[:12]}"
    run_async(_create_and_migrate(name))
    try:
        yield name
    finally:
        run_async(_admin_schema(name, drop=True))


def _config(
    clean_env: pytest.MonkeyPatch, schema: str, *, caller_cap: Decimal = Decimal("2.00")
) -> AppConfig:
    config = live_config(clean_env)
    settings = config.settings.model_copy(update={"database_url": SecretStr(_schema_dsn(schema))})
    alice = dataclasses.replace(ALICE, daily_cap_usd=caller_cap)
    return dataclasses.replace(config, settings=settings, caller_keys=(alice,))


def _gateway_with_health(handler: Any) -> FakeGateway:
    def route(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/health/liveliness":
            return httpx.Response(200, json="I'm alive!")
        answer: httpx.Response = handler(req) if callable(handler) else handler
        return answer

    return FakeGateway(route)


def _posts(gateway: FakeGateway) -> list[httpx.Request]:
    return [r for r in gateway.requests if r.method == "POST"]


def test_live_api_run_replay_and_ledger_cost(clean_env: pytest.MonkeyPatch, schema: str) -> None:
    config = _config(clean_env, schema)
    gateway = _gateway_with_health(stub_litellm)
    with api_client(config, gateway_transport=httpx.MockTransport(gateway)) as client:
        ready = client.get("/health/ready", headers=auth())
        assert ready.status_code == 200
        assert ready.json()["checks"] == {
            "accepting_runs": "yes",
            "database": "ok",
            "gateway": "ok",
        }
        first = client.post("/v1/runs", json=body(), headers=run_headers())
        assert first.status_code == 200
        replay = client.post("/v1/runs", json=body(), headers=run_headers())
        conflict = client.post("/v1/runs", json=body(task="Other."), headers=run_headers())
        stored = client.get(f"/v1/runs/{first.json()['run_id']}", headers=auth())
    assert replay.status_code == 200
    assert replay.headers["idempotency-replayed"] == "true"
    assert replay.json() == first.json()
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_conflict"
    assert stored.status_code == 200
    assert stored.json() == first.json()
    assert len(_posts(gateway)) == 4  # one run, replay made zero model calls

    cost = PipelineResponse.model_validate_json(first.content).cost
    reservations = run_async(
        _query(schema, "SELECT estimate_usd, actual_usd FROM budget_reservations")
    )
    assert len(reservations) == 4
    assert cost.reconciliation_status == "reconciled"
    assert cost.estimated_usd == sum((r[0] for r in reservations), Decimal("0"))
    assert cost.actual_reported_usd == sum((r[1] for r in reservations), Decimal("0"))
    assert (cost.reserved_usd, cost.uncertain_usd, cost.budget_overrun) == (
        Decimal(0),
        Decimal(0),
        False,
    )
    keys = run_async(_query(schema, "SELECT caller_id, state FROM idempotency_keys"))
    assert keys == [("alice", "completed")]
    run_async(_journal_ok(schema))


def test_live_api_budget_cap_is_402_with_zero_gateway_calls(
    clean_env: pytest.MonkeyPatch, schema: str
) -> None:
    config = _config(clean_env, schema, caller_cap=Decimal("0.00000001"))
    gateway = _gateway_with_health(stub_litellm)
    with api_client(config, gateway_transport=httpx.MockTransport(gateway)) as client:
        response = client.post("/v1/runs", json=body(), headers=run_headers())
    assert response.status_code == 402
    assert response.json()["error"]["code"] == "budget_exceeded"
    assert _posts(gateway) == []
    assert run_async(_query(schema, "SELECT 1 FROM budget_reservations")) == []


def test_uncertain_cost_then_operator_settles_it(
    clean_env: pytest.MonkeyPatch, schema: str, capsys: pytest.CaptureFixture[str]
) -> None:
    config = _config(clean_env, schema)
    gateway = _gateway_with_health(status(500))
    with api_client(config, gateway_transport=httpx.MockTransport(gateway)) as client:
        response = client.post("/v1/runs", json=body(), headers=run_headers())
    assert response.status_code == 502
    parsed = PipelineResponse.model_validate_json(response.content)
    assert parsed.error is not None
    assert parsed.error.code == "tier_exhausted"
    rows = run_async(_query(schema, "SELECT reservation_id, estimate_usd FROM budget_reservations"))
    assert len(rows) == len(_posts(gateway)) == 3
    booked = sum((r[1] for r in rows), Decimal("0"))
    assert parsed.cost.reconciliation_status == "uncertain"
    assert parsed.cost.uncertain_usd == booked == parsed.cost.estimated_usd
    assert parsed.cost.actual_reported_usd == 0

    # Operator: list, dry-run, settle one at the invoice amount.
    clean_env.setenv("MOCK_LLM", "false")
    clean_env.setenv("DATABASE_URL", _schema_dsn(schema))
    capsys.readouterr()
    assert main(["settle-uncertain", "--list"]) == EXIT_OK
    listed = capsys.readouterr().out
    assert "uncertain reservations: 3" in listed
    target, estimate = rows[0]
    assert target in listed

    settle = ["settle-uncertain", "--reservation-id", target, "--actual-usd", "0.00123"]
    settle += ["--reason", "invoice INV-2026-12 line 4"]
    assert main([*settle, "--dry-run"]) == EXIT_OK
    assert "nothing changed" in capsys.readouterr().out
    status_sql = "SELECT status FROM budget_reservations WHERE reservation_id = %s"
    assert run_async(_query(schema, status_sql, (target,))) == [("uncertain",)]

    assert main(settle) == EXIT_OK
    assert "settled:" in capsys.readouterr().out
    after = run_async(
        _query(
            schema,
            "SELECT status, actual_usd, reason FROM budget_reservations WHERE reservation_id = %s",
            (target,),
        )
    )
    assert after == [("reconciled", Decimal("0.00123"), "invoice INV-2026-12 line 4")]
    run_row = run_async(_query(schema, "SELECT settled_usd, uncertain_usd FROM runs"))
    assert run_row == [(Decimal("0.00123"), booked - estimate)]
    actors = run_async(
        _query(schema, "SELECT actor FROM operation_ledger_events WHERE to_state = 'reconciled'")
    )
    assert actors == [("operator",)]
    run_async(_journal_ok(schema))

    # Settling twice, or an unknown id, changes nothing.
    assert main(settle) == EXIT_INVALID_REQUEST
    assert "not uncertain" in capsys.readouterr().err
    unknown = [
        "settle-uncertain",
        "--reservation-id",
        "nope",
        "--actual-usd",
        "0",
        "--reason",
        "x y z",
    ]
    assert main(unknown) == EXIT_INVALID_REQUEST
    run_async(_journal_ok(schema))


def test_readiness_reports_gateway_down(clean_env: pytest.MonkeyPatch, schema: str) -> None:
    config = _config(clean_env, schema)
    gateway = FakeGateway(httpx.ConnectError("refused"))
    with api_client(config, gateway_transport=httpx.MockTransport(gateway)) as client:
        response = client.get("/health/ready", headers=auth())
    assert response.status_code == 503
    assert response.json()["checks"] == {
        "accepting_runs": "yes",
        "database": "ok",
        "gateway": "unavailable",
    }
