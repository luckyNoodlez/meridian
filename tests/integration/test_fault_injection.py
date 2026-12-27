"""PostgreSQL 16 fault-injection tests for Meridian v4.1 (5.1, 5.10, 5.12, 5.13a-c + more)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg
import pytest
from psycopg import sql
from psycopg_pool import AsyncConnectionPool

from meridian.execution.reaper import Reaper
from meridian.execution.spending_gateway import (
    IllegalStateTransitionError,
    OperationRequest,
    ProviderResponse,
    ProviderUsage,
    SettlementConflictError,
    SpendingGateway,
)
from meridian.execution.workspace_fencing import WorkspaceFencer
from meridian.persistence.migrate import migrate
from meridian.persistence.postgres_store import PostgresDatabase, run_async
from tests.conftest import POSTGRES_TEST_DSN
from tests.stub_provider import StubHttpServer, StubProviderAdapter

pytestmark = pytest.mark.postgres


def _dsn() -> str:
    assert POSTGRES_TEST_DSN is not None
    return POSTGRES_TEST_DSN


@asynccontextmanager
async def pg_schema_env() -> AsyncIterator[tuple[AsyncConnectionPool[Any], str, str]]:
    """Create throwaway schema, run 0001 + 0002 migrations, yield (pool, dsn, schema)."""
    schema = f"meridian_v4_{uuid.uuid4().hex[:12]}"
    admin = await PostgresDatabase.open(_dsn(), min_size=1, max_size=1)
    try:
        async with admin.connection() as conn:
            await conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        migrator = await PostgresDatabase.open(_dsn(), schema=schema, min_size=1, max_size=1)
        try:
            await migrate(migrator)
        finally:
            await migrator.close()
        pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
            _dsn(),
            open=False,
            kwargs={"options": f"-c search_path={schema},public"},
            min_size=1,
            max_size=25,
        )
        await pool.open(wait=True, timeout=10.0)
        try:
            yield pool, _dsn(), schema
        finally:
            await pool.close()
    finally:
        async with admin.connection() as conn:
            await conn.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema))
            )
        await admin.close()


async def _seed_base(
    pool: AsyncConnectionPool[Any],
    *,
    daily_cap: Decimal = Decimal("0.50"),
    monthly_cap: Decimal = Decimal("10.00"),
    outstanding_cap: Decimal = Decimal("10.00"),
    run_id: str = "run-1",
    manifest_revision: str = "rev-1",
    adapter: str = "fake",
) -> int:
    async with pool.connection() as conn, conn.transaction():
        await conn.execute(
            "INSERT INTO teams (team_id, outstanding_cap_usd) VALUES ('t1', %s)",
            (outstanding_cap,),
        )
        cur = await conn.execute(
            "INSERT INTO virtual_keys (team_id, daily_cap_usd, monthly_cap_usd)"
            " VALUES ('t1', %s, %s) RETURNING virtual_key_id",
            (daily_cap, monthly_cap),
        )
        vk_row = await cur.fetchone()
        assert vk_row is not None
        vk_id = int(vk_row[0])
        await conn.execute(
            "INSERT INTO adapter_health (adapter, state) VALUES (%s, 'active')",
            (adapter,),
        )
        await conn.execute(
            "INSERT INTO runs ("
            "  run_id, caller_id, budget_date, mode, status, cap_usd,"
            "  task_sha256, pricing_version, expires_at"
            ") VALUES (%s, %s, (now() AT TIME ZONE 'UTC')::date, 'full', 'running', 10.00,"
            "          %s, 'p1', %s)",
            (run_id, f"vk:{vk_id}", "0" * 64, datetime.now(UTC) + timedelta(days=1)),
        )
        await conn.execute(
            "INSERT INTO run_manifests (run_id, manifest_revision, base_commit)"
            " VALUES (%s, %s, 'deadbeef')",
            (run_id, manifest_revision),
        )
        return vk_id


def _req(
    vk_id: int,
    *,
    op_seq: int = 1,
    max_usd: Decimal = Decimal("0.01000000"),
    adapter: str = "fake",
    run_id: str = "run-1",
    stage_id: str = "s1",
    workspace_epoch: int | None = None,
    idempotency_key: str | None = None,
) -> OperationRequest:
    return OperationRequest(
        run_id=run_id,
        stage_id=stage_id,
        role="executor",
        op_seq=op_seq,
        virtual_key_id=vk_id,
        request_hash=f"hash-{op_seq}",
        adapter=adapter,
        provider="stub",
        model="stub-model",
        pricing_version="p1",
        manifest_revision="rev-1",
        max_usd=max_usd,
        max_output_tokens=200,
        workspace_epoch=workspace_epoch,
        idempotency_key=idempotency_key,
    )


async def _scalar(pool: AsyncConnectionPool[Any], query: str, params: tuple[Any, ...] = ()) -> Any:
    async with pool.connection() as conn:
        cur = await conn.execute(query, params)
        row = await cur.fetchone()
    assert row is not None
    return row[0]


# --------------------------------------------------------------------------- 5.1
def test_concurrent_admission_against_cap() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, _, _):
            vk_id = await _seed_base(pool, daily_cap=Decimal("0.50"))
            gateway = SpendingGateway(pool.connection, {})
            reqs = [_req(vk_id, op_seq=i) for i in range(1, 101)]
            results = await asyncio.gather(
                *(gateway.admit(r) for r in reqs), return_exceptions=True
            )
            errors = [r for r in results if isinstance(r, BaseException)]
            assert errors == []
            admitted = [
                r for r in results if not isinstance(r, BaseException) and r.status == "admitted"
            ]
            denied = [
                r for r in results if not isinstance(r, BaseException) and r.status == "denied"
            ]
            assert len(admitted) == 50
            assert len(denied) == 50
            assert (
                await _scalar(
                    pool,
                    "SELECT count(*) FROM operations"
                    " WHERE status='reserved' AND finalized_at IS NULL",
                )
                == 50
            )
            assert (
                await _scalar(
                    pool,
                    "SELECT count(*) FROM operations"
                    " WHERE status='denied' AND finalized_at IS NOT NULL",
                )
                == 50
            )
            assert (
                await _scalar(
                    pool,
                    "SELECT count(*) FROM budget_reservations"
                    " WHERE status='reserved' AND is_legacy=false",
                )
                == 50
            )
            assert await _scalar(
                pool, "SELECT reserved_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.50000000")
            assert await _scalar(
                pool, "SELECT overcommitted_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.00000000")
            assert await _scalar(
                pool,
                "SELECT reconciled_usd FROM exposure_projections WHERE window_kind='outstanding'",
            ) == Decimal("0.00000000")
            assert await _scalar(
                pool,
                "SELECT reserved_usd FROM exposure_projections WHERE window_kind='outstanding'",
            ) == Decimal("0.50000000")
            assert (
                await _scalar(
                    pool,
                    "SELECT count(*) FROM operation_scopes"
                    " WHERE window_kind='daily' AND decision='admitted'",
                )
                == 50
            )
            assert (
                await _scalar(
                    pool,
                    "SELECT count(*) FROM operation_scopes"
                    " WHERE window_kind='daily' AND decision='denied'",
                )
                == 50
            )
            assert await _scalar(
                pool, "SELECT SUM(reserved_delta) FROM operation_ledger_events"
            ) == Decimal("0.50000000")

    run_async(body())


# --------------------------------------------------------------------------- 5.10
def test_provider_overcharge_halts_adapter() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, _, _):
            vk_id = await _seed_base(
                pool,
                daily_cap=Decimal("0.15"),
                monthly_cap=Decimal("5.00"),
                outstanding_cap=Decimal("5.00"),
            )
            gateway = SpendingGateway(pool.connection, {})
            adm = await gateway.admit(_req(vk_id, op_seq=1, max_usd=Decimal("0.10000000")))
            assert adm.status == "admitted"
            await gateway.claim_executing(adm.operation_id)
            rec = await gateway.reconcile(
                adm.operation_id,
                Decimal("0.25000000"),
                settlement_key="sk-over-1",
            )
            assert rec.adapter_halted is True
            assert rec.incident_kinds == ["overcharge"]
            # Simulate process restart with fresh gateway + non-destructive seed.
            restarted = SpendingGateway(pool.connection, {})
            async with pool.connection() as conn, conn.transaction():
                await restarted.seed_adapter_health(conn, ["fake"])
            adm2 = await restarted.admit(_req(vk_id, op_seq=2, max_usd=Decimal("0.01000000")))
            assert adm2.status == "adapter_halted"
            assert await _scalar(pool, "SELECT count(*) FROM budget_reservations") == 1
            assert (
                await _scalar(pool, "SELECT state FROM adapter_health WHERE adapter='fake'")
                == "halted"
            )
            assert (
                await _scalar(pool, "SELECT halt_reason FROM adapter_health WHERE adapter='fake'")
                == "overcharge"
            )
            assert (
                await _scalar(
                    pool, "SELECT count(*) FROM adapter_incidents WHERE kind='overcharge'"
                )
                == 1
            )
            assert await _scalar(
                pool, "SELECT reconciled_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.25000000")
            assert await _scalar(
                pool, "SELECT overcommitted_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.10000000")
            assert await _scalar(
                pool,
                "SELECT reconciled_usd FROM exposure_projections WHERE window_kind='outstanding'",
            ) == Decimal("0.00000000")
            assert (
                await _scalar(
                    pool,
                    "SELECT finalized_at IS NOT NULL FROM operations WHERE operation_id=%s",
                    (adm.operation_id,),
                )
                is True
            )

    run_async(body())


# --------------------------------------------------------------------------- 5.12
def test_double_reconciliation_idempotent() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, _, _):
            vk_id = await _seed_base(pool, daily_cap=Decimal("5.00"))
            gateway = SpendingGateway(pool.connection, {})
            o1 = await gateway.admit(_req(vk_id, op_seq=1, max_usd=Decimal("1.00000000")))
            o2 = await gateway.admit(_req(vk_id, op_seq=2, max_usd=Decimal("1.00000000")))
            await gateway.claim_executing(o1.operation_id)
            await gateway.claim_executing(o2.operation_id)
            await gateway.mark_uncertain(o1.operation_id, reason="timeout")
            await gateway.mark_uncertain(o2.operation_id, reason="timeout")

            r1 = await gateway.reconcile(
                o1.operation_id,
                Decimal("0.80000000"),
                settlement_key="sk-1",
                evidence_ref="inv-2026-12.csv",
            )
            assert r1.idempotent_noop is False
            r1_dup = await gateway.reconcile(
                o1.operation_id,
                Decimal("0.80000000"),
                settlement_key="sk-1",
                evidence_ref="inv-2026-12.csv",
            )
            assert r1_dup.idempotent_noop is True
            with pytest.raises(SettlementConflictError):
                await gateway.reconcile(
                    o1.operation_id,
                    Decimal("0.99000000"),
                    settlement_key="sk-1",
                    evidence_ref="inv-2026-12.csv",
                )
            r2 = await gateway.reconcile(
                o2.operation_id,
                Decimal("0.60000000"),
                settlement_key="sk-2",
                evidence_ref="inv-2026-12.csv",
            )
            assert r2.idempotent_noop is False
            assert (
                await _scalar(
                    pool, "SELECT count(*) FROM operation_ledger_events WHERE settlement_key='sk-1'"
                )
                == 1
            )
            assert (
                await _scalar(
                    pool, "SELECT count(*) FROM operation_ledger_events WHERE settlement_key='sk-2'"
                )
                == 1
            )
            assert await _scalar(
                pool, "SELECT reconciled_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("1.40000000")
            assert await _scalar(
                pool, "SELECT uncertain_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.00000000")
            assert await _scalar(
                pool,
                "SELECT reconciled_usd FROM exposure_projections WHERE window_kind='outstanding'",
            ) == Decimal("0.00000000")
            assert await _scalar(
                pool,
                "SELECT uncertain_usd FROM exposure_projections WHERE window_kind='outstanding'",
            ) == Decimal("0.00000000")

    run_async(body())


# --------------------------------------------------------------------------- 5.13a
def test_wal_before_socket_a_second_connection_sees_executing() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, dsn, schema):
            vk_id = await _seed_base(pool, daily_cap=Decimal("5.00"))
            observed: dict[str, Any] = {}

            async def probe_db(_payload: dict[str, Any]) -> None:
                async with await psycopg.AsyncConnection.connect(
                    dsn, options=f"-c search_path={schema},public"
                ) as second:
                    cur = await second.execute(
                        "SELECT o.status, br.status, br.lease_expires_at"
                        " FROM operations o JOIN budget_reservations br"
                        " ON br.operation_id = o.operation_id"
                    )
                    row = await cur.fetchone()
                    assert row is not None
                    observed["op_status"] = row[0]
                    observed["br_status"] = row[1]
                    observed["lease"] = row[2]

            async with StubHttpServer(on_request=probe_db) as server:
                adapter = StubProviderAdapter(server, price_per_token=Decimal("0.001"))
                gateway = SpendingGateway(pool.connection, {"fake": adapter})
                res = await gateway.execute_operation(
                    _req(vk_id, op_seq=1, max_usd=Decimal("1.00000000"))
                )
                assert server.request_count == 1
                assert res.actual_usd == Decimal("0.15000000")
            assert observed["op_status"] == "executing"
            assert observed["br_status"] == "executing"
            assert observed["lease"] is not None
            assert await _scalar(pool, "SELECT status FROM operations") == "reconciled"

    run_async(body())


# --------------------------------------------------------------------------- 5.13b
def test_wal_before_socket_b_failed_commit_no_send() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, _, _):
            vk_id = await _seed_base(pool, daily_cap=Decimal("5.00"))
            async with StubHttpServer() as server:
                adapter = StubProviderAdapter(server)
                # Force claim_executing commit failure via a deferred trigger.
                async with pool.connection() as conn, conn.transaction():
                    await conn.execute(
                        """
                        CREATE OR REPLACE FUNCTION fail_exec_commit() RETURNS trigger
                        LANGUAGE plpgsql AS $$
                        BEGIN
                            IF NEW.status = 'executing' THEN
                                RAISE EXCEPTION 'injected commit failure';
                            END IF;
                            RETURN NEW;
                        END;
                        $$;
                        CREATE CONSTRAINT TRIGGER trg_fail_exec
                            AFTER UPDATE OF status ON budget_reservations
                            DEFERRABLE INITIALLY DEFERRED
                            FOR EACH ROW EXECUTE FUNCTION fail_exec_commit();
                        """
                    )
                gateway = SpendingGateway(pool.connection, {"fake": adapter})
                with pytest.raises(psycopg.DatabaseError, match="injected commit failure"):
                    await gateway.execute_operation(
                        _req(vk_id, op_seq=1, max_usd=Decimal("0.20000000"))
                    )
                assert server.request_count == 0
                assert await _scalar(pool, "SELECT status FROM operations") == "reserved"
                assert await _scalar(pool, "SELECT status FROM budget_reservations") == "reserved"
                assert (
                    await _scalar(pool, "SELECT lease_expires_at FROM budget_reservations") is None
                )
                assert await _scalar(
                    pool, "SELECT reserved_usd FROM exposure_projections WHERE window_kind='daily'"
                ) == Decimal("0.20000000")
                assert await _scalar(
                    pool, "SELECT uncertain_usd FROM exposure_projections WHERE window_kind='daily'"
                ) == Decimal("0.00000000")

    run_async(body())


# --------------------------------------------------------------------------- 5.13c
def test_wal_before_socket_c_pass1_pass2_split() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, _, _):
            vk_id = await _seed_base(
                pool,
                daily_cap=Decimal("0.20000000"),
                monthly_cap=Decimal("5.00"),
                outstanding_cap=Decimal("5.00"),
            )
            gateway = SpendingGateway(pool.connection, {})
            reaper = Reaper(pool.connection)
            o1 = await gateway.admit(_req(vk_id, op_seq=1, max_usd=Decimal("0.10000000")))
            o2 = await gateway.admit(_req(vk_id, op_seq=2, max_usd=Decimal("0.10000000")))
            await gateway.claim_executing(o2.operation_id)

            async with pool.connection() as conn, conn.transaction():
                await conn.execute(
                    "UPDATE virtual_keys SET daily_cap_usd = 0.15 WHERE virtual_key_id = %s",
                    (vk_id,),
                )
                await conn.execute(
                    "UPDATE exposure_projections SET cap_usd = 0.15, overcommitted_usd = 0.05"
                    " WHERE window_kind = 'daily'"
                )
                await conn.execute(
                    "UPDATE budget_reservations"
                    " SET admission_lease_expires_at = now() - interval '5 minutes'"
                    " WHERE operation_id = %s",
                    (o1.operation_id,),
                )
                await conn.execute(
                    "UPDATE budget_reservations SET lease_expires_at = now() - interval '5 minutes'"
                    " WHERE operation_id = %s",
                    (o2.operation_id,),
                )

            report1 = await reaper.run_once()
            assert o1.operation_id in report1.released_ids
            assert o2.operation_id in report1.quarantined_ids
            assert (
                await _scalar(
                    pool, "SELECT status FROM operations WHERE operation_id=%s", (o1.operation_id,)
                )
                == "released"
            )
            assert (
                await _scalar(
                    pool,
                    "SELECT finalized_at IS NOT NULL FROM operations WHERE operation_id=%s",
                    (o1.operation_id,),
                )
                is True
            )
            assert (
                await _scalar(
                    pool, "SELECT status FROM operations WHERE operation_id=%s", (o2.operation_id,)
                )
                == "uncertain"
            )
            assert await _scalar(
                pool,
                "SELECT uncertain_usd FROM budget_reservations WHERE operation_id=%s",
                (o2.operation_id,),
            ) == Decimal("0.10000000")
            assert await _scalar(
                pool, "SELECT reserved_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.00000000")
            assert await _scalar(
                pool, "SELECT uncertain_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.10000000")
            assert await _scalar(
                pool, "SELECT overcommitted_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.00000000")

            report2 = await reaper.run_once()
            assert report2.released_ids == []
            assert report2.quarantined_ids == []

            # Simulate reissue re-entry on O2 -> lease expires again ->
            # quarantine ON CONFLICT DO UPDATE.
            async with pool.connection() as conn, conn.transaction():
                await conn.execute(
                    "UPDATE operations SET status = 'executing' WHERE operation_id = %s",
                    (o2.operation_id,),
                )
                await conn.execute(
                    "UPDATE budget_reservations SET status = 'executing', uncertain_usd = NULL,"
                    " lease_expires_at = now() - interval '1 minute' WHERE operation_id = %s",
                    (o2.operation_id,),
                )
                await conn.execute(
                    "UPDATE quarantine_records SET disposition = 'reissue', decided_at = now()"
                    " WHERE operation_id = %s",
                    (o2.operation_id,),
                )
                await conn.execute(
                    "UPDATE exposure_projections"
                    " SET reserved_usd = reserved_usd + 0.10, uncertain_usd = uncertain_usd - 0.10"
                )
            report3 = await reaper.run_once()
            assert o2.operation_id in report3.quarantined_ids
            assert (
                await _scalar(
                    pool,
                    "SELECT disposition FROM quarantine_records WHERE operation_id=%s",
                    (o2.operation_id,),
                )
                is None
            )
            assert (
                await _scalar(
                    pool,
                    "SELECT count(*) FROM reaper_log"
                    " WHERE operation_id=%s AND decision='quarantined'",
                    (o2.operation_id,),
                )
                == 2
            )

    run_async(body())


# ------------------------------------------------------------------ extra required invariants
def test_streaming_disconnect_stays_uncertain() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, _, _):
            vk_id = await _seed_base(pool, daily_cap=Decimal("5.00"))
            async with StubHttpServer(disconnect_stream=True) as server:
                adapter = StubProviderAdapter(server)
                gateway = SpendingGateway(pool.connection, {"fake": adapter})
                with pytest.raises(IllegalStateTransitionError, match="missing usage"):
                    await gateway.execute_operation(
                        _req(vk_id, op_seq=1, max_usd=Decimal("0.50000000")),
                        stream=True,
                    )
                assert server.last_payload is not None
                assert server.last_payload["stream_options"] == {"include_usage": True}
                assert await _scalar(pool, "SELECT status FROM operations") == "uncertain"
                assert await _scalar(
                    pool, "SELECT uncertain_usd FROM budget_reservations"
                ) == Decimal("0.50000000")

    run_async(body())


def test_cap_decrease_preserves_existing_exposure_and_rebuild_math() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, _, _):
            vk_id = await _seed_base(pool, daily_cap=Decimal("1.00"))
            gateway = SpendingGateway(pool.connection, {})
            await gateway.admit(_req(vk_id, op_seq=1, max_usd=Decimal("0.60000000")))
            async with pool.connection() as conn, conn.transaction():
                # Allow temporary $0.00 cap freeze!
                await conn.execute(
                    "UPDATE virtual_keys SET daily_cap_usd = 0.25 WHERE virtual_key_id = %s",
                    (vk_id,),
                )
            denied = await gateway.admit(_req(vk_id, op_seq=2, max_usd=Decimal("0.10000000")))
            assert denied.status == "denied"
            assert await _scalar(
                pool, "SELECT overcommitted_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.35000000")
            # Rebuild function must agree (GREATEST(0, exposure - cap), not cap - exposure).
            async with pool.connection() as conn, conn.transaction():
                await conn.execute("SELECT rebuild_exposure_projections()")
            assert await _scalar(
                pool, "SELECT overcommitted_usd FROM exposure_projections WHERE window_kind='daily'"
            ) == Decimal("0.35000000")

    run_async(body())


def test_atomic_replace_savepoint_rollback_and_stale_late_completion() -> None:
    async def body() -> None:
        async with pg_schema_env() as (pool, _, _):
            vk_id = await _seed_base(pool, daily_cap=Decimal("1.00"))
            async with StubHttpServer() as server:
                adapter = StubProviderAdapter(server, price_per_token=Decimal("0.001"))
                gateway = SpendingGateway(pool.connection, {"fake": adapter})
                fencer = WorkspaceFencer(pool.connection, gateway)

                o1 = await gateway.admit(_req(vk_id, op_seq=1, max_usd=Decimal("0.60000000")))
                async with pool.connection() as conn, conn.transaction():
                    epoch1 = await fencer.allocate_initial_epoch(
                        conn,
                        run_id="run-1",
                        stage_id="s1",
                        manifest_revision="rev-1",
                        operation_id=o1.operation_id,
                    )
                    await conn.execute(
                        "UPDATE operations SET workspace_epoch = %s WHERE operation_id = %s",
                        (epoch1, o1.operation_id),
                    )
                await gateway.claim_executing(o1.operation_id)
                await gateway.mark_uncertain(o1.operation_id, reason="timeout")
                async with pool.connection() as conn, conn.transaction():
                    await conn.execute(
                        "INSERT INTO quarantine_records (operation_id, run_id, manifest_revision)"
                        " VALUES (%s, 'run-1', 'rev-1')",
                        (o1.operation_id,),
                    )

                # Idempotent receiver must escalate (use reissue() instead of replace()).
                idem_rep = await fencer.replace(
                    o1.operation_id,
                    _req(vk_id, op_seq=2, max_usd=Decimal("0.20000000"), idempotency_key="ik-idem"),
                    receiver_idempotency_valid=True,
                    stage_allows_replacement=True,
                    duplicate_effects_harmful=False,
                )
                assert idem_rep.status == "escalated"
                assert idem_rep.reason == "use_reissue_for_idempotent_receiver"
                assert await _scalar(pool, "SELECT current_epoch_id FROM workspace_heads") == epoch1

                # Denied replace ($0.60 already used, asking $0.60 > $1.00 cap)
                # rolls back savepoint.
                denied_rep = await fencer.replace(
                    o1.operation_id,
                    _req(vk_id, op_seq=2, max_usd=Decimal("0.60000000"), idempotency_key="ik-2"),
                    receiver_idempotency_valid=False,
                    stage_allows_replacement=True,
                    duplicate_effects_harmful=False,
                )
                assert denied_rep.status == "escalated"
                assert await _scalar(pool, "SELECT current_epoch_id FROM workspace_heads") == epoch1
                assert (
                    await _scalar(
                        pool,
                        "SELECT disposition FROM quarantine_records WHERE operation_id=%s",
                        (o1.operation_id,),
                    )
                    is None
                )

                # Allowed replace ($0.20 fits inside remaining $0.40) swaps epoch atomically.
                ok_rep = await fencer.replace(
                    o1.operation_id,
                    _req(vk_id, op_seq=2, max_usd=Decimal("0.20000000"), idempotency_key="ik-3"),
                    receiver_idempotency_valid=False,
                    stage_allows_replacement=True,
                    duplicate_effects_harmful=False,
                )
                assert ok_rep.status == "replaced"
                assert ok_rep.new_epoch_id is not None
                assert ok_rep.new_epoch_id != epoch1

                # Late completion from old epoch settles spend and refuses stale publication.
                late = await gateway.on_late_completion(
                    o1.operation_id,
                    ProviderResponse(
                        usage=ProviderUsage(
                            input_tokens=10,
                            output_tokens=10,
                            provider_request_id="late-1",
                            provider_status="completed",
                        ),
                        latency_ms=5,
                    ),
                    evidence_ref="late.csv",
                )
                assert late.publication_refused is True
                assert late.refusal_reason == "epoch_mismatch"
                assert (
                    await _scalar(
                        pool,
                        "SELECT count(*) FROM refused_publications WHERE operation_id=%s",
                        (o1.operation_id,),
                    )
                    == 1
                )

    run_async(body())


# --------------------------------------------------------------------------- 5.2
def test_crash_before_dispatch_reaper_releases() -> None:
    """5.2: reserved op whose admission lease expired without dispatch is released."""

    async def body() -> None:
        async with pg_schema_env() as (pool, _dsn_val, _schema):
            vk_id = await _seed_base(pool, daily_cap=Decimal("1.00"))
            gateway = SpendingGateway(pool.connection, {})
            reaper = Reaper(pool.connection)

            adm = await gateway.admit(_req(vk_id, op_seq=1, max_usd=Decimal("0.20000000")))
            assert adm.status == "admitted"
            assert adm.operation_status == "reserved"

            async with pool.connection() as conn, conn.transaction():
                await conn.execute(
                    "UPDATE budget_reservations"
                    " SET admission_lease_expires_at = now() - interval '5 minutes'"
                    " WHERE operation_id = %s",
                    (adm.operation_id,),
                )

            report = await reaper.run_once()
            assert adm.operation_id in report.released_ids
            assert report.quarantined_ids == []

            assert (
                await _scalar(
                    pool,
                    "SELECT status FROM operations WHERE operation_id = %s",
                    (adm.operation_id,),
                )
                == "released"
            )
            assert (
                await _scalar(
                    pool,
                    "SELECT finalized_at IS NOT NULL FROM operations WHERE operation_id = %s",
                    (adm.operation_id,),
                )
                is True
            )
            assert await _scalar(
                pool,
                "SELECT reserved_usd FROM exposure_projections"
                " WHERE scope_id = %s AND window_kind = 'daily'",
                (f"vk:{vk_id}",),
            ) == Decimal("0")

    run_async(body())


# --------------------------------------------------------------------------- 5.3
def test_acceptance_before_lost_reply_stays_uncertain() -> None:
    """5.3: executing op whose reply is lost stays uncertain with full max_usd."""

    async def body() -> None:
        async with pg_schema_env() as (pool, _dsn_val, _schema):
            vk_id = await _seed_base(pool, daily_cap=Decimal("1.00"))
            gateway = SpendingGateway(pool.connection, {})

            adm = await gateway.admit(_req(vk_id, op_seq=1, max_usd=Decimal("0.25000000")))
            assert adm.status == "admitted"
            await gateway.claim_executing(adm.operation_id)

            await gateway.mark_uncertain(adm.operation_id, reason="lost_reply_after_send")

            assert (
                await _scalar(
                    pool,
                    "SELECT status FROM operations WHERE operation_id = %s",
                    (adm.operation_id,),
                )
                == "uncertain"
            )
            assert (
                await _scalar(
                    pool,
                    "SELECT finalized_at IS NULL FROM operations WHERE operation_id = %s",
                    (adm.operation_id,),
                )
                is True
            )
            assert await _scalar(
                pool,
                "SELECT uncertain_usd FROM budget_reservations WHERE operation_id = %s",
                (adm.operation_id,),
            ) == Decimal("0.25000000")
            assert await _scalar(
                pool,
                "SELECT uncertain_usd FROM exposure_projections"
                " WHERE scope_id = %s AND window_kind = 'daily'",
                (f"vk:{vk_id}",),
            ) == Decimal("0.25000000")

    run_async(body())


# --------------------------------------------------------------------------- 5.4
def test_duplicate_admission_returns_stored_disposition_no_double_reserve() -> None:
    """5.4: duplicate admit() with same identity does not double-reserve."""

    async def body() -> None:
        async with pg_schema_env() as (pool, _dsn_val, _schema):
            vk_id = await _seed_base(pool, daily_cap=Decimal("1.00"))
            gateway = SpendingGateway(pool.connection, {})

            req = _req(vk_id, op_seq=1, max_usd=Decimal("0.20000000"))
            first = await gateway.admit(req)
            assert first.status == "admitted"

            second = await gateway.admit(req)
            assert second.operation_id == first.operation_id
            assert second.operation_status == "reserved"
            assert second.status != "denied"

            assert (
                await _scalar(
                    pool,
                    "SELECT count(*) FROM budget_reservations WHERE operation_id = %s",
                    (first.operation_id,),
                )
                == 1
            )
            assert await _scalar(
                pool,
                "SELECT reserved_usd FROM exposure_projections"
                " WHERE scope_id = %s AND window_kind = 'daily'",
                (f"vk:{vk_id}",),
            ) == Decimal("0.20000000")

    run_async(body())
