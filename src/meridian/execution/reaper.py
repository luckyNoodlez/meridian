"""Two-pass deadlock-free async lease reaper (Meridian v4.1).

Uses plain unlocked candidate scans hitting ``idx_res_reap_reserved`` and
``idx_res_reap_executing`` (never locking ``budget_reservations`` ahead of
``exposure_projections``), followed per candidate by non-blocking
``pg_try_advisory_xact_lock(hashtextextended(operation_id, 0))``, canonical
lock order (``exposure_projections -> operations -> budget_reservations``),
and state/lease re-verification under lock.

* Pass 1 (``reserved``): releases expired undispatched reserves to ``released``
  and recomputes ``overcommitted_usd = GREATEST(0, exposure - cap_usd)``.
* Pass 2 (``executing``): moves expired executions to ``uncertain`` (never
  ``released``) and upserts ``quarantine_records`` without resetting
  ``replacement_operation_id`` or ``settlement_evidence_ref``.
* Never modifies ``adapter_health`` or ``adapter_incidents``.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any

import psycopg
from pydantic import BaseModel, Field

from meridian.execution.spending_gateway import ConnFactory

_ZERO = Decimal("0.00000000")


class ReapCandidate(BaseModel):
    """Unlocked snapshot of one expired reserved or executing operation."""

    operation_id: str
    run_id: str
    reservation_id: str
    virtual_key_id: int
    manifest_revision: str
    max_usd: Decimal
    workspace_epoch: int | None
    lease_expired_at: datetime


class ReapReport(BaseModel):
    """Summary IDs returned by one reaper sweep across both passes."""

    released_ids: list[str] = Field(default_factory=list)
    quarantined_ids: list[str] = Field(default_factory=list)
    skipped_ids: list[str] = Field(default_factory=list)


class Reaper:
    """Two-pass async lease reaper releasing undispatched reserves and quarantining executions."""

    def __init__(self, conn_factory: ConnFactory) -> None:
        self._conn_factory = conn_factory

    async def run_once(self) -> ReapReport:
        """Run Pass 1 (reserved) and Pass 2 (executing) as two separate sweeps."""
        released, skipped_1 = await self.reap_expired_reserved()
        quarantined, skipped_2 = await self.reap_expired_executing()
        return ReapReport(
            released_ids=released,
            quarantined_ids=quarantined,
            skipped_ids=[*skipped_1, *skipped_2],
        )

    async def reap_expired_reserved(self) -> tuple[list[str], list[str]]:
        """Release expired reserved operations after advisory lock, canonical lock, and re-check."""
        async with self._conn_factory() as conn:
            candidates = await self.fetch_expired_reserved_candidates(conn)
        released: list[str] = []
        skipped: list[str] = []
        for candidate in candidates:
            if await self._reap_single_reserved(candidate):
                released.append(candidate.operation_id)
            else:
                skipped.append(candidate.operation_id)
        return released, skipped

    async def reap_expired_executing(self) -> tuple[list[str], list[str]]:
        """Quarantine expired executing operations to uncertain and upsert quarantine_records."""
        async with self._conn_factory() as conn:
            candidates = await self.fetch_expired_executing_candidates(conn)
        quarantined: list[str] = []
        skipped: list[str] = []
        for candidate in candidates:
            if await self._reap_single_executing(candidate):
                quarantined.append(candidate.operation_id)
            else:
                skipped.append(candidate.operation_id)
        return quarantined, skipped

    async def fetch_expired_reserved_candidates(
        self,
        conn: psycopg.AsyncConnection[Any],
    ) -> list[ReapCandidate]:
        """Plain unlocked SELECT hitting ``idx_res_reap_reserved`` with ``br.is_legacy = false``."""
        cur = await conn.execute(
            "SELECT o.operation_id, o.run_id, br.reservation_id, br.virtual_key_id,"
            "       o.manifest_revision, br.max_usd, br.workspace_epoch,"
            "       br.admission_lease_expires_at AS lease_expired_at"
            " FROM operations o"
            " JOIN budget_reservations br ON br.operation_id = o.operation_id"
            " WHERE o.status = 'reserved'"
            "   AND br.status = 'reserved'"
            "   AND br.is_legacy = false"
            "   AND br.admission_lease_expires_at < now()"
        )
        rows = await cur.fetchall()
        return [
            ReapCandidate(
                operation_id=r[0],
                run_id=r[1],
                reservation_id=r[2],
                virtual_key_id=r[3],
                manifest_revision=r[4],
                max_usd=r[5],
                workspace_epoch=r[6],
                lease_expired_at=r[7],
            )
            for r in rows
        ]

    async def fetch_expired_executing_candidates(
        self,
        conn: psycopg.AsyncConnection[Any],
    ) -> list[ReapCandidate]:
        """Unlocked SELECT hitting ``idx_res_reap_executing`` with ``br.is_legacy = false``."""
        cur = await conn.execute(
            "SELECT o.operation_id, o.run_id, br.reservation_id, br.virtual_key_id,"
            "       o.manifest_revision, br.max_usd, br.workspace_epoch,"
            "       br.lease_expires_at AS lease_expired_at"
            " FROM operations o"
            " JOIN budget_reservations br ON br.operation_id = o.operation_id"
            " WHERE o.status = 'executing'"
            "   AND br.status = 'executing'"
            "   AND br.is_legacy = false"
            "   AND br.lease_expires_at < now()"
        )
        rows = await cur.fetchall()
        return [
            ReapCandidate(
                operation_id=r[0],
                run_id=r[1],
                reservation_id=r[2],
                virtual_key_id=r[3],
                manifest_revision=r[4],
                max_usd=r[5],
                workspace_epoch=r[6],
                lease_expired_at=r[7],
            )
            for r in rows
        ]

    async def _reap_single_reserved(self, candidate: ReapCandidate) -> bool:
        async with self._conn_factory() as conn, conn.transaction():
            cur = await conn.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                (candidate.operation_id,),
            )
            lock_row = await cur.fetchone()
            if lock_row is None or not bool(lock_row[0]):
                return False

            cur = await conn.execute(
                "SELECT scope_id, window_kind, window_start::text FROM operation_scopes"
                " WHERE operation_id = %s AND decision = 'admitted'"
                " ORDER BY scope_id, window_kind, window_start",
                (candidate.operation_id,),
            )
            scope_rows = await cur.fetchall()
            proj_rows: list[Any] = []
            if scope_rows:
                placeholders = ", ".join("(%s, %s, %s)" for _ in scope_rows)
                params: list[Any] = []
                for s_id, w_kind, w_start in scope_rows:
                    params.extend([s_id, w_kind, w_start])
                cur = await conn.execute(
                    f"SELECT scope_id, window_kind, window_start::text, cap_usd,"  # noqa: S608
                    f"       reconciled_usd, reserved_usd, uncertain_usd"
                    f" FROM exposure_projections"
                    f" WHERE (scope_id, window_kind, window_start) IN ({placeholders})"
                    f" ORDER BY scope_id, window_kind, window_start"
                    f" FOR UPDATE",
                    tuple(params),
                )
                proj_rows = list(await cur.fetchall())

            cur = await conn.execute(
                "SELECT status FROM operations WHERE operation_id = %s FOR UPDATE",
                (candidate.operation_id,),
            )
            op_row = await cur.fetchone()
            cur = await conn.execute(
                "SELECT status, caller_id, budget_date, max_usd, admission_lease_expires_at,"
                "       admission_lease_expires_at < now()"
                " FROM budget_reservations WHERE operation_id = %s FOR UPDATE",
                (candidate.operation_id,),
            )
            br_row = await cur.fetchone()
            if op_row is None or br_row is None:
                return False
            if op_row[0] != "reserved" or br_row[0] != "reserved" or not bool(br_row[5]):
                return False

            caller_id = str(br_row[1])
            budget_date = br_row[2]
            max_usd: Decimal = br_row[3]
            expired_at: datetime = br_row[4]

            await conn.execute(
                "UPDATE operations SET status = 'released', finalized_at = now(),"
                " updated_at = now() WHERE operation_id = %s",
                (candidate.operation_id,),
            )
            await conn.execute(
                "UPDATE budget_reservations"
                " SET status = 'released', actual_usd = NULL, uncertain_usd = NULL,"
                "     reason = 'admission_lease_expired', updated_at = now()"
                " WHERE operation_id = %s",
                (candidate.operation_id,),
            )
            for s_id, w_kind, w_start, cap_usd, rec_usd, res_usd, unc_usd in proj_rows:
                new_res = res_usd - max_usd
                exposure = (
                    (new_res + unc_usd)
                    if w_kind == "outstanding"
                    else (rec_usd + new_res + unc_usd)
                )
                await conn.execute(
                    "UPDATE exposure_projections"
                    " SET reserved_usd = %s, overcommitted_usd = %s, updated_at = now()"
                    " WHERE scope_id = %s AND window_kind = %s AND window_start = %s",
                    (new_res, max(_ZERO, exposure - cap_usd), s_id, w_kind, w_start),
                )
            await conn.execute(
                "INSERT INTO operation_ledger_events ("
                "  reservation_id, operation_id, run_id, caller_id, budget_date,"
                "  from_state, to_state, reserved_delta, reconciled_delta, uncertain_delta,"
                "  actor, kind, reason"
                ") VALUES (%s, %s, %s, %s, %s, 'reserved', 'released', %s, 0, 0,"
                " 'reaper', 'transition', 'admission_lease_expired')",
                (
                    candidate.reservation_id,
                    candidate.operation_id,
                    candidate.run_id,
                    caller_id,
                    budget_date,
                    -max_usd,
                ),
            )
            await conn.execute(
                "INSERT INTO reaper_log (operation_id, reservation_id, decision, lease_expired_at)"
                " VALUES (%s, %s, 'released', %s)",
                (candidate.operation_id, candidate.reservation_id, expired_at),
            )
            return True

    async def _reap_single_executing(self, candidate: ReapCandidate) -> bool:
        async with self._conn_factory() as conn, conn.transaction():
            cur = await conn.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                (candidate.operation_id,),
            )
            lock_row = await cur.fetchone()
            if lock_row is None or not bool(lock_row[0]):
                return False

            cur = await conn.execute(
                "SELECT scope_id, window_kind, window_start::text FROM operation_scopes"
                " WHERE operation_id = %s AND decision = 'admitted'"
                " ORDER BY scope_id, window_kind, window_start",
                (candidate.operation_id,),
            )
            scope_rows = await cur.fetchall()
            proj_rows: list[Any] = []
            if scope_rows:
                placeholders = ", ".join("(%s, %s, %s)" for _ in scope_rows)
                params: list[Any] = []
                for s_id, w_kind, w_start in scope_rows:
                    params.extend([s_id, w_kind, w_start])
                cur = await conn.execute(
                    f"SELECT scope_id, window_kind, window_start::text, reserved_usd, uncertain_usd"  # noqa: S608
                    f" FROM exposure_projections"
                    f" WHERE (scope_id, window_kind, window_start) IN ({placeholders})"
                    f" ORDER BY scope_id, window_kind, window_start"
                    f" FOR UPDATE",
                    tuple(params),
                )
                proj_rows = list(await cur.fetchall())

            cur = await conn.execute(
                "SELECT status, manifest_revision FROM operations"
                " WHERE operation_id = %s FOR UPDATE",
                (candidate.operation_id,),
            )
            op_row = await cur.fetchone()
            cur = await conn.execute(
                "SELECT status, caller_id, budget_date, max_usd, lease_expires_at,"
                "       lease_expires_at < now()"
                " FROM budget_reservations WHERE operation_id = %s FOR UPDATE",
                (candidate.operation_id,),
            )
            br_row = await cur.fetchone()
            if op_row is None or br_row is None:
                return False
            if op_row[0] != "executing" or br_row[0] != "executing" or not bool(br_row[5]):
                return False

            manifest_revision = str(op_row[1])
            caller_id = str(br_row[1])
            budget_date = br_row[2]
            max_usd: Decimal = br_row[3]
            expired_at: datetime = br_row[4]

            await conn.execute(
                "UPDATE operations SET status = 'uncertain', finalized_at = NULL,"
                " updated_at = now()"
                " WHERE operation_id = %s",
                (candidate.operation_id,),
            )
            await conn.execute(
                "UPDATE budget_reservations"
                " SET status = 'uncertain', uncertain_usd = max_usd, actual_usd = NULL,"
                "     reason = 'execution_lease_expired', updated_at = now()"
                " WHERE operation_id = %s",
                (candidate.operation_id,),
            )
            for s_id, w_kind, w_start, res_usd, unc_usd in proj_rows:
                await conn.execute(
                    "UPDATE exposure_projections"
                    " SET reserved_usd = %s, uncertain_usd = %s, updated_at = now()"
                    " WHERE scope_id = %s AND window_kind = %s AND window_start = %s",
                    (res_usd - max_usd, unc_usd + max_usd, s_id, w_kind, w_start),
                )
            await conn.execute(
                "INSERT INTO operation_ledger_events ("
                "  reservation_id, operation_id, run_id, caller_id, budget_date,"
                "  from_state, to_state, reserved_delta, reconciled_delta, uncertain_delta,"
                "  actor, kind, reason"
                ") VALUES (%s, %s, %s, %s, %s, 'executing', 'uncertain', %s, 0, %s,"
                " 'reaper', 'transition', 'execution_lease_expired')",
                (
                    candidate.reservation_id,
                    candidate.operation_id,
                    candidate.run_id,
                    caller_id,
                    budget_date,
                    -max_usd,
                    max_usd,
                ),
            )
            await conn.execute(
                "INSERT INTO reaper_log (operation_id, reservation_id, decision, lease_expired_at)"
                " VALUES (%s, %s, 'quarantined', %s)",
                (candidate.operation_id, candidate.reservation_id, expired_at),
            )
            # Reissue re-entry safe: keep replacement_operation_id and
            # settlement_evidence_ref untouched.
            await conn.execute(
                "INSERT INTO quarantine_records ("
                "  operation_id, run_id, manifest_revision, quarantined_at"
                ")"
                " VALUES (%s, %s, %s, now())"
                " ON CONFLICT (operation_id) DO UPDATE"
                "   SET quarantined_at = now(),"
                "       disposition = NULL,"
                "       decided_at = NULL",
                (candidate.operation_id, candidate.run_id, manifest_revision),
            )
            return True
