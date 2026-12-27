"""Meridian v4.1 authoritative SpendingGateway.

Enforces:
* Fail-closed adapter health check (``state IS DISTINCT FROM 'active'``).
* Canonical global lock order (never holding locks across HTTP I/O):
  ``teams -> virtual_keys -> exposure_projections (sorted) -> workspace_heads
  -> operations -> budget_reservations -> quarantine_records``.
* WAL-before-socket: ``claim_executing()`` commits ``reserved -> executing``
  with ``lease_expires_at`` in its own transaction before opening any socket.
* Idempotent, conflict-checked ``reconcile()`` and ``on_late_completion()``
  using unique ``settlement_key`` and non-unique ``evidence_ref``.
* Persistent adapter halts on ``overcharge`` or ``token_anomaly`` (never in
  ``reaper.py``).
* Single ``reissue_dispatch()`` contract: re-sends under the SAME
  ``operation_id``, reservation, and epoch ONLY. Synchronous calls without
  provider submission idempotency keys remain ``uncertain`` unless an operator
  explicitly opts into a runbook override (``allow_sync_reissue_runbook=True``).
  Allocating a new ``operation_id`` and epoch belongs exclusively to
  ``WorkspaceFencer.replace()``.
* Live 2026 LLM adapter safety helpers: ``max_retries: Literal[0] = 0``,
  ``stream_options={"include_usage": True}``, prompt-cache write reservation
  (``2.0x`` default / ``1.25x`` only when strictly pinned to ``5m``),
  billable ``status == "incomplete"``, and secret scrubbing before persistence.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from decimal import ROUND_CEILING, Decimal
from typing import Any, Literal, Protocol

import psycopg
from pydantic import BaseModel, Field

from meridian.guards.detectors import scrub_secrets

WindowKind = Literal["daily", "monthly", "outstanding"]
RoleName = Literal["planner", "executor", "verifier", "judge", "tool"]
OperationStatus = Literal[
    "pending", "denied", "reserved", "released", "executing", "uncertain", "reconciled"
]
AdapterState = Literal["active", "halted"]
AdmissionStatus = Literal["admitted", "denied", "stored_disposition", "adapter_halted"]

ConnFactory = Callable[[], AbstractAsyncContextManager[psycopg.AsyncConnection[Any]]]

MONEY_QUANT = Decimal("0.00000001")
MONEY_MAX = Decimal("9999.99999999")
_ZERO = Decimal("0.00000000")
_INFINITY_ISO = "infinity"
_CACHE_WRITE_1H_OR_UNPINNED_MULT = Decimal("2.0")
_CACHE_WRITE_5M_PINNED_MULT = Decimal("1.25")


# --------------------------------------------------------------------------- errors
class MeridianExecutionError(Exception):
    """Base error raised by Meridian V4.1 execution components."""


class IdentityMismatchError(MeridianExecutionError):
    """Raised when (run_id, stage_id, role, op_seq) conflicts with a different request_hash."""


class AdapterHaltedError(MeridianExecutionError):
    """Raised when an adapter is missing or non-active in adapter_health."""


class VirtualKeyInvalidError(MeridianExecutionError):
    """Raised when a virtual_key_id does not exist or has revoked_at set."""


class IllegalStateTransitionError(MeridianExecutionError):
    """Raised when an operation or reservation is not in the expected state for a transition."""


class SettlementConflictError(MeridianExecutionError):
    """Raised when a settlement_key collides with a different operation_id or actual_usd."""


# --------------------------------------------------------------------------- models
class ScopeRef(BaseModel):
    """Canonical projection key identifying one budget scope and UTC window."""

    scope_id: str
    window_kind: WindowKind
    window_start: datetime | Literal["infinity"]


class ModelConfigRef(BaseModel):
    """Pinned adapter and model configuration enforcing zero hidden SDK retries."""

    config_id: str
    config_hash: str
    adapter: str
    model: str
    max_retries: Literal[0] = 0
    max_output_tokens: int = Field(ge=1)
    cache_ttl: Literal["5m", "1h", "none"] = "none"


class OperationRequest(BaseModel):
    """Caller request envelope submitted to the SpendingGateway."""

    run_id: str
    stage_id: str
    role: RoleName
    op_seq: int = Field(ge=1)
    virtual_key_id: int = Field(ge=1)
    request_hash: str
    adapter: str
    provider: str
    model: str
    pricing_version: str
    manifest_revision: str
    max_usd: Decimal = Field(ge=Decimal("0"), le=MONEY_MAX)
    max_output_tokens: int = Field(ge=1)
    cache_ttl: Literal["5m", "1h", "none"] = "none"
    workspace_epoch: int | None = None
    idempotency_key: str | None = None
    admission_lease_seconds: int = Field(default=30, ge=1)
    execution_lease_seconds: int = Field(default=600, ge=1)


class AdmissionResult(BaseModel):
    """Outcome returned from atomic budget admission."""

    status: AdmissionStatus
    operation_id: str
    reservation_id: str | None = None
    operation_status: OperationStatus
    scopes: list[ScopeRef] = Field(default_factory=list)
    denial_reason: str | None = None


class ProviderUsage(BaseModel):
    """Normalized token and completion status payload from a provider call."""

    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    cache_write_tokens: int = Field(default=0, ge=0)
    cache_read_tokens: int = Field(default=0, ge=0)
    provider_request_id: str | None = None
    provider_status: str | None = None
    stream_usage_complete: bool = True


class ProviderResponse(BaseModel):
    """Single-attempt provider reply carrying normalized usage metadata."""

    usage: ProviderUsage
    body: dict[str, Any] = Field(default_factory=dict)
    http_status: int | None = None
    latency_ms: int = Field(ge=0)


class ReconciliationResult(BaseModel):
    """Outcome of reconciling an operation against reported provider spend."""

    operation_id: str
    idempotent_noop: bool
    actual_usd: Decimal = Field(ge=Decimal("0"), le=MONEY_MAX)
    adapter_halted: bool = False
    incident_kinds: list[Literal["overcharge", "token_anomaly"]] = Field(default_factory=list)
    overcommitted_scopes: list[ScopeRef] = Field(default_factory=list)
    settlement_key: str | None = None


class LateCompletionResult(BaseModel):
    """Outcome of settling a late provider reply and fencing stale publication."""

    operation_id: str
    idempotent_noop: bool
    actual_usd: Decimal = Field(ge=Decimal("0"), le=MONEY_MAX)
    adapter_halted: bool = False
    incident_kinds: list[Literal["overcharge", "token_anomaly"]] = Field(default_factory=list)
    publication_refused: bool = False
    refusal_reason: str | None = None


class ProviderAdapter(Protocol):
    """Single-attempt provider client contract enforcing max_retries=0."""

    adapter_name: str

    async def send(
        self,
        request: OperationRequest,
        *,
        stream: bool = False,
        on_chunk: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> ProviderResponse:
        """Execute one HTTP POST and drain SSE server-side when streaming."""
        ...

    def compute_max_usd(self, request: OperationRequest) -> Decimal:
        """Compute cache-aware worst-case reservation upper bound."""
        ...

    def compute_actual_usd(
        self,
        usage: ProviderUsage,
        pricing_version: str,
    ) -> Decimal:
        """Compute reported USD from usage payload and pinned pricing version."""
        ...


# --------------------------------------------------------------------------- helpers
def cache_write_reservation_multiplier(
    cache_ttl: Literal["5m", "1h", "none"],
    *,
    strictly_pinned_5m: bool = False,
) -> Decimal:
    """Reserve prompt-cache writes at 2.0x unless strictly pinned to 5m (1.25x)."""
    if cache_ttl == "none":
        return Decimal("1.0")
    if cache_ttl == "5m" and strictly_pinned_5m:
        return _CACHE_WRITE_5M_PINNED_MULT
    return _CACHE_WRITE_1H_OR_UNPINNED_MULT


def prepare_request_payload(
    payload: dict[str, Any],
    *,
    max_output_tokens: int,
    stream: bool,
) -> dict[str, Any]:
    """Enforce hard ``max_output_tokens`` cap and OpenAI-compatible stream usage option."""
    prepared = dict(payload)
    requested_max = prepared.get("max_tokens", prepared.get("max_output_tokens"))
    if isinstance(requested_max, int) and not isinstance(requested_max, bool):
        prepared["max_tokens"] = min(requested_max, max_output_tokens)
    else:
        prepared["max_tokens"] = max_output_tokens
    prepared["stream"] = stream
    if stream:
        stream_opts = dict(prepared.get("stream_options") or {})
        stream_opts["include_usage"] = True
        prepared["stream_options"] = stream_opts
    return prepared


def is_billable_provider_status(provider_status: str | None) -> bool:
    """Treat ``incomplete`` provider responses as billable (never refunded to $0)."""
    return provider_status in {"completed", "stop", "length", "incomplete", "max_tokens"}


def scrub_text_for_persistence(text: str | None) -> str | None:
    """Scrub high-confidence credentials before storing receipts, logs, or reasons."""
    if text is None:
        return None
    scrubbed, _ = scrub_secrets(text, include_possible=True, include_pii=False)
    return scrubbed


def _quantize(amount: Decimal) -> Decimal:
    return amount.quantize(MONEY_QUANT, rounding=ROUND_CEILING)


def _window_sort_key(scope: tuple[str, WindowKind, datetime | str]) -> tuple[str, str, str]:
    scope_id, kind, start = scope
    start_key = start.astimezone(UTC).isoformat() if isinstance(start, datetime) else start
    return (scope_id, kind, start_key)


def _scopes_json(scopes: list[ScopeRef]) -> str:
    payload = [
        {
            "scope_id": s.scope_id,
            "window_kind": s.window_kind,
            "window_start": (
                s.window_start.astimezone(UTC).isoformat()
                if isinstance(s.window_start, datetime)
                else _INFINITY_ISO
            ),
        }
        for s in scopes
    ]
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _scope_ref_from_db(scope_id: str, kind: str, start: Any) -> ScopeRef:
    window_start: datetime | Literal["infinity"]
    if kind == "outstanding" or str(start) in {_INFINITY_ISO, "infinity"}:
        window_start = "infinity"
    elif isinstance(start, str):
        window_start = datetime.fromisoformat(start)
    elif isinstance(start, datetime):
        window_start = start
    else:
        raise TypeError(
            f"Expected datetime or str for {kind} window_start, got {type(start).__name__}"
        )
    return ScopeRef(scope_id=scope_id, window_kind=kind, window_start=window_start)  # type: ignore[arg-type]


def _db_window_param(start: datetime | Literal["infinity"]) -> Any:
    return _INFINITY_ISO if start == _INFINITY_ISO else start


# --------------------------------------------------------------------------- gateway
class SpendingGateway:
    """Authoritative egress gate for admission, WAL-before-socket, reconciliation, late replies."""

    def __init__(
        self,
        conn_factory: ConnFactory,
        adapters: dict[str, ProviderAdapter],
    ) -> None:
        self._conn_factory = conn_factory
        self._adapters = dict(adapters)

    async def seed_adapter_health(
        self,
        conn: psycopg.AsyncConnection[Any],
        adapter_names: list[str],
    ) -> None:
        """Insert missing ``adapter_health`` rows as ``active`` without clearing halts."""
        for name in sorted(set(adapter_names)):
            await conn.execute(
                "INSERT INTO adapter_health (adapter, state) VALUES (%s, 'active')"
                " ON CONFLICT (adapter) DO NOTHING",
                (name,),
            )

    async def _check_adapter_active(self, conn: psycopg.AsyncConnection[Any], adapter: str) -> bool:
        cur = await conn.execute(
            "SELECT state IS DISTINCT FROM 'active' FROM adapter_health WHERE adapter = %s",
            (adapter,),
        )
        row = await cur.fetchone()
        return row is not None and not bool(row[0])

    async def admit(
        self,
        request: OperationRequest,
        *,
        existing_pending_operation_id: str | None = None,
    ) -> AdmissionResult:
        """Atomically check adapter health, lock in canonical order, and reserve exposure."""
        async with self._conn_factory() as conn, conn.transaction():
            return await self._admit_in_tx(
                conn,
                request,
                existing_pending_operation_id=existing_pending_operation_id,
                locks_already_held=False,
            )

    async def _admit_in_tx(  # noqa: PLR0912, PLR0915
        self,
        conn: psycopg.AsyncConnection[Any],
        request: OperationRequest,
        *,
        existing_pending_operation_id: str | None = None,
        locks_already_held: bool = False,
    ) -> AdmissionResult:
        """Execute admission inside a caller-owned txn (used directly by ``replace()``)."""
        if not await self._check_adapter_active(conn, request.adapter):
            return AdmissionResult(
                status="adapter_halted",
                operation_id=existing_pending_operation_id or "",
                operation_status="denied",
                denial_reason="adapter_halted",
            )

        max_usd = _quantize(request.max_usd)
        cur = await conn.execute(
            "SELECT team_id, revoked_at FROM virtual_keys WHERE virtual_key_id = %s",
            (request.virtual_key_id,),
        )
        vk_lookup = await cur.fetchone()
        if vk_lookup is None or vk_lookup[1] is not None:
            raise VirtualKeyInvalidError(f"virtual_key_id {request.virtual_key_id} is invalid")
        team_id = str(vk_lookup[0])

        # Canonical lock order: teams -> virtual_keys -> exposure_projections (sorted).
        if not locks_already_held:
            cur = await conn.execute(
                "SELECT outstanding_cap_usd FROM teams WHERE team_id = %s FOR SHARE",
                (team_id,),
            )
            team_row = await cur.fetchone()
            if team_row is None:
                raise VirtualKeyInvalidError(f"team {team_id} missing")
            cur = await conn.execute(
                "SELECT daily_cap_usd, monthly_cap_usd, revoked_at"
                " FROM virtual_keys WHERE virtual_key_id = %s FOR SHARE",
                (request.virtual_key_id,),
            )
            vk_row = await cur.fetchone()
            if vk_row is None or vk_row[2] is not None:
                raise VirtualKeyInvalidError(f"virtual_key_id {request.virtual_key_id} revoked")
        else:
            cur = await conn.execute(
                "SELECT outstanding_cap_usd FROM teams WHERE team_id = %s",
                (team_id,),
            )
            team_row = await cur.fetchone()
            cur = await conn.execute(
                "SELECT daily_cap_usd, monthly_cap_usd, revoked_at"
                " FROM virtual_keys WHERE virtual_key_id = %s",
                (request.virtual_key_id,),
            )
            vk_row = await cur.fetchone()
            if team_row is None or vk_row is None or vk_row[2] is not None:
                raise VirtualKeyInvalidError(f"virtual_key_id {request.virtual_key_id} revoked")

        outstanding_cap: Decimal = team_row[0]
        daily_cap: Decimal = vk_row[0]
        monthly_cap: Decimal = vk_row[1]

        cur = await conn.execute(
            "SELECT date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',"
            "       date_trunc('month', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',"
            "       (now() AT TIME ZONE 'UTC')::date"
        )
        time_row = await cur.fetchone()
        if time_row is None:
            raise RuntimeError("expected utc_day/utc_month row")
        utc_day: datetime = time_row[0]
        utc_month: datetime = time_row[1]
        budget_date = time_row[2]

        cap_map: dict[tuple[str, WindowKind, str], Decimal] = {}
        raw_scopes: list[tuple[str, WindowKind, datetime | Literal["infinity"], Decimal]] = [
            (f"vk:{request.virtual_key_id}", "daily", utc_day, daily_cap),
            (f"vk:{request.virtual_key_id}", "monthly", utc_month, monthly_cap),
            (f"acct:{team_id}", "outstanding", "infinity", outstanding_cap),
        ]
        raw_scopes.sort(key=lambda item: _window_sort_key((item[0], item[1], item[2])))

        for scope_id, kind, start, cap in raw_scopes:
            start_param = _db_window_param(start)
            await conn.execute(
                "INSERT INTO exposure_projections (scope_id, window_kind, window_start, cap_usd)"
                " VALUES (%s, %s, %s, %s)"
                " ON CONFLICT (scope_id, window_kind, window_start) DO NOTHING",
                (scope_id, kind, start_param, cap),
            )
            cap_map[(scope_id, kind, _INFINITY_ISO if start == "infinity" else "ts")] = cap

        lock_params: list[Any] = []
        for scope_id, kind, start, _ in raw_scopes:
            lock_params.extend([scope_id, kind, _db_window_param(start)])

        cur = await conn.execute(
            "SELECT scope_id, window_kind, window_start::text, cap_usd,"
            "       reconciled_usd, reserved_usd, uncertain_usd, overcommitted_usd"
            " FROM exposure_projections"
            " WHERE (scope_id, window_kind, window_start) IN"
            "       ((%s, %s, %s), (%s, %s, %s), (%s, %s, %s))"
            " ORDER BY scope_id, window_kind, window_start"
            " FOR UPDATE",
            tuple(lock_params),
        )
        proj_rows = await cur.fetchall()
        # Live-sync cap_usd and recompute overcommitted_usd on open windows.
        synced_rows: list[tuple[str, WindowKind, Any, Decimal, Decimal, Decimal, Decimal]] = []
        for p in proj_rows:
            scope_id, kind, start, _db_cap, rec_usd, res_usd, unc_usd, _over = p
            key_kind = _INFINITY_ISO if kind == "outstanding" else "ts"
            live_cap = cap_map[(scope_id, kind, key_kind)]
            exposure = (
                (res_usd + unc_usd) if kind == "outstanding" else (rec_usd + res_usd + unc_usd)
            )
            overcommitted = max(_ZERO, exposure - live_cap)
            await conn.execute(
                "UPDATE exposure_projections"
                " SET cap_usd = %s, overcommitted_usd = %s, updated_at = now()"
                " WHERE scope_id = %s AND window_kind = %s AND window_start = %s",
                (live_cap, overcommitted, scope_id, kind, start),
            )
            synced_rows.append((scope_id, kind, start, live_cap, rec_usd, res_usd, unc_usd))

        scope_refs = [_scope_ref_from_db(r[0], r[1], r[2]) for r in synced_rows]

        # Operation claim (step 5 in canonical lock order).
        operation_id: str
        if existing_pending_operation_id is not None:
            cur = await conn.execute(
                "SELECT operation_id FROM operations"
                " WHERE operation_id = %s AND status = 'pending' FOR UPDATE",
                (existing_pending_operation_id,),
            )
            locked_op = await cur.fetchone()
            if locked_op is None:
                raise IllegalStateTransitionError("existing pending operation not found")
            operation_id = str(locked_op[0])
        else:
            candidate_id = uuid.uuid4().hex
            cur = await conn.execute(
                "INSERT INTO operations ("
                "  operation_id, run_id, manifest_revision, stage_id, role, op_seq,"
                "  virtual_key_id, request_hash, adapter, provider, model,"
                "  pricing_version, max_usd, workspace_epoch, idempotency_key,"
                "  status, finalized_at"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
                " %s, %s, %s, %s, 'pending', NULL)"
                " ON CONFLICT (run_id, stage_id, role, op_seq) DO NOTHING"
                " RETURNING operation_id",
                (
                    candidate_id,
                    request.run_id,
                    request.manifest_revision,
                    request.stage_id,
                    request.role,
                    request.op_seq,
                    request.virtual_key_id,
                    request.request_hash,
                    request.adapter,
                    request.provider,
                    request.model,
                    request.pricing_version,
                    max_usd,
                    request.workspace_epoch,
                    request.idempotency_key,
                ),
            )
            inserted = await cur.fetchone()
            if inserted is None:
                # Follow-up SELECT ... FOR SHARE to detect IDENTITY_MISMATCH or return disposition.
                cur = await conn.execute(
                    "SELECT operation_id, request_hash, status, denial_reason"
                    " FROM operations"
                    " WHERE run_id = %s AND stage_id = %s AND role = %s AND op_seq = %s"
                    " FOR SHARE",
                    (request.run_id, request.stage_id, request.role, request.op_seq),
                )
                existing = await cur.fetchone()
                if existing is None:
                    raise RuntimeError("expected existing operation row on conflict")
                if existing[1] != request.request_hash:
                    raise IdentityMismatchError("conflicting request_hash for operation identity")
                return AdmissionResult(
                    status="stored_disposition",
                    operation_id=str(existing[0]),
                    operation_status=existing[2],
                    scopes=scope_refs,
                    denial_reason=existing[3],
                )
            operation_id = str(inserted[0])

        # Re-check adapter health under lock before admitting spend.
        if not await self._check_adapter_active(conn, request.adapter):
            await conn.execute(
                "UPDATE operations SET status = 'denied', denial_reason = 'adapter_halted',"
                " finalized_at = now(), updated_at = now() WHERE operation_id = %s",
                (operation_id,),
            )
            return AdmissionResult(
                status="adapter_halted",
                operation_id=operation_id,
                operation_status="denied",
                scopes=scope_refs,
                denial_reason="adapter_halted",
            )

        # Evaluate all 3 scopes.
        failing_reason: str | None = None
        decisions: list[tuple[str, WindowKind, Any, str, Decimal, Decimal]] = []
        for scope_id, kind, start, live_cap, rec_usd, res_usd, unc_usd in synced_rows:
            exposure = (
                (res_usd + unc_usd) if kind == "outstanding" else (rec_usd + res_usd + unc_usd)
            )
            admitted = (exposure + max_usd) <= live_cap
            decisions.append(
                (scope_id, kind, start, "admitted" if admitted else "denied", exposure, live_cap)
            )
            if not admitted and failing_reason is None:
                failing_reason = f"{kind}_cap_exceeded"

        for scope_id, kind, start, decision, exposure, live_cap in decisions:
            await conn.execute(
                "INSERT INTO operation_scopes ("
                "  operation_id, scope_id, window_kind, window_start,"
                "  decision, snapshot_exposure, snapshot_cap"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (operation_id, scope_id, kind, start, decision, exposure, live_cap),
            )

        if failing_reason is not None:
            await conn.execute(
                "UPDATE operations SET status = 'denied', denial_reason = %s,"
                " finalized_at = now(), updated_at = now() WHERE operation_id = %s",
                (failing_reason, operation_id),
            )
            return AdmissionResult(
                status="denied",
                operation_id=operation_id,
                operation_status="denied",
                scopes=scope_refs,
                denial_reason=failing_reason,
            )

        # Admitted: reserve across all 3 projections and create budget_reservations row.
        reservation_id = uuid.uuid4().hex
        await conn.execute(
            "UPDATE operations SET status = 'reserved', finalized_at = NULL, updated_at = now()"
            " WHERE operation_id = %s",
            (operation_id,),
        )
        await conn.execute(
            "INSERT INTO budget_reservations ("
            "  reservation_id, run_id, attempt_id, caller_id, budget_date, tier, alias,"
            "  estimate_usd, max_usd, actual_usd, uncertain_usd, status,"
            "  operation_id, virtual_key_id, is_legacy, workspace_epoch,"
            "  admission_lease_expires_at, lease_expires_at"
            ") VALUES ("
            "  %s, %s, %s, %s, %s, %s, %s,"
            "  %s, %s, NULL, NULL, 'reserved',"
            "  %s, %s, false, %s,"
            "  now() + make_interval(secs => %s), NULL"
            ")",
            (
                reservation_id,
                request.run_id,
                reservation_id,
                f"vk:{request.virtual_key_id}",
                budget_date,
                request.provider,
                request.model,
                max_usd,
                max_usd,
                operation_id,
                request.virtual_key_id,
                request.workspace_epoch,
                float(request.admission_lease_seconds),
            ),
        )
        for scope_id, kind, start, live_cap, rec_usd, res_usd, unc_usd in synced_rows:
            new_res = res_usd + max_usd
            exposure = (
                (new_res + unc_usd) if kind == "outstanding" else (rec_usd + new_res + unc_usd)
            )
            await conn.execute(
                "UPDATE exposure_projections"
                " SET reserved_usd = %s, overcommitted_usd = %s, updated_at = now()"
                " WHERE scope_id = %s AND window_kind = %s AND window_start = %s",
                (new_res, max(_ZERO, exposure - live_cap), scope_id, kind, start),
            )
        await conn.execute(
            "INSERT INTO operation_ledger_events ("
            "  reservation_id, operation_id, run_id, caller_id, budget_date,"
            "  from_state, to_state, reserved_delta, reconciled_delta, uncertain_delta,"
            "  actor, kind, scopes"
            ") VALUES (%s, %s, %s, %s, %s, NULL, 'reserved', %s, 0, 0,"
            " 'gateway', 'transition', %s::jsonb)",
            (
                reservation_id,
                operation_id,
                request.run_id,
                f"vk:{request.virtual_key_id}",
                budget_date,
                max_usd,
                _scopes_json(scope_refs),
            ),
        )
        return AdmissionResult(
            status="admitted",
            operation_id=operation_id,
            reservation_id=reservation_id,
            operation_status="reserved",
            scopes=scope_refs,
        )

    async def claim_executing(
        self,
        operation_id: str,
        *,
        execution_lease_seconds: int = 600,
    ) -> datetime:
        """Commit ``reserved -> executing`` with ``lease_expires_at`` before opening any socket."""
        async with self._conn_factory() as conn, conn.transaction():
            cur = await conn.execute(
                "SELECT status, run_id, virtual_key_id FROM operations"
                " WHERE operation_id = %s FOR UPDATE",
                (operation_id,),
            )
            op_row = await cur.fetchone()
            cur = await conn.execute(
                "SELECT status, reservation_id, caller_id, budget_date"
                " FROM budget_reservations WHERE operation_id = %s FOR UPDATE",
                (operation_id,),
            )
            br_row = await cur.fetchone()
            if op_row is None or br_row is None:
                raise IllegalStateTransitionError(f"operation {operation_id} missing")
            if op_row[0] != "reserved" or br_row[0] != "reserved":
                raise IllegalStateTransitionError(
                    f"expected reserved, got op={op_row[0]} br={br_row[0]}"
                )
            await conn.execute(
                "UPDATE operations SET status = 'executing', finalized_at = NULL,"
                " updated_at = now()"
                " WHERE operation_id = %s",
                (operation_id,),
            )
            cur = await conn.execute(
                "UPDATE budget_reservations"
                " SET status = 'executing',"
                "     lease_expires_at = now() + make_interval(secs => %s),"
                "     updated_at = now()"
                " WHERE operation_id = %s"
                " RETURNING lease_expires_at",
                (float(execution_lease_seconds), operation_id),
            )
            lease_row = await cur.fetchone()
            if lease_row is None:
                raise RuntimeError("expected updated lease row")
            await conn.execute(
                "INSERT INTO operation_ledger_events ("
                "  reservation_id, operation_id, run_id, caller_id, budget_date,"
                "  from_state, to_state, reserved_delta, reconciled_delta, uncertain_delta,"
                "  actor, kind"
                ") VALUES (%s, %s, %s, %s, %s, 'reserved', 'executing', 0, 0, 0,"
                " 'gateway', 'transition')",
                (br_row[1], operation_id, op_row[1], br_row[2], br_row[3]),
            )
            lease_expires_at: datetime = lease_row[0]
            return lease_expires_at

    async def dispatch(
        self,
        request: OperationRequest,
        operation_id: str,
        *,
        stream: bool = False,
        on_chunk: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> ProviderResponse:
        """Invoke the single-attempt provider adapter after ``claim_executing`` has committed."""
        adapter = self._adapters.get(request.adapter)
        if adapter is None:
            raise AdapterHaltedError(f"adapter {request.adapter!r} not registered")
        return await adapter.send(request, stream=stream, on_chunk=on_chunk)

    async def execute_operation(
        self,
        request: OperationRequest,
        *,
        stream: bool = False,
        on_chunk: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> ReconciliationResult:
        """Run admit -> WAL-before-socket claim -> single dispatch -> reconcile or uncertain."""
        admission = await self.admit(request)
        if admission.status == "adapter_halted":
            raise AdapterHaltedError(f"adapter {request.adapter!r} is halted")
        if admission.status != "admitted":
            raise IllegalStateTransitionError(
                f"operation not admitted: {admission.status} ({admission.denial_reason})"
            )
        await self.claim_executing(
            admission.operation_id,
            execution_lease_seconds=request.execution_lease_seconds,
        )
        try:
            response = await self.dispatch(
                request,
                admission.operation_id,
                stream=stream,
                on_chunk=on_chunk,
            )
        except Exception as exc:
            await self.mark_uncertain(
                admission.operation_id,
                reason=scrub_text_for_persistence(f"dispatch_error:{type(exc).__name__}")
                or "dispatch_error",
            )
            raise
        if (
            not response.usage.stream_usage_complete
            or response.usage.input_tokens is None
            or response.usage.output_tokens is None
        ):
            await self.mark_uncertain(
                admission.operation_id,
                reason="missing_or_incomplete_usage",
            )
            raise IllegalStateTransitionError("missing usage; operation kept uncertain")
        adapter = self._adapters[request.adapter]
        actual_usd = _quantize(adapter.compute_actual_usd(response.usage, request.pricing_version))
        return await self.reconcile(
            admission.operation_id,
            actual_usd,
            settlement_key=response.usage.provider_request_id,
            provider_status=response.usage.provider_status,
            output_tokens=response.usage.output_tokens,
            max_output_tokens=request.max_output_tokens,
        )

    async def _check_settlement_key(
        self,
        conn: psycopg.AsyncConnection[Any],
        *,
        operation_id: str,
        settlement_key: str,
        actual_usd: Decimal,
    ) -> bool:
        """Return True if exact idempotent replay; raise SettlementConflictError on mismatch."""
        cur = await conn.execute(
            "SELECT operation_id, reconciled_delta FROM operation_ledger_events"
            " WHERE settlement_key = %s",
            (settlement_key,),
        )
        row = await cur.fetchone()
        if row is None:
            return False
        if row[0] == operation_id and row[1] == actual_usd:
            return True
        raise SettlementConflictError(f"settlement_key {settlement_key!r} conflicts")

    async def _record_anomalies_and_halt(
        self,
        conn: psycopg.AsyncConnection[Any],
        *,
        adapter: str,
        operation_id: str,
        max_usd: Decimal,
        actual_usd: Decimal,
        output_tokens: int | None,
        max_output_tokens: int | None,
    ) -> tuple[bool, list[Literal["overcharge", "token_anomaly"]]]:
        incidents: list[Literal["overcharge", "token_anomaly"]] = []
        if actual_usd > max_usd:
            incidents.append("overcharge")
            await conn.execute(
                "INSERT INTO adapter_incidents ("
                "  adapter, operation_id, kind, max_usd, actual_usd, detail"
                ")"
                " VALUES (%s, %s, 'overcharge', %s, %s, %s)",
                (
                    adapter,
                    operation_id,
                    max_usd,
                    actual_usd,
                    f"actual {actual_usd} > max {max_usd}",
                ),
            )
        if (
            output_tokens is not None
            and max_output_tokens is not None
            and output_tokens > max_output_tokens
        ):
            incidents.append("token_anomaly")
            await conn.execute(
                "INSERT INTO adapter_incidents ("
                "  adapter, operation_id, kind, max_usd, actual_usd, detail"
                ")"
                " VALUES (%s, %s, 'token_anomaly', %s, %s, %s)",
                (
                    adapter,
                    operation_id,
                    max_usd,
                    actual_usd,
                    f"output_tokens {output_tokens} > max_output_tokens {max_output_tokens}",
                ),
            )
        if not incidents:
            return False, []
        halt_reason = incidents[0]
        await conn.execute(
            "INSERT INTO adapter_health (adapter, state, halted_at, halt_reason, updated_at)"
            " VALUES (%s, 'halted', now(), %s, now())"
            " ON CONFLICT (adapter) DO UPDATE"
            " SET state = 'halted', halted_at = now(), halt_reason = %s, updated_at = now()",
            (adapter, halt_reason, halt_reason),
        )
        return True, incidents

    async def _settle_in_tx(  # noqa: PLR0912, PLR0915
        self,
        conn: psycopg.AsyncConnection[Any],
        *,
        operation_id: str,
        actual_usd: Decimal,
        settlement_key: str | None,
        evidence_ref: str | None,
        actor: Literal["gateway", "operator", "provider_reconciliation"],
        output_tokens: int | None,
        max_output_tokens: int | None,
        reason: str | None,
        check_head: bool,
    ) -> tuple[
        bool, bool, list[Literal["overcharge", "token_anomaly"]], list[ScopeRef], bool, str | None
    ]:
        actual = _quantize(actual_usd)
        if settlement_key is not None and await self._check_settlement_key(
            conn,
            operation_id=operation_id,
            settlement_key=settlement_key,
            actual_usd=actual,
        ):
            return True, False, [], [], False, None

        cur = await conn.execute(
            "SELECT run_id, stage_id, adapter, workspace_epoch"
            " FROM operations WHERE operation_id = %s",
            (operation_id,),
        )
        op_meta = await cur.fetchone()
        if op_meta is None:
            raise IllegalStateTransitionError(f"operation {operation_id} missing")
        run_id, stage_id, adapter, workspace_epoch = op_meta

        cur = await conn.execute(
            "SELECT scope_id, window_kind, window_start::text FROM operation_scopes"
            " WHERE operation_id = %s AND decision = 'admitted'"
            " ORDER BY scope_id, window_kind, window_start",
            (operation_id,),
        )
        scope_rows = await cur.fetchall()
        lock_params: list[Any] = []
        for s_id, w_kind, w_start in scope_rows:
            lock_params.extend([s_id, w_kind, w_start])

        # Canonical lock order: exposure_projections (sorted) ->
        # workspace_heads -> operations -> budget_reservations.
        placeholders = ", ".join("(%s, %s, %s)" for _ in scope_rows)
        proj_rows: list[Any] = []
        if scope_rows:
            cur = await conn.execute(
                f"SELECT scope_id, window_kind, window_start::text, cap_usd,"  # noqa: S608
                f"       reconciled_usd, reserved_usd, uncertain_usd"
                f" FROM exposure_projections"
                f" WHERE (scope_id, window_kind, window_start) IN ({placeholders})"
                f" ORDER BY scope_id, window_kind, window_start"
                f" FOR UPDATE",
                tuple(lock_params),
            )
            proj_rows = list(await cur.fetchall())

        head_epoch: int | None = None
        if check_head and workspace_epoch is not None:
            cur = await conn.execute(
                "SELECT current_epoch_id FROM workspace_heads"
                " WHERE run_id = %s AND stage_id = %s FOR SHARE",
                (run_id, stage_id),
            )
            head_row = await cur.fetchone()
            head_epoch = int(head_row[0]) if head_row is not None else None

        cur = await conn.execute(
            "SELECT status FROM operations WHERE operation_id = %s FOR UPDATE",
            (operation_id,),
        )
        op_locked = await cur.fetchone()
        cur = await conn.execute(
            "SELECT status, reservation_id, caller_id, budget_date, max_usd"
            " FROM budget_reservations WHERE operation_id = %s FOR UPDATE",
            (operation_id,),
        )
        br_locked = await cur.fetchone()
        if op_locked is None or br_locked is None:
            raise IllegalStateTransitionError(f"operation {operation_id} missing")

        # Re-check settlement_key under lock.
        if settlement_key is not None and await self._check_settlement_key(
            conn,
            operation_id=operation_id,
            settlement_key=settlement_key,
            actual_usd=actual,
        ):
            return True, False, [], [], False, None

        current_state = str(br_locked[0])
        if current_state not in {"executing", "uncertain"}:
            raise IllegalStateTransitionError(
                f"cannot reconcile operation {operation_id} from state {current_state}"
            )
        reservation_id = str(br_locked[1])
        caller_id = str(br_locked[2])
        budget_date = br_locked[3]
        max_usd: Decimal = br_locked[4]

        reserved_delta = -max_usd if current_state == "executing" else _ZERO
        uncertain_delta = -max_usd if current_state == "uncertain" else _ZERO

        overcommitted_scopes: list[ScopeRef] = []
        scope_refs: list[ScopeRef] = []
        for s_id, w_kind, w_start, cap_usd, rec_usd, res_usd, unc_usd in proj_rows:
            ref = _scope_ref_from_db(s_id, w_kind, w_start)
            scope_refs.append(ref)
            new_res = res_usd + reserved_delta
            new_unc = unc_usd + uncertain_delta
            if w_kind == "outstanding":
                # MUST stay 0 per ep_outstanding_no_reconciled.
                new_rec = _ZERO
                exposure = new_res + new_unc
            else:
                new_rec = rec_usd + actual
                exposure = new_rec + new_res + new_unc
            overcommitted = max(_ZERO, exposure - cap_usd)
            if overcommitted > _ZERO:
                overcommitted_scopes.append(ref)
            await conn.execute(
                "UPDATE exposure_projections"
                " SET reconciled_usd = %s, reserved_usd = %s, uncertain_usd = %s,"
                "     overcommitted_usd = %s, updated_at = now()"
                " WHERE scope_id = %s AND window_kind = %s AND window_start = %s",
                (new_rec, new_res, new_unc, overcommitted, s_id, w_kind, w_start),
            )

        await conn.execute(
            "UPDATE operations SET status = 'reconciled', finalized_at = now(), updated_at = now()"
            " WHERE operation_id = %s",
            (operation_id,),
        )
        await conn.execute(
            "UPDATE budget_reservations"
            " SET status = 'reconciled', actual_usd = %s, uncertain_usd = NULL,"
            "     reason = COALESCE(%s, reason), updated_at = now()"
            " WHERE operation_id = %s",
            (actual, scrub_text_for_persistence(reason), operation_id),
        )
        await conn.execute(
            "INSERT INTO operation_ledger_events ("
            "  reservation_id, operation_id, run_id, caller_id, budget_date,"
            "  from_state, to_state, reserved_delta, reconciled_delta, uncertain_delta,"
            "  actor, kind, settlement_key, evidence_ref, scopes, reason"
            ") VALUES (%s, %s, %s, %s, %s, %s, 'reconciled', %s, %s, %s, %s,"
            " 'transition', %s, %s, %s::jsonb, %s)",
            (
                reservation_id,
                operation_id,
                run_id,
                caller_id,
                budget_date,
                current_state,
                reserved_delta,
                actual,
                uncertain_delta,
                actor,
                settlement_key,
                evidence_ref,
                _scopes_json(scope_refs),
                scrub_text_for_persistence(reason),
            ),
        )

        halted, incidents = await self._record_anomalies_and_halt(
            conn,
            adapter=str(adapter),
            operation_id=operation_id,
            max_usd=max_usd,
            actual_usd=actual,
            output_tokens=output_tokens,
            max_output_tokens=max_output_tokens,
        )

        pub_refused = False
        refusal_reason: str | None = None
        if check_head:
            await conn.execute(
                "UPDATE quarantine_records"
                " SET disposition = 'reconcile', decided_at = now(), settlement_evidence_ref = %s"
                " WHERE operation_id = %s AND disposition IS NULL",
                (evidence_ref, operation_id),
            )
            if workspace_epoch is not None and head_epoch != int(workspace_epoch):
                pub_refused = True
                refusal_reason = "epoch_mismatch"
                await conn.execute(
                    "INSERT INTO refused_publications ("
                    "  run_id, stage_id, operation_id, workspace_epoch,"
                    "  head_epoch_at_attempt, reason"
                    ") VALUES (%s, %s, %s, %s, %s, %s)",
                    (
                        run_id,
                        stage_id,
                        operation_id,
                        int(workspace_epoch),
                        head_epoch,
                        refusal_reason,
                    ),
                )

        return False, halted, incidents, overcommitted_scopes, pub_refused, refusal_reason

    async def reconcile(
        self,
        operation_id: str,
        actual_usd: Decimal,
        *,
        settlement_key: str | None = None,
        evidence_ref: str | None = None,
        actor: Literal["gateway", "operator", "provider_reconciliation"] = "gateway",
        provider_status: str | None = None,
        output_tokens: int | None = None,
        max_output_tokens: int | None = None,
        reason: str | None = None,
    ) -> ReconciliationResult:
        """Settle spend idempotently, recompute overcommitted_usd, and halt adapter on anomaly."""
        async with self._conn_factory() as conn, conn.transaction():
            noop, halted, incidents, overcommitted, _, _ = await self._settle_in_tx(
                conn,
                operation_id=operation_id,
                actual_usd=actual_usd,
                settlement_key=settlement_key,
                evidence_ref=evidence_ref,
                actor=actor,
                output_tokens=output_tokens,
                max_output_tokens=max_output_tokens,
                reason=reason,
                check_head=False,
            )
        return ReconciliationResult(
            operation_id=operation_id,
            idempotent_noop=noop,
            actual_usd=_quantize(actual_usd),
            adapter_halted=halted,
            incident_kinds=incidents,
            overcommitted_scopes=overcommitted,
            settlement_key=settlement_key,
        )

    async def mark_uncertain(
        self,
        operation_id: str,
        *,
        reason: str,
        actor: Literal["gateway", "operator"] = "gateway",
    ) -> None:
        """Move an ``executing`` operation to ``uncertain`` keeping ``uncertain_usd = max_usd``."""
        safe_reason = scrub_text_for_persistence(reason) or "unknown"
        async with self._conn_factory() as conn, conn.transaction():
            cur = await conn.execute(
                "SELECT scope_id, window_kind, window_start::text FROM operation_scopes"
                " WHERE operation_id = %s AND decision = 'admitted'"
                " ORDER BY scope_id, window_kind, window_start",
                (operation_id,),
            )
            scope_rows = await cur.fetchall()
            if scope_rows:
                placeholders = ", ".join("(%s, %s, %s)" for _ in scope_rows)
                lock_params: list[Any] = []
                for s_id, w_kind, w_start in scope_rows:
                    lock_params.extend([s_id, w_kind, w_start])
                cur = await conn.execute(
                    f"SELECT scope_id, window_kind, window_start::text, reserved_usd, uncertain_usd"  # noqa: S608
                    f" FROM exposure_projections"
                    f" WHERE (scope_id, window_kind, window_start) IN ({placeholders})"
                    f" ORDER BY scope_id, window_kind, window_start"
                    f" FOR UPDATE",
                    tuple(lock_params),
                )
                proj_rows = await cur.fetchall()
            else:
                proj_rows = []

            cur = await conn.execute(
                "SELECT status, run_id FROM operations WHERE operation_id = %s FOR UPDATE",
                (operation_id,),
            )
            op_row = await cur.fetchone()
            cur = await conn.execute(
                "SELECT status, reservation_id, caller_id, budget_date, max_usd"
                " FROM budget_reservations WHERE operation_id = %s FOR UPDATE",
                (operation_id,),
            )
            br_row = await cur.fetchone()
            if op_row is None or br_row is None:
                raise IllegalStateTransitionError(f"operation {operation_id} missing")
            if op_row[0] != "executing" or br_row[0] != "executing":
                raise IllegalStateTransitionError(
                    f"expected executing, got op={op_row[0]} br={br_row[0]}"
                )
            max_usd: Decimal = br_row[4]
            await conn.execute(
                "UPDATE operations SET status = 'uncertain', finalized_at = NULL,"
                " updated_at = now()"
                " WHERE operation_id = %s",
                (operation_id,),
            )
            await conn.execute(
                "UPDATE budget_reservations"
                " SET status = 'uncertain', uncertain_usd = max_usd, actual_usd = NULL,"
                "     reason = %s, updated_at = now()"
                " WHERE operation_id = %s",
                (safe_reason, operation_id),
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
                " %s, 'transition', %s)",
                (
                    br_row[1],
                    operation_id,
                    op_row[1],
                    br_row[2],
                    br_row[3],
                    -max_usd,
                    max_usd,
                    actor,
                    safe_reason,
                ),
            )

    async def on_late_completion(
        self,
        operation_id: str,
        response: ProviderResponse,
        *,
        settlement_key: str | None = None,
        evidence_ref: str | None = None,
        max_output_tokens: int | None = None,
    ) -> LateCompletionResult:
        """Settle late spend, check anomalies, update quarantine, refuse stale output."""
        async with self._conn_factory() as conn, conn.transaction():
            cur = await conn.execute(
                "SELECT adapter, pricing_version FROM operations WHERE operation_id = %s",
                (operation_id,),
            )
            meta = await cur.fetchone()
            if meta is None:
                raise IllegalStateTransitionError(f"operation {operation_id} missing")
            adapter = self._adapters.get(str(meta[0]))
            if adapter is None:
                raise AdapterHaltedError(f"adapter {meta[0]!r} not registered")
            actual_usd = _quantize(adapter.compute_actual_usd(response.usage, str(meta[1])))
            noop, halted, incidents, _, pub_refused, refusal_reason = await self._settle_in_tx(
                conn,
                operation_id=operation_id,
                actual_usd=actual_usd,
                settlement_key=settlement_key or response.usage.provider_request_id,
                evidence_ref=evidence_ref,
                actor="provider_reconciliation",
                output_tokens=response.usage.output_tokens,
                max_output_tokens=max_output_tokens,
                reason="late_completion",
                check_head=True,
            )
        return LateCompletionResult(
            operation_id=operation_id,
            idempotent_noop=noop,
            actual_usd=actual_usd,
            adapter_halted=halted,
            incident_kinds=incidents,
            publication_refused=pub_refused,
            refusal_reason=refusal_reason,
        )

    async def reissue_dispatch(
        self,
        operation_id: str,
        request: OperationRequest,
        *,
        execution_lease_seconds: int = 600,
        allow_sync_reissue_runbook: bool = False,
    ) -> ReconciliationResult:
        """Re-send an ``uncertain`` operation under the SAME operation_id, reservation, and epoch.

        Synchronous provider calls lack submission idempotency keys; callers must
        either supply ``request.idempotency_key`` (for idempotent receivers) or
        explicitly pass ``allow_sync_reissue_runbook=True``. Never creates a new
        ``operation_id`` or reservation (use ``WorkspaceFencer.replace()`` for that).
        """
        if not request.idempotency_key and not allow_sync_reissue_runbook:
            raise IllegalStateTransitionError(
                "synchronous reissue without idempotency_key requires explicit runbook override"
            )
        async with self._conn_factory() as conn, conn.transaction():
            cur = await conn.execute(
                "SELECT scope_id, window_kind, window_start::text FROM operation_scopes"
                " WHERE operation_id = %s AND decision = 'admitted'"
                " ORDER BY scope_id, window_kind, window_start",
                (operation_id,),
            )
            scope_rows = await cur.fetchall()
            proj_rows: list[Any] = []
            if scope_rows:
                placeholders = ", ".join("(%s, %s, %s)" for _ in scope_rows)
                lock_params: list[Any] = []
                for s_id, w_kind, w_start in scope_rows:
                    lock_params.extend([s_id, w_kind, w_start])
                cur = await conn.execute(
                    f"SELECT scope_id, window_kind, window_start::text,"  # noqa: S608
                    f"       reserved_usd, uncertain_usd"
                    f" FROM exposure_projections"
                    f" WHERE (scope_id, window_kind, window_start) IN ({placeholders})"
                    f" ORDER BY scope_id, window_kind, window_start"
                    f" FOR UPDATE",
                    tuple(lock_params),
                )
                proj_rows = list(await cur.fetchall())

            cur = await conn.execute(
                "SELECT status, run_id FROM operations WHERE operation_id = %s FOR UPDATE",
                (operation_id,),
            )
            op_row = await cur.fetchone()
            cur = await conn.execute(
                "SELECT status, reservation_id, caller_id, budget_date, max_usd"
                " FROM budget_reservations WHERE operation_id = %s FOR UPDATE",
                (operation_id,),
            )
            br_row = await cur.fetchone()
            if op_row is None or br_row is None:
                raise IllegalStateTransitionError(f"operation {operation_id} missing")
            if op_row[0] != "uncertain" or br_row[0] != "uncertain":
                raise IllegalStateTransitionError(
                    f"reissue requires uncertain state, got op={op_row[0]} br={br_row[0]}"
                )
            max_usd: Decimal = br_row[4]
            await conn.execute(
                "UPDATE operations SET status = 'executing', finalized_at = NULL,"
                " updated_at = now()"
                " WHERE operation_id = %s",
                (operation_id,),
            )
            await conn.execute(
                "UPDATE budget_reservations"
                " SET status = 'executing', uncertain_usd = NULL, actual_usd = NULL,"
                "     lease_expires_at = now() + make_interval(secs => %s),"
                "     updated_at = now()"
                " WHERE operation_id = %s",
                (float(execution_lease_seconds), operation_id),
            )
            for s_id, w_kind, w_start, res_usd, unc_usd in proj_rows:
                await conn.execute(
                    "UPDATE exposure_projections"
                    " SET reserved_usd = %s, uncertain_usd = %s, updated_at = now()"
                    " WHERE scope_id = %s AND window_kind = %s AND window_start = %s",
                    (res_usd + max_usd, unc_usd - max_usd, s_id, w_kind, w_start),
                )
            await conn.execute(
                "INSERT INTO operation_ledger_events ("
                "  reservation_id, operation_id, run_id, caller_id, budget_date,"
                "  from_state, to_state, reserved_delta, reconciled_delta, uncertain_delta,"
                "  actor, kind, reason"
                ") VALUES (%s, %s, %s, %s, %s, 'uncertain', 'executing', %s, 0, %s,"
                " 'dispatcher', 'recovery', 'reissue_dispatch')",
                (br_row[1], operation_id, op_row[1], br_row[2], br_row[3], max_usd, -max_usd),
            )
            await conn.execute(
                "UPDATE quarantine_records SET disposition = 'reissue', decided_at = now()"
                " WHERE operation_id = %s",
                (operation_id,),
            )

        response = await self.dispatch(request, operation_id)
        adapter = self._adapters[request.adapter]
        actual_usd = _quantize(adapter.compute_actual_usd(response.usage, request.pricing_version))
        return await self.reconcile(
            operation_id,
            actual_usd,
            settlement_key=response.usage.provider_request_id,
            provider_status=response.usage.provider_status,
            output_tokens=response.usage.output_tokens,
            max_output_tokens=request.max_output_tokens,
        )
