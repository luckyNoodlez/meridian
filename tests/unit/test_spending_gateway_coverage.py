"""Offline unit tests covering error-guard and reissue branches of SpendingGateway."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from types import TracebackType
from typing import Any, cast

import pytest

from meridian.execution.spending_gateway import (
    AdapterHaltedError,
    AdmissionResult,
    IllegalStateTransitionError,
    OperationRequest,
    ReconciliationResult,
    SpendingGateway,
    _scope_ref_from_db,
)


class _FakeCursor:
    def __init__(
        self,
        row: tuple[Any, ...] | None = None,
        rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        self._row = row
        self._rows = rows or []

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _FakeTx:
    async def __aenter__(self) -> _FakeTx:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None


class _TableConn:
    def __init__(
        self,
        one: dict[str, tuple[Any, ...] | None] | None = None,
        many: dict[str, list[tuple[Any, ...]]] | None = None,
    ) -> None:
        self._one = one or {}
        self._many = many or {}
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def transaction(self) -> _FakeTx:
        return _FakeTx()

    async def execute(self, query: str, params: tuple[Any, ...] = ()) -> _FakeCursor:
        self.executed.append((query, params))
        for key, rows in self._many.items():
            if key in query:
                return _FakeCursor(rows=rows)
        for key, row in self._one.items():
            if key in query:
                return _FakeCursor(row=row)
        return _FakeCursor()

    async def __aenter__(self) -> _TableConn:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None


def _make_request(*, idempotency_key: str | None = "idem-1") -> OperationRequest:
    return OperationRequest(
        run_id="r1",
        stage_id="s1",
        role="executor",
        op_seq=1,
        virtual_key_id=1,
        manifest_revision="rev-1",
        request_hash="a" * 64,
        adapter="mock",
        provider="mock",
        model="mock-model",
        pricing_version="v1",
        max_output_tokens=256,
        max_usd=Decimal("0.10"),
        idempotency_key=idempotency_key,
    )


def _make_gateway(conn: _TableConn, adapters: dict[str, Any] | None = None) -> SpendingGateway:
    def _factory() -> Any:
        return conn

    return SpendingGateway(conn_factory=_factory, adapters=adapters or {})


def test_scope_ref_from_db_datetime_and_invalid_type() -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    ref = _scope_ref_from_db("vk:1", "daily", now)
    assert ref.window_start == now

    with pytest.raises(TypeError, match="Expected datetime or str"):
        _scope_ref_from_db("vk:1", "daily", 12345)


@pytest.mark.anyio
async def test_dispatch_unregistered_adapter_raises() -> None:
    gw = _make_gateway(_TableConn(), adapters={})
    with pytest.raises(AdapterHaltedError, match="not registered"):
        await gw.dispatch(_make_request(), "op-1")


@pytest.mark.anyio
async def test_execute_operation_admission_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway(_TableConn())

    async def _halted(_req: OperationRequest) -> AdmissionResult:
        return AdmissionResult(
            status="adapter_halted",
            operation_id="op-1",
            operation_status="denied",
            scopes=[],
            denial_reason="adapter_halted",
        )

    monkeypatch.setattr(gw, "admit", _halted)
    with pytest.raises(AdapterHaltedError, match="is halted"):
        await gw.execute_operation(_make_request())

    async def _denied(_req: OperationRequest) -> AdmissionResult:
        return AdmissionResult(
            status="denied",
            operation_id="op-2",
            operation_status="denied",
            scopes=[],
            denial_reason="cap_exceeded",
        )

    monkeypatch.setattr(gw, "admit", _denied)
    with pytest.raises(IllegalStateTransitionError, match="operation not admitted"):
        await gw.execute_operation(_make_request())


@pytest.mark.anyio
async def test_execute_operation_dispatch_error_marks_uncertain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway(_TableConn())
    uncertain_calls: list[tuple[str, str]] = []

    async def _admitted(_req: OperationRequest) -> AdmissionResult:
        return AdmissionResult(
            status="admitted",
            operation_id="op-3",
            operation_status="reserved",
            scopes=[],
        )

    async def _claim(_op_id: str, **_kwargs: Any) -> None:
        return None

    async def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("socket timeout")

    async def _mark_uncertain(op_id: str, *, reason: str) -> None:
        uncertain_calls.append((op_id, reason))

    monkeypatch.setattr(gw, "admit", _admitted)
    monkeypatch.setattr(gw, "claim_executing", _claim)
    monkeypatch.setattr(gw, "dispatch", _boom)
    monkeypatch.setattr(gw, "mark_uncertain", _mark_uncertain)

    with pytest.raises(RuntimeError, match="socket timeout"):
        await gw.execute_operation(_make_request())

    assert len(uncertain_calls) == 1
    assert uncertain_calls[0][0] == "op-3"
    assert "dispatch_error:RuntimeError" in uncertain_calls[0][1]


@pytest.mark.anyio
async def test_reissue_requires_idempotency_key_or_runbook() -> None:
    gw = _make_gateway(_TableConn())
    with pytest.raises(IllegalStateTransitionError, match="explicit runbook override"):
        await gw.reissue_dispatch("op-1", _make_request(idempotency_key=None))


@pytest.mark.anyio
async def test_reissue_missing_or_non_uncertain_raises() -> None:
    conn_missing = _TableConn(
        one={"FROM operations": None, "FROM budget_reservations": None},
        many={"FROM operation_scopes": []},
    )
    with pytest.raises(IllegalStateTransitionError, match="missing"):
        await _make_gateway(conn_missing).reissue_dispatch("op-missing", _make_request())

    conn_bad_state = _TableConn(
        one={
            "FROM operations": ("reconciled", "r1"),
            "FROM budget_reservations": (
                "reconciled",
                "res-1",
                "c1",
                "2026-12-27",
                Decimal("0.10"),
            ),
        },
        many={"FROM operation_scopes": []},
    )
    with pytest.raises(IllegalStateTransitionError, match="reissue requires uncertain state"):
        await _make_gateway(conn_bad_state).reissue_dispatch("op-bad", _make_request())


@pytest.mark.anyio
async def test_reissue_happy_path_updates_scopes_and_reconciles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeUsage:
        provider_request_id = "req-123"
        provider_status = "ok"
        output_tokens = 128

    class _FakeResp:
        usage = _FakeUsage()

    class _FakeAdapter:
        def compute_actual_usd(self, _usage: Any, _ver: str) -> Decimal:
            return Decimal("0.04")

    conn = _TableConn(
        one={
            "FROM operations": ("uncertain", "r1"),
            "FROM budget_reservations": (
                "uncertain",
                "res-1",
                "caller-1",
                "2026-12-27",
                Decimal("0.10"),
            ),
        },
        many={
            "FROM operation_scopes": [("vk:1", "daily", "2026-12-27T00:00:00+00:00")],
            "FROM exposure_projections": [
                ("vk:1", "daily", "2026-12-27T00:00:00+00:00", Decimal("0.00"), Decimal("0.10"))
            ],
        },
    )
    gw = _make_gateway(conn, adapters={"mock": _FakeAdapter()})

    async def _dispatch(*_args: Any, **_kwargs: Any) -> Any:
        return _FakeResp()

    expected = cast("ReconciliationResult", object())

    async def _reconcile(*_args: Any, **_kwargs: Any) -> ReconciliationResult:
        return expected

    monkeypatch.setattr(gw, "dispatch", _dispatch)
    monkeypatch.setattr(gw, "reconcile", _reconcile)

    result = await gw.reissue_dispatch("op-unc", _make_request())
    assert result is expected
    assert any("UPDATE exposure_projections" in q for q, _ in conn.executed)
    assert any("INSERT INTO operation_ledger_events" in q for q, _ in conn.executed)
    assert any("UPDATE quarantine_records" in q for q, _ in conn.executed)
