"""Unit tests covering offline and error-guard branches of WorkspaceFencer."""

from __future__ import annotations

import subprocess
from decimal import Decimal
from pathlib import Path
from types import TracebackType
from typing import Any, cast

import pytest

from meridian.execution.spending_gateway import OperationRequest
from meridian.execution.workspace_fencing import (
    GitWorktreeBoundary,
    WorkspaceFencer,
    evaluate_oracle_mode,
)


class _FakeCursor:
    def __init__(self, row: tuple[Any, ...] | None) -> None:
        self._row = row

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._row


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


class _FakeConn:
    def __init__(self, rows: list[tuple[Any, ...] | None]) -> None:
        self._rows = list(rows)
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def transaction(self) -> _FakeTx:
        return _FakeTx()

    async def execute(self, query: str, params: tuple[Any, ...] = ()) -> _FakeCursor:
        self.executed.append((query, params))
        if any(kw in query for kw in ("SELECT", "RETURNING")):
            row = self._rows.pop(0) if self._rows else None
            return _FakeCursor(row)
        return _FakeCursor(None)

    async def __aenter__(self) -> _FakeConn:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None


def _make_request() -> OperationRequest:
    return OperationRequest(
        run_id="r1",
        stage_id="s1",
        role="executor",
        op_seq=2,
        virtual_key_id=1,
        manifest_revision="rev-1",
        request_hash="a" * 64,
        adapter="mock",
        provider="mock",
        model="mock-model",
        pricing_version="v1",
        max_output_tokens=256,
        max_usd=Decimal("0.10"),
        idempotency_key="idem-1",
    )


def _make_fencer(conn: _FakeConn) -> WorkspaceFencer:
    def _factory() -> Any:
        return conn

    return WorkspaceFencer(conn_factory=_factory, gateway=cast("Any", object()))


@pytest.mark.anyio
async def test_git_worktree_boundary_prepare_and_revoke(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[list[str], Path]] = []

    def _fake_run(cmd: list[str], *, cwd: Path, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append((cmd, cwd))
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(subprocess, "run", _fake_run)

    repo_root = tmp_path / "repo"
    wt_root = tmp_path / "worktrees"
    boundary = GitWorktreeBoundary(repo_root=repo_root, worktree_root=wt_root)

    target = await boundary.prepare_worktree("run-1", "stage-a", 2, "abc1234")
    assert target == wt_root / "run-1" / "stage-a" / "epoch-2"
    assert target.parent.exists()
    assert calls[0][0][:4] == ["git", "worktree", "add", "--detach"]
    assert calls[1][0][:4] == ["git", "config", "--worktree", "remote.origin.pushurl"]

    await boundary.revoke_worktree(target)
    assert calls[2][0][:4] == ["git", "worktree", "remove", "--force"]


def test_evaluate_oracle_mode() -> None:
    assert evaluate_oracle_mode(has_held_out_oracle=True) == (
        "standard",
        "held_out_oracle",
    )
    assert evaluate_oracle_mode(has_held_out_oracle=False) == (
        "degraded_no_oracle",
        "degraded_same_origin_review_required",
    )


@pytest.mark.anyio
async def test_allocate_initial_epoch_missing_row_raises() -> None:
    conn = _FakeConn(rows=[None])
    fencer = _make_fencer(conn)

    with pytest.raises(RuntimeError, match="expected workspace_epochs row"):
        await fencer.allocate_initial_epoch(
            cast("Any", conn),
            run_id="r1",
            stage_id="s1",
            manifest_revision="m1",
            operation_id="op1",
        )


@pytest.mark.anyio
async def test_verify_head_ownership_missing_returns_none_pair() -> None:
    conn = _FakeConn(rows=[None])
    fencer = _make_fencer(conn)

    epoch_id, owner = await fencer.verify_head_ownership(
        cast("Any", conn),
        run_id="r1",
        stage_id="s1",
        operation_id="op1",
        workspace_epoch=1,
    )
    assert (epoch_id, owner) == (None, None)


@pytest.mark.anyio
async def test_refuse_stale_publication_match_and_mismatch() -> None:
    conn_ok = _FakeConn(rows=[(3, "op-head")])
    fencer_ok = _make_fencer(conn_ok)
    assert (
        await fencer_ok.refuse_stale_publication(
            cast("Any", conn_ok),
            run_id="r1",
            stage_id="s1",
            operation_id="op-1",
            workspace_epoch=3,
        )
        is None
    )

    conn_stale = _FakeConn(rows=[(4, "op-head")])
    fencer_stale = _make_fencer(conn_stale)
    refusal = await fencer_stale.refuse_stale_publication(
        cast("Any", conn_stale),
        run_id="r1",
        stage_id="s1",
        operation_id="op-1",
        workspace_epoch=2,
        reason="epoch_mismatch",
    )
    assert refusal is not None
    assert refusal.head_epoch_at_attempt == 4
    assert refusal.workspace_epoch == 2
    assert any("INSERT INTO refused_publications" in q for q, _ in conn_stale.executed)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("kwargs", "expected_reason"),
    [
        (
            {
                "receiver_idempotency_valid": False,
                "stage_allows_replacement": False,
                "duplicate_effects_harmful": False,
            },
            "stage_disallows_replacement",
        ),
        (
            {
                "receiver_idempotency_valid": False,
                "stage_allows_replacement": True,
                "duplicate_effects_harmful": True,
            },
            "duplicate_effects_harmful",
        ),
    ],
)
async def test_replace_policy_escalations(kwargs: dict[str, bool], expected_reason: str) -> None:
    fencer = _make_fencer(_FakeConn(rows=[]))
    res = await fencer.replace("old-op", _make_request(), **kwargs)
    assert res.status == "escalated"
    assert res.reason == expected_reason


@pytest.mark.anyio
async def test_replace_missing_old_op_and_invalid_vk() -> None:
    fencer_missing = _make_fencer(_FakeConn(rows=[None]))
    res1 = await fencer_missing.replace(
        "old-op",
        _make_request(),
        receiver_idempotency_valid=False,
        stage_allows_replacement=True,
        duplicate_effects_harmful=False,
    )
    assert res1.reason == "old_operation_missing"

    fencer_vk = _make_fencer(_FakeConn(rows=[("r1", "s1", "executor", "rev-1", 1), None]))
    res2 = await fencer_vk.replace(
        "old-op",
        _make_request(),
        receiver_idempotency_valid=False,
        stage_allows_replacement=True,
        duplicate_effects_harmful=False,
    )
    assert res2.reason == "virtual_key_invalid"


@pytest.mark.anyio
async def test_replace_missing_time_row_raises() -> None:
    # SELECT old_meta, SELECT vk_meta, SELECT teams, SELECT vks, SELECT date_trunc -> None
    conn = _FakeConn(
        rows=[
            ("r1", "s1", "executor", "rev-1", 1),
            ("team-1",),
            (Decimal("10.00"),),
            (Decimal("5.00"), Decimal("20.00")),
            None,
        ]
    )
    fencer = _make_fencer(conn)
    with pytest.raises(RuntimeError, match="expected teams row"):
        await fencer.replace(
            "old-op",
            _make_request(),
            receiver_idempotency_valid=False,
            stage_allows_replacement=True,
            duplicate_effects_harmful=False,
        )


class _TableConn(_FakeConn):
    def __init__(self, responses: dict[str, tuple[Any, ...] | None]) -> None:
        super().__init__(rows=[])
        self._responses = responses

    async def execute(self, query: str, params: tuple[Any, ...] = ()) -> _FakeCursor:
        self.executed.append((query, params))
        for key, row in self._responses.items():
            if key in query:
                return _FakeCursor(row)
        return _FakeCursor(None)


@pytest.mark.anyio
async def test_replace_epoch_mismatch_and_not_quarantined() -> None:
    conn_mismatch = _TableConn(
        {
            "SELECT run_id, stage_id": ("r1", "s1", "executor", "rev-1", 1),
            "SELECT team_id FROM virtual_keys": ("team-1",),
            "date_trunc": ("2026-01-01", "2026-01-01"),
            "FROM workspace_heads": (2, "other-op"),
        }
    )
    res1 = await _make_fencer(conn_mismatch).replace(
        "old-op",
        _make_request(),
        receiver_idempotency_valid=False,
        stage_allows_replacement=True,
        duplicate_effects_harmful=False,
    )
    assert res1.reason == "epoch_mismatch"

    conn_not_q = _TableConn(
        {
            "SELECT run_id, stage_id": ("r1", "s1", "executor", "rev-1", 1),
            "SELECT team_id FROM virtual_keys": ("team-1",),
            "date_trunc": ("2026-01-01", "2026-01-01"),
            "FROM workspace_heads": (1, "old-op"),
            "SELECT status FROM operations": ("reconciled",),
            "SELECT status FROM budget_reservations": ("released",),
            "FROM quarantine_records": (None,),
        }
    )
    res2 = await _make_fencer(conn_not_q).replace(
        "old-op",
        _make_request(),
        receiver_idempotency_valid=False,
        stage_allows_replacement=True,
        duplicate_effects_harmful=False,
    )
    assert res2.reason == "old_operation_not_quarantined_uncertain"
