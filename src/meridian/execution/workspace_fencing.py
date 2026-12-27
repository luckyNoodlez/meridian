"""Workspace epoch fencing, stale-publication refusal, and atomic ``replace()``.

Also provides:
* ``GitWorktreeBoundary`` — per-epoch isolated git worktree creation/teardown
  via ``asyncio.to_thread`` (Windows-safe) with push disabled inside worktrees.
* ``frame_untrusted_input`` — strict nonce-delimited framing for untrusted repo
  inputs (diffs, logs, ``declared_claims``) before Judge/Verifier inspection.
* ``check_interrupt_base_commit`` — returns ``stale_base_rebase_required`` when
  ``main`` advances past ``base_commit`` before human interrupt approval.
* ``evaluate_oracle_mode`` — explicit degraded mode when no held-out oracle
  tests exist (marks agent-authored tests as same-origin review-required).
"""

from __future__ import annotations

import asyncio
import subprocess
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, Protocol

import psycopg
from pydantic import BaseModel

from meridian.context.prompts import new_nonce, wrap_untrusted
from meridian.execution.spending_gateway import ConnFactory, OperationRequest, SpendingGateway

_ZERO = Decimal("0.00000000")


class FencingError(Exception):
    """Base error raised on workspace epoch or publication fencing violations."""


class EpochMismatchError(FencingError):
    """Raised when an operation attempts to publish against a non-current workspace epoch."""


class EscalationRequiredError(FencingError):
    """Raised when replace() preconditions fail or replacement admission is denied."""


class _RollbackReplaceError(Exception):
    """Internal sentinel used to roll back the nested savepoint on denied replace()."""

    def __init__(self, reason: str | None) -> None:
        super().__init__(reason or "replace_denied")
        self.reason = reason


class ReplaceResult(BaseModel):
    """Outcome of atomically replacing a quarantined operation and advancing epoch."""

    status: Literal["replaced", "escalated"]
    old_operation_id: str
    new_operation_id: str | None = None
    new_epoch_id: int | None = None
    reason: str | None = None


class PublicationRefusal(BaseModel):
    """Record payload appended to ``refused_publications`` on stale-epoch mismatch."""

    run_id: str
    stage_id: str
    operation_id: str
    workspace_epoch: int
    head_epoch_at_attempt: int | None
    reason: str


class WorktreeBoundary(Protocol):
    """Filesystem isolation contract assigning a dedicated git worktree to each epoch."""

    async def prepare_worktree(
        self,
        run_id: str,
        stage_id: str,
        epoch_id: int,
        base_commit: str,
    ) -> Path:
        """Create an isolated git worktree with no push credentials."""
        ...

    async def revoke_worktree(self, worktree_path: Path) -> None:
        """Freeze or remove the worktree belonging to a revoked epoch."""
        ...


class GitWorktreeBoundary:
    """Per-epoch git worktree boundary using ``asyncio.to_thread`` (Windows-safe, no push)."""

    def __init__(self, repo_root: Path, worktree_root: Path) -> None:
        self._repo_root = repo_root
        self._worktree_root = worktree_root

    async def prepare_worktree(
        self,
        run_id: str,
        stage_id: str,
        epoch_id: int,
        base_commit: str,
    ) -> Path:
        target = self._worktree_root / run_id / stage_id / f"epoch-{epoch_id}"

        def _create() -> Path:
            target.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(  # noqa: S603
                ["git", "worktree", "add", "--detach", str(target), base_commit],  # noqa: S607
                cwd=self._repo_root,
                check=True,
                capture_output=True,
                text=True,
            )
            # Disable push inside Executor worktrees.
            subprocess.run(
                ["git", "config", "--worktree", "remote.origin.pushurl", "DISABLED"],  # noqa: S607
                cwd=target,
                check=False,
                capture_output=True,
                text=True,
            )
            return target

        return await asyncio.to_thread(_create)

    async def revoke_worktree(self, worktree_path: Path) -> None:
        def _remove() -> None:
            subprocess.run(  # noqa: S603
                ["git", "worktree", "remove", "--force", str(worktree_path)],  # noqa: S607
                cwd=self._repo_root,
                check=False,
                capture_output=True,
                text=True,
            )

        await asyncio.to_thread(_remove)


def frame_untrusted_input(label: str, content: str, *, nonce: str | None = None) -> str:
    """Wrap untrusted repo data (diffs, logs, declared_claims) with strict nonce delimiters."""
    boundary = nonce or new_nonce()
    return f"[{label}]\n{wrap_untrusted(content, boundary)}"


def check_interrupt_base_commit(
    *,
    base_commit: str,
    current_head: str,
) -> Literal["ok", "stale_base_rebase_required"]:
    """Invalidate pending interrupt approval if ``main`` moved past ``base_commit``."""
    return "ok" if base_commit == current_head else "stale_base_rebase_required"


def evaluate_oracle_mode(
    *,
    has_held_out_oracle: bool,
) -> tuple[
    Literal["standard", "degraded_no_oracle"],
    Literal["held_out_oracle", "degraded_same_origin_review_required"],
]:
    """Declare explicit degraded mode when a repo has no held-out oracle tests."""
    if has_held_out_oracle:
        return "standard", "held_out_oracle"
    return "degraded_no_oracle", "degraded_same_origin_review_required"


class WorkspaceFencer:
    """Epoch allocation, stale-publication refusal, and deadlock-safe atomic ``replace()``."""

    def __init__(
        self,
        conn_factory: ConnFactory,
        gateway: SpendingGateway,
        worktree_boundary: WorktreeBoundary | None = None,
    ) -> None:
        self._conn_factory = conn_factory
        self._gateway = gateway
        self._worktree_boundary = worktree_boundary

    async def allocate_initial_epoch(
        self,
        conn: psycopg.AsyncConnection[Any],
        *,
        run_id: str,
        stage_id: str,
        manifest_revision: str,
        operation_id: str,
    ) -> int:
        """Insert epoch 1 (referencing an existing operation) and bind ``workspace_heads``."""
        cur = await conn.execute(
            "INSERT INTO workspace_epochs ("
            "  run_id, stage_id, epoch_number, manifest_revision, owner_operation_id"
            ") VALUES (%s, %s, 1, %s, %s)"
            " RETURNING epoch_id",
            (run_id, stage_id, manifest_revision, operation_id),
        )
        row = await cur.fetchone()
        if row is None:
            raise RuntimeError("expected workspace_epochs row")
        epoch_id = int(row[0])
        await conn.execute(
            "INSERT INTO workspace_heads ("
            "  run_id, stage_id, current_epoch_id, current_owner_operation_id"
            ") VALUES (%s, %s, %s, %s)",
            (run_id, stage_id, epoch_id, operation_id),
        )
        return epoch_id

    async def verify_head_ownership(
        self,
        conn: psycopg.AsyncConnection[Any],
        *,
        run_id: str,
        stage_id: str,
        operation_id: str,
        workspace_epoch: int,
    ) -> tuple[int | None, str | None]:
        """Lock ``workspace_heads FOR UPDATE`` and return ``(current_epoch_id, owner_op_id)``."""
        cur = await conn.execute(
            "SELECT current_epoch_id, current_owner_operation_id"
            " FROM workspace_heads WHERE run_id = %s AND stage_id = %s FOR UPDATE",
            (run_id, stage_id),
        )
        row = await cur.fetchone()
        if row is None:
            return None, None
        return int(row[0]), str(row[1])

    async def refuse_stale_publication(
        self,
        conn: psycopg.AsyncConnection[Any],
        *,
        run_id: str,
        stage_id: str,
        operation_id: str,
        workspace_epoch: int,
        reason: str = "epoch_mismatch",
    ) -> PublicationRefusal | None:
        """Append ``refused_publications`` inside caller txn when epoch differs from head."""
        head_epoch, _ = await self.verify_head_ownership(
            conn,
            run_id=run_id,
            stage_id=stage_id,
            operation_id=operation_id,
            workspace_epoch=workspace_epoch,
        )
        if head_epoch == workspace_epoch:
            return None
        await conn.execute(
            "INSERT INTO refused_publications ("
            "  run_id, stage_id, operation_id, workspace_epoch,"
            "  head_epoch_at_attempt, reason"
            ") VALUES (%s, %s, %s, %s, %s, %s)",
            (run_id, stage_id, operation_id, workspace_epoch, head_epoch, reason),
        )
        return PublicationRefusal(
            run_id=run_id,
            stage_id=stage_id,
            operation_id=operation_id,
            workspace_epoch=workspace_epoch,
            head_epoch_at_attempt=head_epoch,
            reason=reason,
        )

    async def replace(  # noqa: PLR0911, PLR0912, PLR0915
        self,
        old_operation_id: str,
        new_request: OperationRequest,
        *,
        receiver_idempotency_valid: bool,
        stage_allows_replacement: bool,
        duplicate_effects_harmful: bool,
    ) -> ReplaceResult:
        """Canonically lock, savepoint-wrap revoke-first epoch swap + pending op + admit."""
        if receiver_idempotency_valid:
            return ReplaceResult(
                status="escalated",
                old_operation_id=old_operation_id,
                reason="use_reissue_for_idempotent_receiver",
            )
        if not stage_allows_replacement:
            return ReplaceResult(
                status="escalated",
                old_operation_id=old_operation_id,
                reason="stage_disallows_replacement",
            )
        if duplicate_effects_harmful:
            return ReplaceResult(
                status="escalated",
                old_operation_id=old_operation_id,
                reason="duplicate_effects_harmful",
            )

        async with self._conn_factory() as conn, conn.transaction():
            cur = await conn.execute(
                "SELECT run_id, stage_id, role, manifest_revision, workspace_epoch"
                " FROM operations WHERE operation_id = %s",
                (old_operation_id,),
            )
            old_meta = await cur.fetchone()
            if old_meta is None:
                return ReplaceResult(
                    status="escalated",
                    old_operation_id=old_operation_id,
                    reason="old_operation_missing",
                )
            run_id, stage_id, role, manifest_revision, old_epoch = old_meta

            cur = await conn.execute(
                "SELECT team_id FROM virtual_keys WHERE virtual_key_id = %s",
                (new_request.virtual_key_id,),
            )
            vk_meta = await cur.fetchone()
            if vk_meta is None:
                return ReplaceResult(
                    status="escalated",
                    old_operation_id=old_operation_id,
                    reason="virtual_key_invalid",
                )
            team_id = str(vk_meta[0])

            # Canonical lock order BEFORE touching workspace_heads:
            # teams -> virtual_keys -> exposure_projections (sorted) ->
            # workspace_heads -> operations -> budget_reservations.
            await conn.execute(
                "SELECT outstanding_cap_usd FROM teams WHERE team_id = %s FOR SHARE",
                (team_id,),
            )
            await conn.execute(
                "SELECT daily_cap_usd, monthly_cap_usd FROM virtual_keys"
                " WHERE virtual_key_id = %s FOR SHARE",
                (new_request.virtual_key_id,),
            )
            cur = await conn.execute(
                "SELECT date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',"
                "       date_trunc('month', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'"
            )
            trow = await cur.fetchone()
            if trow is None:
                raise RuntimeError("expected teams row")
            scopes_to_lock = sorted(
                [
                    (f"vk:{new_request.virtual_key_id}", "daily", trow[0]),
                    (f"vk:{new_request.virtual_key_id}", "monthly", trow[1]),
                    (f"acct:{team_id}", "outstanding", "infinity"),
                ],
                key=lambda x: (x[0], x[1], str(x[2])),
            )
            params: list[Any] = []
            for s_id, w_kind, w_start in scopes_to_lock:
                params.extend([s_id, w_kind, w_start])
            await conn.execute(
                "SELECT scope_id FROM exposure_projections"
                " WHERE (scope_id, window_kind, window_start) IN"
                "       ((%s, %s, %s), (%s, %s, %s), (%s, %s, %s))"
                " ORDER BY scope_id, window_kind, window_start"
                " FOR UPDATE",
                tuple(params),
            )
            head_epoch, _ = await self.verify_head_ownership(
                conn,
                run_id=str(run_id),
                stage_id=str(stage_id),
                operation_id=old_operation_id,
                workspace_epoch=int(old_epoch) if old_epoch is not None else -1,
            )
            if old_epoch is not None and head_epoch != int(old_epoch):
                return ReplaceResult(
                    status="escalated",
                    old_operation_id=old_operation_id,
                    reason="epoch_mismatch",
                )

            cur = await conn.execute(
                "SELECT status FROM operations WHERE operation_id = %s FOR UPDATE",
                (old_operation_id,),
            )
            old_op = await cur.fetchone()
            cur = await conn.execute(
                "SELECT status FROM budget_reservations WHERE operation_id = %s FOR UPDATE",
                (old_operation_id,),
            )
            _ = await cur.fetchone()
            cur = await conn.execute(
                "SELECT disposition FROM quarantine_records WHERE operation_id = %s",
                (old_operation_id,),
            )
            q_row = await cur.fetchone()
            if old_op is None or old_op[0] != "uncertain" or q_row is None or q_row[0] is not None:
                return ReplaceResult(
                    status="escalated",
                    old_operation_id=old_operation_id,
                    reason="old_operation_not_quarantined_uncertain",
                )

            # Nested savepoint: revoke-first -> pending op -> new epoch ->
            # head swap -> quarantine -> admit.
            new_op_id = uuid.uuid4().hex
            new_epoch_id: int
            try:
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE workspace_epochs SET revoked_at = now()"
                        " WHERE run_id = %s AND stage_id = %s AND revoked_at IS NULL",
                        (run_id, stage_id),
                    )
                    cur = await conn.execute(
                        "SELECT COALESCE(MAX(op_seq), 0) + 1 FROM operations"
                        " WHERE run_id = %s AND stage_id = %s AND role = %s",
                        (run_id, stage_id, role),
                    )
                    seq_row = await cur.fetchone()
                    if seq_row is None:
                        raise RuntimeError("expected next op_seq row")
                    next_op_seq = int(seq_row[0])

                    await conn.execute(
                        "INSERT INTO operations ("
                        "  operation_id, run_id, manifest_revision, stage_id, role, op_seq,"
                        "  virtual_key_id, request_hash, adapter, provider, model,"
                        "  pricing_version, max_usd, workspace_epoch, idempotency_key,"
                        "  status, finalized_at"
                        ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
                        " %s, %s, NULL, %s, 'pending', NULL)",
                        (
                            new_op_id,
                            run_id,
                            manifest_revision,
                            stage_id,
                            role,
                            next_op_seq,
                            new_request.virtual_key_id,
                            new_request.request_hash,
                            new_request.adapter,
                            new_request.provider,
                            new_request.model,
                            new_request.pricing_version,
                            new_request.max_usd,
                            new_request.idempotency_key,
                        ),
                    )
                    cur = await conn.execute(
                        "SELECT COALESCE(MAX(epoch_number), 0) + 1 FROM workspace_epochs"
                        " WHERE run_id = %s AND stage_id = %s",
                        (run_id, stage_id),
                    )
                    ep_num_row = await cur.fetchone()
                    if ep_num_row is None:
                        raise RuntimeError("expected next epoch_num row")
                    next_epoch_num = int(ep_num_row[0])

                    cur = await conn.execute(
                        "INSERT INTO workspace_epochs ("
                        "  run_id, stage_id, epoch_number, manifest_revision, owner_operation_id"
                        ") VALUES (%s, %s, %s, %s, %s)"
                        " RETURNING epoch_id",
                        (run_id, stage_id, next_epoch_num, manifest_revision, new_op_id),
                    )
                    ep_row = await cur.fetchone()
                    if ep_row is None:
                        raise RuntimeError("expected new workspace_epochs row")
                    new_epoch_id = int(ep_row[0])

                    await conn.execute(
                        "UPDATE operations SET workspace_epoch = %s WHERE operation_id = %s",
                        (new_epoch_id, new_op_id),
                    )
                    await conn.execute(
                        "UPDATE workspace_heads"
                        " SET current_epoch_id = %s, current_owner_operation_id = %s,"
                        " updated_at = now()"
                        " WHERE run_id = %s AND stage_id = %s",
                        (new_epoch_id, new_op_id, run_id, stage_id),
                    )
                    await conn.execute(
                        "UPDATE quarantine_records"
                        " SET disposition = 'replace', decided_at = now(),"
                        " replacement_operation_id = %s"
                        " WHERE operation_id = %s",
                        (new_op_id, old_operation_id),
                    )
                    adjusted_req = new_request.model_copy(
                        update={
                            "run_id": str(run_id),
                            "stage_id": str(stage_id),
                            "role": role,
                            "op_seq": next_op_seq,
                            "manifest_revision": str(manifest_revision),
                            "workspace_epoch": new_epoch_id,
                        }
                    )
                    admission = await self._gateway._admit_in_tx(
                        conn,
                        adjusted_req,
                        existing_pending_operation_id=new_op_id,
                        locks_already_held=True,
                    )
                    if admission.status in {"denied", "adapter_halted"}:
                        raise _RollbackReplaceError(admission.denial_reason)  # noqa: TRY301
            except _RollbackReplaceError as sentinel:
                return ReplaceResult(
                    status="escalated",
                    old_operation_id=old_operation_id,
                    reason=sentinel.reason,
                )

        return ReplaceResult(
            status="replaced",
            old_operation_id=old_operation_id,
            new_operation_id=new_op_id,
            new_epoch_id=new_epoch_id,
        )
