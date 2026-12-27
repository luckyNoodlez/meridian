"""Offline deterministic chaos demo producing a tamper-evident RunReceipt."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from meridian.schemas.v4 import (
    AdapterIncidentRecord,
    FinancialEvent,
    ReaperLogRecord,
    ReceiptOperation,
    RefusedPublicationRecord,
    RunReceipt,
    ScopeSnapshot,
)

DEFAULT_DEMO_RUN_ID = "demo-chaos-001"
DEFAULT_MANIFEST_REVISION = "chaos-rev-1"
DEFAULT_BASE_COMMIT = "0000000000000000000000000000000000000000"


def build_chaos_receipt(
    *,
    run_id: str = DEFAULT_DEMO_RUN_ID,
    manifest_revision: str = DEFAULT_MANIFEST_REVISION,
    base_commit: str = DEFAULT_BASE_COMMIT,
) -> RunReceipt:
    """Build a deterministic RunReceipt showcasing Meridian's core safety invariants.

    Covered scenarios (no DB or API keys required):
    1. Cap contention: second operation is denied against the $1.00 daily cap.
    2. Provider overcharge: adapter incident recorded when actual_usd > max_usd.
    3. Lost reply: executing operation is quarantined by the reaper as uncertain_usd.
    4. Stale epoch: late publication from epoch 1 is refused after replacement to epoch 2.
    """
    window_start = datetime(2026, 12, 27, 0, 0, 0, tzinfo=UTC)
    expired_at = datetime(2026, 12, 27, 0, 10, 0, tzinfo=UTC)
    scope = ScopeSnapshot(
        scope_id="vk:demo-chaos",
        window_kind="daily",
        window_start=window_start,
        decision="admitted",
        snapshot_exposure=Decimal("0.60000000"),
        snapshot_cap=Decimal("1.00000000"),
    )
    denied_scope = ScopeSnapshot(
        scope_id="vk:demo-chaos",
        window_kind="daily",
        window_start=window_start,
        decision="denied",
        snapshot_exposure=Decimal("0.60000000"),
        snapshot_cap=Decimal("1.00000000"),
    )

    operations = [
        ReceiptOperation(
            operation_id=f"{run_id}:op-1",
            stage_id="execute",
            role="executor",
            op_seq=1,
            status="reconciled",
            max_usd=Decimal("0.40000000"),
            actual_usd=Decimal("0.45000000"),
            manifest_revision=manifest_revision,
            original_scopes=[scope],
            workspace_epoch=1,
        ),
        ReceiptOperation(
            operation_id=f"{run_id}:op-2",
            stage_id="execute",
            role="executor",
            op_seq=2,
            status="denied",
            max_usd=Decimal("0.60000000"),
            manifest_revision=manifest_revision,
            original_scopes=[denied_scope],
            denial_reason="daily_cap_exceeded",
            workspace_epoch=1,
        ),
        ReceiptOperation(
            operation_id=f"{run_id}:op-3",
            stage_id="execute",
            role="executor",
            op_seq=3,
            status="uncertain",
            max_usd=Decimal("0.20000000"),
            manifest_revision=manifest_revision,
            original_scopes=[scope],
            workspace_epoch=2,
        ),
    ]

    events = [
        FinancialEvent(
            event_id=1,
            operation_id=f"{run_id}:op-1",
            reservation_id=f"{run_id}:res-1",
            from_state=None,
            to_state="reserved",
            reserved_delta=Decimal("0.40000000"),
            reconciled_delta=Decimal("0.00000000"),
            uncertain_delta=Decimal("0.00000000"),
            actor="gateway",
            scopes=[scope],
        ),
        FinancialEvent(
            event_id=2,
            operation_id=f"{run_id}:op-1",
            reservation_id=f"{run_id}:res-1",
            from_state="reserved",
            to_state="reconciled",
            reserved_delta=Decimal("-0.40000000"),
            reconciled_delta=Decimal("0.45000000"),
            uncertain_delta=Decimal("0.00000000"),
            actor="provider_reconciliation",
            reason="settled_above_estimate",
            scopes=[scope],
        ),
        FinancialEvent(
            event_id=3,
            operation_id=f"{run_id}:op-3",
            reservation_id=f"{run_id}:res-3",
            from_state="executing",
            to_state="uncertain",
            reserved_delta=Decimal("-0.20000000"),
            reconciled_delta=Decimal("0.00000000"),
            uncertain_delta=Decimal("0.20000000"),
            actor="reaper",
            reason="lost_reply_lease_expired",
            scopes=[scope],
        ),
    ]

    receipt = RunReceipt(
        run_id=run_id,
        manifest_revision=manifest_revision,
        base_commit=base_commit,
        operations=operations,
        events=events,
        refused_publications=[
            RefusedPublicationRecord(
                run_id=run_id,
                stage_id="execute",
                operation_id=f"{run_id}:op-1",
                workspace_epoch=1,
                head_epoch_at_attempt=2,
                reason="stale_workspace_epoch",
            )
        ],
        reaper_log=[
            ReaperLogRecord(
                operation_id=f"{run_id}:op-3",
                reservation_id=f"{run_id}:res-3",
                decision="quarantined",
                lease_expired_at=expired_at,
            )
        ],
        adapter_incidents=[
            AdapterIncidentRecord(
                adapter="chaos-mock",
                operation_id=f"{run_id}:op-1",
                kind="overcharge",
                max_usd=Decimal("0.40000000"),
                actual_usd=Decimal("0.45000000"),
                detail="provider settled $0.45 against $0.40 max_usd reservation",
            )
        ],
    )
    return receipt.with_hash()


def format_chaos_summary(receipt: RunReceipt) -> str:
    """Format a compact human-readable summary of a chaos demo receipt."""
    digest = receipt.receipt_hash or ""
    lines = [
        f"CHAOS DEMO: {receipt.run_id} ({receipt.manifest_revision})",
        f"  operations:          {len(receipt.operations)} (reconciled=1, denied=1, uncertain=1)",
        f"  adapter_incidents:   {len(receipt.adapter_incidents)} (overcharge halted)",
        f"  reaper_log:          {len(receipt.reaper_log)} (quarantined as uncertain_usd)",
        f"  refused_publications:{len(receipt.refused_publications)} (stale workspace epoch)",
        f"  receipt_hash:        {digest}",
    ]
    return "\n".join(lines)
