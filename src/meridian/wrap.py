"""Execute a command and emit a tamper-evident RunReceipt."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Literal

from meridian.egress_proxy import BlockingEgressProxy, EgressReport
from meridian.schemas.v4 import OperationState, ReceiptOperation, RunReceipt

DEFAULT_WRAP_RUN_ID = "wrap-run-001"
DEFAULT_WRAP_MANIFEST = "wrap-rev-1"
DEFAULT_WRAP_BASE_COMMIT = "0000000000000000000000000000000000000000"

EgressMode = Literal["off", "block"]


@dataclass(frozen=True)
class WrapResult:
    """Outcome of executing a wrapped command."""

    returncode: int
    receipt: RunReceipt
    receipt_path: Path | None = None
    egress_report: EgressReport | None = None


def build_wrap_receipt(
    *,
    returncode: int,
    run_id: str = DEFAULT_WRAP_RUN_ID,
    manifest_revision: str = DEFAULT_WRAP_MANIFEST,
    base_commit: str = DEFAULT_WRAP_BASE_COMMIT,
    stage_id: str = "wrap",
    egress_blocked_count: int = 0,
) -> RunReceipt:
    """Build a signed RunReceipt recording a wrapped command execution.

    A non-zero exit code is recorded as ``status="released"`` with
    ``denial_reason="exit_code_<N>"``. When ``egress_mode="block"`` intercepts
    outbound requests on a zero-exit run, ``status="denied"`` is recorded with
    ``denial_reason="egress_blocked_<N>"``. Proxy-env interception covers
    proxy-aware HTTP clients only, not raw sockets ignoring ``*_PROXY``.
    """
    if returncode != 0:
        status: OperationState = "released"
        denial_reason: str | None = f"exit_code_{returncode}"
    elif egress_blocked_count > 0:
        status = "denied"
        denial_reason = f"egress_blocked_{egress_blocked_count}"
    else:
        status = "reconciled"
        denial_reason = None

    op = ReceiptOperation(
        operation_id=f"{run_id}:op-1",
        stage_id=stage_id,
        role="tool",
        op_seq=1,
        status=status,
        max_usd=Decimal("0.00000000"),
        actual_usd=Decimal("0.00000000"),
        manifest_revision=manifest_revision,
        denial_reason=denial_reason,
        workspace_epoch=1,
    )
    return RunReceipt(
        run_id=run_id,
        manifest_revision=manifest_revision,
        base_commit=base_commit,
        operations=[op],
    ).with_hash()


def run_wrapped(
    command: Sequence[str],
    *,
    run_id: str = DEFAULT_WRAP_RUN_ID,
    manifest_revision: str = DEFAULT_WRAP_MANIFEST,
    base_commit: str = DEFAULT_WRAP_BASE_COMMIT,
    stage_id: str = "wrap",
    receipt_path: Path | None = None,
    egress_mode: EgressMode = "off",
) -> WrapResult:
    """Run ``command`` and optionally persist the signed RunReceipt JSON."""
    egress_report: EgressReport | None = None
    if egress_mode == "block":
        with BlockingEgressProxy() as proxy:
            env = {**os.environ, **proxy.env_overrides()}
            completed = subprocess.run(list(command), check=False, env=env)  # noqa: S603
            egress_report = proxy.report()
    else:
        completed = subprocess.run(list(command), check=False)  # noqa: S603

    receipt = build_wrap_receipt(
        returncode=completed.returncode,
        run_id=run_id,
        manifest_revision=manifest_revision,
        base_commit=base_commit,
        stage_id=stage_id,
        egress_blocked_count=0 if egress_report is None else egress_report.blocked_count,
    )
    if receipt_path is not None:
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        receipt_path.write_text(receipt.model_dump_json(indent=2), encoding="utf-8")
    return WrapResult(
        returncode=completed.returncode,
        receipt=receipt,
        receipt_path=receipt_path,
        egress_report=egress_report,
    )
