"""Render a Meridian RunReceipt as a compact GitHub PR Markdown comment."""

from __future__ import annotations

import hmac
from decimal import Decimal

from meridian.schemas.v4 import RunReceipt


def _fmt_usd(value: Decimal) -> str:
    return f"${value:.2f}"


def render_receipt_markdown(
    receipt: RunReceipt,
    *,
    github_comment: bool = False,
) -> str:
    """Render ``receipt`` into a Markdown summary suitable for PR comments."""
    expected_hash = receipt.compute_receipt_hash()
    actual_hash = receipt.receipt_hash or ""
    hash_valid = bool(actual_hash) and hmac.compare_digest(actual_hash, expected_hash)
    short_hash = actual_hash[:12] if actual_hash else "unsigned"
    verify_badge = "VALID" if hash_valid else "INVALID"

    settled_usd = sum(
        (ev.reconciled_delta for ev in receipt.events),
        start=Decimal("0.00000000"),
    )
    uncertain_usd = sum(
        (ev.uncertain_delta for ev in receipt.events),
        start=Decimal("0.00000000"),
    )

    cap_usd: Decimal | None = None
    for op in receipt.operations:
        for scope in op.original_scopes:
            if scope.snapshot_cap is not None:
                cap_usd = (
                    scope.snapshot_cap if cap_usd is None else max(cap_usd, scope.snapshot_cap)
                )

    cap_str = _fmt_usd(cap_usd) if cap_usd is not None else "n/a"
    max_epoch = max(
        (op.workspace_epoch for op in receipt.operations if op.workspace_epoch is not None),
        default=1,
    )

    lines = [
        f"### Meridian Run Receipt · `{receipt.run_id}` · `sha256:{short_hash}`",
        "",
        (
            f"- **Cap:** {cap_str} | **Settled:** {_fmt_usd(settled_usd)} | "
            f"**Uncertain:** {_fmt_usd(uncertain_usd)} | "
            f"**Refused writes:** {len(receipt.refused_publications)}"
        ),
        (
            f"- **Manifest:** `{receipt.manifest_revision}` | "
            f"**Base:** `{receipt.base_commit[:7]}` (epoch {max_epoch})"
        ),
        (
            f"- **Activity:** {len(receipt.operations)} ops · "
            f"{len(receipt.events)} events · "
            f"{len(receipt.adapter_incidents)} incidents · "
            f"{len(receipt.reaper_log)} reaper actions"
        ),
        (f"- **Offline verify:** `meridian verify receipt.json` → **{verify_badge}**"),
    ]

    if github_comment:
        lines = [
            f"<!-- meridian-receipt:{receipt.run_id} -->",
            *lines,
            "",
            f"_Tamper-evident canonical SHA-256: `{actual_hash or 'none'}`_",
        ]

    return "\n".join(lines)
