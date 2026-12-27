"""Offline, Decimal-exact cost comparison between two RunReceipt artifacts."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from meridian.schemas.v4 import RunReceipt

_ZERO = Decimal("0")
_QUANT = Decimal("0.00000001")


def _fmt_usd(value: Decimal) -> str:
    return f"{value.quantize(_QUANT):f}"


def _fmt_signed_usd(value: Decimal) -> str:
    q = value.quantize(_QUANT)
    sign = "+" if q > _ZERO else ""
    return f"{sign}{q:f}"


@dataclass(frozen=True)
class StageCostSummary:
    """Aggregated cost metrics for a single stage_id."""

    stage_id: str
    base_ops: int
    head_ops: int
    base_actual_usd: Decimal
    head_actual_usd: Decimal
    base_max_usd: Decimal
    head_max_usd: Decimal

    @property
    def delta_actual_usd(self) -> Decimal:
        return self.head_actual_usd - self.base_actual_usd

    @property
    def delta_max_usd(self) -> Decimal:
        return self.head_max_usd - self.base_max_usd

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage_id": self.stage_id,
            "base_ops": self.base_ops,
            "head_ops": self.head_ops,
            "base_actual_usd": _fmt_usd(self.base_actual_usd),
            "head_actual_usd": _fmt_usd(self.head_actual_usd),
            "delta_actual_usd": _fmt_usd(self.delta_actual_usd),
            "base_max_usd": _fmt_usd(self.base_max_usd),
            "head_max_usd": _fmt_usd(self.head_max_usd),
            "delta_max_usd": _fmt_usd(self.delta_max_usd),
        }


@dataclass(frozen=True)
class CostDiffReport:
    """Structured cost diff between a base and head RunReceipt."""

    base_run_id: str
    head_run_id: str
    base_ops: int
    head_ops: int
    base_actual_usd: Decimal
    head_actual_usd: Decimal
    base_max_usd: Decimal
    head_max_usd: Decimal
    base_unsettled_ops: int
    head_unsettled_ops: int
    stages: tuple[StageCostSummary, ...]

    @property
    def delta_actual_usd(self) -> Decimal:
        return self.head_actual_usd - self.base_actual_usd

    @property
    def delta_max_usd(self) -> Decimal:
        return self.head_max_usd - self.base_max_usd

    @property
    def delta_pct(self) -> Decimal | None:
        if self.base_actual_usd == _ZERO:
            return None
        return ((self.delta_actual_usd / self.base_actual_usd) * Decimal("100")).quantize(
            Decimal("0.01")
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "base_run_id": self.base_run_id,
            "head_run_id": self.head_run_id,
            "base_ops": self.base_ops,
            "head_ops": self.head_ops,
            "base_actual_usd": _fmt_usd(self.base_actual_usd),
            "head_actual_usd": _fmt_usd(self.head_actual_usd),
            "delta_actual_usd": _fmt_usd(self.delta_actual_usd),
            "delta_pct": None if self.delta_pct is None else f"{self.delta_pct:f}",
            "base_max_usd": _fmt_usd(self.base_max_usd),
            "head_max_usd": _fmt_usd(self.head_max_usd),
            "delta_max_usd": _fmt_usd(self.delta_max_usd),
            "base_unsettled_ops": self.base_unsettled_ops,
            "head_unsettled_ops": self.head_unsettled_ops,
            "stages": [s.to_dict() for s in self.stages],
        }


def _aggregate_stages(receipt: RunReceipt) -> dict[str, tuple[int, Decimal, Decimal]]:
    buckets: dict[str, tuple[int, Decimal, Decimal]] = {}
    for op in receipt.operations:
        count, actual, max_usd = buckets.get(op.stage_id, (0, _ZERO, _ZERO))
        op_actual = op.actual_usd if op.actual_usd is not None else _ZERO
        buckets[op.stage_id] = (count + 1, actual + op_actual, max_usd + op.max_usd)
    return buckets


def compute_cost_diff(base: RunReceipt, head: RunReceipt) -> CostDiffReport:
    """Compute a Decimal-exact cost diff between two RunReceipt instances."""
    base_stages = _aggregate_stages(base)
    head_stages = _aggregate_stages(head)
    all_stage_ids = sorted(set(base_stages) | set(head_stages))

    stages: list[StageCostSummary] = []
    for stage_id in all_stage_ids:
        b_cnt, b_act, b_max = base_stages.get(stage_id, (0, _ZERO, _ZERO))
        h_cnt, h_act, h_max = head_stages.get(stage_id, (0, _ZERO, _ZERO))
        stages.append(
            StageCostSummary(
                stage_id=stage_id,
                base_ops=b_cnt,
                head_ops=h_cnt,
                base_actual_usd=b_act,
                head_actual_usd=h_act,
                base_max_usd=b_max,
                head_max_usd=h_max,
            )
        )

    base_actual = sum((s.base_actual_usd for s in stages), start=_ZERO)
    head_actual = sum((s.head_actual_usd for s in stages), start=_ZERO)
    base_max = sum((s.base_max_usd for s in stages), start=_ZERO)
    head_max = sum((s.head_max_usd for s in stages), start=_ZERO)

    return CostDiffReport(
        base_run_id=base.run_id,
        head_run_id=head.run_id,
        base_ops=len(base.operations),
        head_ops=len(head.operations),
        base_actual_usd=base_actual,
        head_actual_usd=head_actual,
        base_max_usd=base_max,
        head_max_usd=head_max,
        base_unsettled_ops=sum(1 for op in base.operations if op.actual_usd is None),
        head_unsettled_ops=sum(1 for op in head.operations if op.actual_usd is None),
        stages=tuple(stages),
    )


def format_cost_diff_json(report: CostDiffReport) -> str:
    """Serialize a CostDiffReport to canonical pretty-printed JSON."""
    return json.dumps(report.to_dict(), indent=2, sort_keys=True)


def format_cost_diff_markdown(report: CostDiffReport) -> str:
    """Render a CostDiffReport as a concise Markdown summary table."""
    pct = "n/a" if report.delta_pct is None else f"{report.delta_pct:+}%"
    lines = [
        f"## Cost Diff: `{report.base_run_id}` -> `{report.head_run_id}`",
        "",
        f"- **Actual USD:** `${_fmt_usd(report.base_actual_usd)}` -> "
        f"`${_fmt_usd(report.head_actual_usd)}` "
        f"(`{_fmt_signed_usd(report.delta_actual_usd)}`, {pct})",
        f"- **Reserved (max) USD:** `${_fmt_usd(report.base_max_usd)}` -> "
        f"`${_fmt_usd(report.head_max_usd)}` (`{_fmt_signed_usd(report.delta_max_usd)}`)",
        f"- **Operations:** {report.base_ops} -> {report.head_ops} "
        f"(unsettled: {report.base_unsettled_ops} -> {report.head_unsettled_ops})",
    ]
    if report.stages:
        lines.extend(
            [
                "",
                "| Stage | Ops (base -> head) | Base Actual | Head Actual | Delta Actual |",
                "|---|---:|---:|---:|---:|",
            ]
        )
        for s in report.stages:
            lines.append(
                f"| `{s.stage_id}` | {s.base_ops} -> {s.head_ops} | "
                f"${_fmt_usd(s.base_actual_usd)} | ${_fmt_usd(s.head_actual_usd)} | "
                f"{_fmt_signed_usd(s.delta_actual_usd)} |"
            )
    return "\n".join(lines)
