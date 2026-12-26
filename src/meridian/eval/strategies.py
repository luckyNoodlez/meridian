"""Deterministic offline strategy cost models; no scores are fabricated."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Strategy:
    name: str
    tiers: tuple[str, ...]


STRATEGIES = (
    Strategy("single_pass", ("l4",)),
    Strategy("two_stage", ("l2", "l4")),
    Strategy("four_tier", ("l1", "l2", "l3", "l4")),
)
