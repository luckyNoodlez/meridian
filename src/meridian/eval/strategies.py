"""Evaluation strategy definitions (single_pass, two_stage, four_tier)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Strategy:
    name: str
    tiers: tuple[str, ...]
    description: str


STRATEGIES: tuple[Strategy, ...] = (
    Strategy(
        name="single_pass",
        tiers=("l4",),
        description="Strongest L4-class model only",
    ),
    Strategy(
        name="two_stage",
        tiers=("l2", "l4"),
        description="L2 analyst followed by L4 executor",
    ),
    Strategy(
        name="four_tier",
        tiers=("l1", "l2", "l3", "l4"),
        description="Full L1-L4 tiered Meridian pipeline",
    ),
)
