"""Validated, hashable, stratified JSONL evaluation cases."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

Category = Literal[
    "normal",
    "ambiguous",
    "adversarial",
    "multi_constraint",
    "long_context",
]
Split = Literal["dev", "held_out"]

VALID_CATEGORIES: frozenset[str] = frozenset(
    {"normal", "ambiguous", "adversarial", "multi_constraint", "long_context"}
)
VALID_SPLITS: frozenset[str] = frozenset({"dev", "held_out"})


@dataclass(frozen=True)
class Case:
    case_id: str
    category: str
    task: str
    split: str = "dev"


def load_dataset(path: Path) -> tuple[list[Case], str]:
    """Load JSONL evaluation cases and return (cases, sha256_hex)."""
    raw = path.read_bytes()
    cases = [Case(**json.loads(line)) for line in raw.splitlines() if line.strip()]
    if not cases or len({c.case_id for c in cases}) != len(cases):
        raise ValueError("dataset must be non-empty with unique case_id values")
    for c in cases:
        if c.split not in VALID_SPLITS:
            raise ValueError(f"invalid split {c.split!r} for case {c.case_id!r}")
    return cases, hashlib.sha256(raw).hexdigest()


def split_counts(cases: list[Case]) -> dict[str, int]:
    """Count cases per split."""
    return {
        "dev": sum(c.split == "dev" for c in cases),
        "held_out": sum(c.split == "held_out" for c in cases),
    }


def category_counts(cases: list[Case]) -> dict[str, int]:
    """Count cases per category."""
    counts: dict[str, int] = {}
    for c in cases:
        counts[c.category] = counts.get(c.category, 0) + 1
    return counts
