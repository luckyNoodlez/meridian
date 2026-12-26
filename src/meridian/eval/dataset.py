"""Validated, hashable JSONL evaluation cases."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Case:
    case_id: str
    category: str
    task: str


def load_dataset(path: Path) -> tuple[list[Case], str]:
    raw = path.read_bytes()
    cases = [Case(**json.loads(line)) for line in raw.splitlines() if line.strip()]
    if not cases or len({c.case_id for c in cases}) != len(cases):
        raise ValueError("dataset must be non-empty with unique case_id values")
    return cases, hashlib.sha256(raw).hexdigest()
