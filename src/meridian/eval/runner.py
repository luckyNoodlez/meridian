"""Reproducible local evaluation: measured pipeline smoke run, no fake scores."""

from __future__ import annotations

import asyncio
import time
from decimal import Decimal
from pathlib import Path

from meridian.config import load_config
from meridian.eval.dataset import load_dataset
from meridian.pipeline.factory import open_pipeline_runner
from meridian.schemas.requests import PipelineRequest


def run(path: Path) -> str:
    cases, digest = load_dataset(path)
    cfg = load_config()
    if not cfg.settings.mock_llm:
        raise RuntimeError("eval harness requires MOCK_LLM=true")

    async def evaluate() -> tuple[float, float, int, int]:
        elapsed: list[float] = []
        ok = failed = 0
        async with open_pipeline_runner(cfg) as pipeline:
            for case in cases:
                started = time.perf_counter()
                result = await pipeline.run(
                    PipelineRequest(task=case.task, run_budget_cap_usd=Decimal("1")),
                    caller_id="eval",
                )
                elapsed.append((time.perf_counter() - started) * 1000)
                ok += result.status in {"ok", "ok_with_warnings", "clarification_required"}
                failed += result.error is not None
        return sum(elapsed) / len(elapsed), sum(float(x) for x in elapsed), ok, failed

    avg_ms, total_ms, ok, failed = asyncio.run(evaluate())
    return (
        f"# Meridian evaluation smoke run\n\nDataset SHA-256: `{digest}`\n\n"
        f"Cases: {len(cases)}. One real mock pipeline execution per case.\n\n"
        "This verifies reproducible execution only. Strategy comparisons, quality scoring, "
        "cost comparison, and hard safety gate counts are not measured; "
        "no scores are fabricated.\n\n"
        "| Measure | Result |\n|---|---:|\n"
        f"| Mean latency (ms) | {avg_ms:.2f} |\n| Total latency (ms) | {total_ms:.2f} |\n"
        f"| Successful outcomes | {ok} |\n| Error outcomes | {failed} |\n"
    )
