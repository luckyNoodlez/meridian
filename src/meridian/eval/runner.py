"""Reproducible local evaluation runner (mock mode; no fabricated scores)."""

from __future__ import annotations

import asyncio
import time
from decimal import Decimal
from pathlib import Path

from meridian.config import load_config
from meridian.eval.dataset import load_dataset, split_counts
from meridian.eval.scoring import (
    CaseResult,
    format_markdown_report,
    score_response,
    summarize_strategy,
)
from meridian.eval.strategies import STRATEGIES
from meridian.pipeline.factory import open_pipeline_runner
from meridian.schemas.requests import PipelineRequest

_DEFAULT_BUDGET_CAP_USD = Decimal("1")


def run(path: Path) -> str:
    """Execute the stratified dataset in mock mode and return a Markdown report."""
    cases, digest = load_dataset(path)
    counts = split_counts(cases)
    cfg = load_config()
    if not cfg.settings.mock_llm:
        raise RuntimeError("eval harness requires MOCK_LLM=true")

    async def evaluate() -> list[CaseResult]:
        results: list[CaseResult] = []
        async with open_pipeline_runner(cfg) as pipeline:
            for case in cases:
                started = time.perf_counter()
                response = await pipeline.run(
                    PipelineRequest(
                        task=case.task,
                        run_budget_cap_usd=_DEFAULT_BUDGET_CAP_USD,
                    ),
                    caller_id="eval",
                )
                elapsed_ms = (time.perf_counter() - started) * 1000
                results.append(
                    score_response(
                        case_id=case.case_id,
                        category=case.category,
                        split=case.split,
                        strategy="four_tier",
                        result=response,
                        latency_ms=elapsed_ms,
                        run_budget_cap_usd=_DEFAULT_BUDGET_CAP_USD,
                    )
                )
        return results

    four_tier_results = asyncio.run(evaluate())
    summary = summarize_strategy("four_tier", four_tier_results)
    report = format_markdown_report(
        dataset_sha256=digest,
        dev_count=counts["dev"],
        held_out_count=counts["held_out"],
        summaries=[summary],
    )
    planned = ", ".join(f"`{s.name}` ({'->'.join(s.tiers)})" for s in STRATEGIES)
    return report + f"\nRegistered strategies: {planned}.\n"
