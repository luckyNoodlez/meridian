"""Builders shared by the Gate 3 routing / execution / pipeline tests."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any

from meridian.config import AppConfig, load_config
from meridian.execution.client import GatewayRequest, MockClient, MockReply, Responder
from meridian.pipeline.runner import PipelineRunner
from meridian.schemas import (
    Layer1Output,
    Layer2Output,
    Layer3Output,
    Layer4Output,
    PipelineRequest,
)
from meridian.schemas.common import TierName


class FakeClock:
    """Manually advanced monotonic clock."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class SleepRecorder:
    def __init__(self, clock: FakeClock | None = None) -> None:
        self.calls: list[float] = []
        self._clock = clock

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)
        if self._clock is not None:
            self._clock.advance(seconds)


def mock_config() -> AppConfig:
    """Real config/*.yaml in mock mode (caller must use the clean_env fixture)."""
    return load_config(environ={})


def with_models(config: AppConfig, **updates: Any) -> AppConfig:
    """Copy ``config`` with models.yaml sections replaced (validated again)."""
    data = config.models.model_dump()
    for key, value in updates.items():
        data[key] = value
    models = type(config.models).model_validate(data)
    return dataclasses.replace(config, models=models)


def l1_data(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "status": "ok",
        "complexity": "simple",
        "ambiguity_detected": False,
        "clarifying_question": "",
        "requirements": ["Make the sentence formal."],
        "load_bearing_risks": [],
        "polish_notes": [],
        "contradictions": [],
        "runtime_caveats": [],
        "assumptions": [],
        "initial_draft": "Dear team, the meeting has moved to 3 pm.",
        "suggested_next_hop": "auto_exit",
        "confidence": "high",
        "confidence_rationale": "Short, unambiguous rewrite.",
    }
    data.update(overrides)
    return data


def l1_ok(**overrides: Any) -> Layer1Output:
    return Layer1Output.model_validate(l1_data(**overrides))


def l1_clarify(question: str = "Which audience is this for?") -> Layer1Output:
    return l1_ok(
        status="clarify",
        ambiguity_detected=True,
        clarifying_question=question,
        requirements=[],
        initial_draft="",
        suggested_next_hop="stop_for_user",
        confidence="low",
    )


def l2_out(**overrides: Any) -> Layer2Output:
    data: dict[str, Any] = {
        "requirement_updates": [],
        "risk_updates": [],
        "new_risks": [],
        "contradictions": [],
        "key_findings": [],
        "confidence": "high",
        "confidence_rationale": "ok",
    }
    data.update(overrides)
    return Layer2Output.model_validate(data)


def l3_out(**overrides: Any) -> Layer3Output:
    data: dict[str, Any] = {
        "resolved_requirement_updates": [],
        "risk_updates": [],
        "contradiction_resolutions": [],
        "execution_blueprint": "Write the formal sentence.",
        "discarded_findings_with_reason": [],
        "assumptions_verified": [],
    }
    data.update(overrides)
    return Layer3Output.model_validate(data)


def l4_out(**overrides: Any) -> Layer4Output:
    data: dict[str, Any] = {
        "final_output": "Dear team, the meeting has been moved to 3 pm.",
        "requirement_ids_addressed": ["R01"],
        "requirement_ids_unresolved": [],
        "risk_ids_addressed": [],
        "risk_ids_unresolved": [],
        "assumptions_introduced": [],
        "source_ids_used": [],
        "output_format": "plain",
    }
    data.update(overrides)
    return Layer4Output.model_validate(data)


def request(
    task: str = "Rewrite formally: hey team, meeting moved to 3.",
    *,
    mode: str = "full",
    category: str = "text_rewrite",
    sources: Iterable[Any] = (),
) -> PipelineRequest:
    return PipelineRequest.model_validate(
        {
            "task": task,
            "mode": mode,
            "caller_task_category": category,
            "raw_sources": list(sources),
            "run_budget_cap_usd": Decimal("1.00"),
        }
    )


def make_runner(
    config: AppConfig,
    script: Mapping[TierName, Iterable[MockReply]] | None = None,
    *,
    responder: Responder | None = None,
    **kwargs: Any,
) -> tuple[PipelineRunner, MockClient]:
    client = MockClient(script, responder=responder)
    kwargs.setdefault("sleep", SleepRecorder())
    return PipelineRunner(config, client=client, **kwargs), client


def tiers_called(calls: Iterable[GatewayRequest]) -> list[str]:
    """Distinct tiers in call order."""
    seen: list[str] = []
    for call in calls:
        if call.tier not in seen:
            seen.append(call.tier)
    return seen
