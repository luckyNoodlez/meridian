"""Single-attempt gateway client contract and the deterministic MockClient.

``AsyncGatewayClient`` is the ONE interface the attempt layer calls. A client
performs exactly one HTTP request per ``complete()`` call: it never retries,
never falls back to another alias and never sleeps (the application in
``execution/attempts.py`` is the single retry owner, spec 1.4 / 5.2).

Gate 3 ships only ``MockClient``: deterministic, zero network, zero cost. It
imports no HTTP library and opens no socket; the socket-trap fixture proves
that in the test suite. The LiteLLM-backed client (httpx with
``max_retries=0``) arrives in Gate 5; until then live mode refuses to build a
client instead of pretending.
"""

from __future__ import annotations

import abc
import asyncio
import hashlib
from collections import deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, ClassVar, Final, Literal

from meridian.config import Settings
from meridian.context.prompts import ChatMessage, ParsedPrompt, parse_prompt
from meridian.errors import ConfigurationError
from meridian.schemas.common import TierName
from meridian.schemas.layers import (
    Layer1Output,
    Layer2Output,
    Layer3Output,
    Layer4Output,
    RequirementStatusUpdate,
)

GatewayErrorKind = Literal["timeout", "transport", "http"]
HTTP_TOO_MANY_REQUESTS: Final = 429
HTTP_SERVER_ERROR_MIN: Final = 500


@dataclass(frozen=True, slots=True)
class GatewayRequest:
    attempt_id: str
    tier: TierName
    alias: str
    messages: tuple[ChatMessage, ...]
    max_output_tokens: int
    timeout_s: float

    def __repr__(self) -> str:  # messages hold prompt text: never print them
        return (
            f"GatewayRequest(attempt_id={self.attempt_id!r}, tier={self.tier!r}, "
            f"alias={self.alias!r}, messages={len(self.messages)})"
        )


@dataclass(frozen=True, slots=True)
class GatewayResponse:
    content: str = field(repr=False)  # raw model text: never logged
    actual_model: str = "unknown"
    provider: str = "unknown"
    http_status: int = 200
    input_tokens: int | None = None
    output_tokens: int | None = None
    reported_cost_usd: Decimal | None = None


class GatewayError(Exception):
    """One failed gateway call. Carries a safe message and classification only."""

    def __init__(
        self,
        kind: GatewayErrorKind,
        *,
        http_status: int | None = None,
        retry_after_s: float | None = None,
        alias_specific: bool = False,
    ) -> None:
        self.kind: GatewayErrorKind = kind
        self.http_status = http_status
        self.retry_after_s = retry_after_s
        # True when an auth/config failure is tied to this alias only (e.g. its
        # provider key), so switching to the backup alias may help.
        self.alias_specific = alias_specific
        super().__init__(
            f"gateway {kind} error" + (f" (HTTP {http_status})" if http_status else "")
        )

    @property
    def retryable(self) -> bool:
        """Transport errors, timeouts, HTTP 429 and 5xx are retryable (spec 5.1)."""
        if self.kind in ("timeout", "transport"):
            return True
        status = self.http_status or 0
        return status == HTTP_TOO_MANY_REQUESTS or status >= HTTP_SERVER_ERROR_MIN

    @property
    def counts_for_breaker(self) -> bool:
        return self.retryable

    @property
    def reason(self) -> str:
        return f"http_{self.http_status}" if self.kind == "http" else self.kind


class AsyncGatewayClient(abc.ABC):
    """Single-attempt client. Implementations must not retry or fall back."""

    is_mock: ClassVar[bool] = False

    @abc.abstractmethod
    async def complete(self, request: GatewayRequest) -> GatewayResponse:
        """Send exactly one request. Raise ``GatewayError`` on failure."""


# --------------------------------------------------------------------------- mock
@dataclass(frozen=True, slots=True)
class MockReply:
    """One scripted MockClient outcome."""

    content: str | None = field(default=None, repr=False)
    error: GatewayError | None = None
    hang: bool = False  # never returns; only cancellation or timeout ends it
    actual_model: str | None = None

    @classmethod
    def ok(
        cls,
        content: str | Layer1Output | Layer2Output | Layer3Output | Layer4Output,
        *,
        actual_model: str | None = None,
    ) -> MockReply:
        text = content if isinstance(content, str) else content.model_dump_json()
        return cls(content=text, actual_model=actual_model)

    @classmethod
    def fail(cls, error: GatewayError) -> MockReply:
        return cls(error=error)

    @classmethod
    def hanging(cls) -> MockReply:
        return cls(hang=True)


Responder = Callable[[GatewayRequest, ParsedPrompt], str]


class MockClient(AsyncGatewayClient):
    """Deterministic, zero-network, zero-cost gateway.

    Scripted replies are consumed per tier in order; when a tier's script is
    empty, the deterministic default responder answers. The default responder
    derives everything from the prompt it receives (no randomness, no clock).
    Every request is recorded in ``calls`` for assertions.
    """

    is_mock: ClassVar[bool] = True

    def __init__(
        self,
        script: Mapping[TierName, Iterable[MockReply]] | None = None,
        *,
        responder: Responder | None = None,
    ) -> None:
        self._script: dict[str, deque[MockReply]] = {
            tier: deque(replies) for tier, replies in (script or {}).items()
        }
        self._responder = responder or default_mock_response
        self.calls: list[GatewayRequest] = []

    def queue(self, tier: TierName, *replies: MockReply) -> None:
        self._script.setdefault(tier, deque()).extend(replies)

    def calls_for(self, tier: TierName) -> list[GatewayRequest]:
        return [c for c in self.calls if c.tier == tier]

    async def complete(self, request: GatewayRequest) -> GatewayResponse:
        self.calls.append(request)
        pending = self._script.get(request.tier)
        reply = pending.popleft() if pending else None
        if reply is not None and reply.hang:
            await asyncio.Event().wait()  # cancelled or timed out by the caller
        if reply is not None and reply.error is not None:
            raise reply.error
        if reply is not None and reply.content is not None:
            content = reply.content
        else:
            content = self._responder(request, parse_prompt(request.messages))
        model = (reply.actual_model if reply else None) or f"mock/{request.alias}"
        prompt_bytes = sum(len(m.content.encode("utf-8")) for m in request.messages)
        return GatewayResponse(
            content=content,
            actual_model=model,
            provider="mock",
            http_status=200,
            input_tokens=-(-prompt_bytes // 3),
            output_tokens=-(-len(content.encode("utf-8")) // 3),
            reported_cost_usd=Decimal("0"),
        )


# ------------------------------------------------------------ default responder
_SHORT_CLARIFY_WORDS: Final = 6


def _ids(index: Any, key: str) -> list[dict[str, str]]:
    if not isinstance(index, Mapping):
        return []
    items = index.get(key, [])
    return [i for i in items if isinstance(i, dict)]


def default_mock_response(request: GatewayRequest, prompt: ParsedPrompt) -> str:
    """Deterministic stand-in for each tier (documented mock behaviour, not AI)."""
    task = prompt.untrusted.get("original_task", "")
    fingerprint = hashlib.sha256(task.encode("utf-8")).hexdigest()[:12]
    index = prompt.trusted.get("ledger_index", {})
    requirements = _ids(index, "requirements")
    risks = _ids(index, "risks")
    tier = request.tier
    if tier == "l1":
        return _mock_l1(task, prompt.mode, fingerprint).model_dump_json()
    if tier == "l2":
        return Layer2Output(
            requirement_updates=[
                RequirementStatusUpdate(
                    requirement_id=r["id"], status="acknowledged", evidence="mock review"
                )
                for r in requirements
            ],
            risk_updates=[],
            new_risks=[],
            contradictions=[],
            key_findings=["Mock review found no additional issues."],
            confidence="high",
            confidence_rationale="Deterministic mock reviewer.",
        ).model_dump_json()
    if tier == "l3":
        return Layer3Output(
            resolved_requirement_updates=[],
            risk_updates=[],
            contradiction_resolutions=[],
            execution_blueprint="Answer each requirement directly, in order.",
            discarded_findings_with_reason=[],
            assumptions_verified=[],
        ).model_dump_json()
    open_risks = [
        k["id"]
        for k in risks
        if k.get("severity") == "load_bearing" and k.get("status") in ("open", "unresolved")
    ]
    return Layer4Output(
        final_output=(
            "Mock final answer (deterministic MockClient, no model was called). "
            f"Task fingerprint {fingerprint}."
        ),
        requirement_ids_addressed=[r["id"] for r in requirements],
        requirement_ids_unresolved=[],
        risk_ids_addressed=open_risks,
        risk_ids_unresolved=[],
        assumptions_introduced=[],
        source_ids_used=[],
        output_format="plain",
    ).model_dump_json()


def _mock_l1(task: str, mode: str, fingerprint: str) -> Layer1Output:
    if mode == "clarify" and len(task.split()) < _SHORT_CLARIFY_WORDS:
        return Layer1Output(
            status="clarify",
            complexity="simple",
            ambiguity_detected=True,
            clarifying_question="Could you describe the expected scope and output format?",
            requirements=[],
            load_bearing_risks=[],
            polish_notes=[],
            contradictions=[],
            runtime_caveats=[],
            assumptions=[],
            initial_draft="",
            suggested_next_hop="stop_for_user",
            confidence="medium",
            confidence_rationale="Deterministic mock: very short task in clarify mode.",
        )
    simple = len(task) <= 300  # noqa: PLR2004 - documented mock heuristic
    return Layer1Output(
        status="ok",
        complexity="simple" if simple else "moderate",
        ambiguity_detected=False,
        clarifying_question="",
        requirements=["Complete the task exactly as the user stated it."],
        load_bearing_risks=[],
        polish_notes=[],
        contradictions=[],
        runtime_caveats=[],
        assumptions=[],
        initial_draft=(
            "Mock draft (deterministic MockClient, no model was called). "
            f"Task fingerprint {fingerprint}."
        ),
        suggested_next_hop="auto_exit" if simple else "review_chain",
        confidence="high",
        confidence_rationale="Deterministic mock analyst.",
    )


def build_gateway_client(settings: Settings) -> AsyncGatewayClient:
    """MockClient in mock mode. The live LiteLLM client is Gate 5 scope."""
    if settings.mock_llm:
        return MockClient()
    raise ConfigurationError(
        "live gateway client (LiteLLM) is not implemented until Gate 5; set MOCK_LLM=true"
    )
