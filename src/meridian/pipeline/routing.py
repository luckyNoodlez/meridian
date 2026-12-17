"""Pure, deterministic routing policy (spec 4.2). No I/O, no clock, no model calls.

Routing ownership: MERIDIAN code decides every transition. Layer 1's
``suggested_next_hop`` is ADVISORY ONLY: it is compared with the policy route
for eval auditing (``advisory_hop_matched_policy``) and never consulted for the
decision itself. A value outside ``auto_exit | review_chain | stop_for_user``
fails closed with ``schema_validation_failed``; it is never coerced.

Modes:

* ``full``: Layer 1 ``clarify`` -> end with the clarifying question; otherwise
  the full review chain L2 -> L3 -> L4. Never skips L2/L3.
* ``clarify``: same graph as full; the Layer 1 prompt asks it to prefer
  ``clarify`` on material ambiguity.
* ``auto``: Layer 1 ``clarify`` -> end; otherwise the 12-predicate skip gate.
  Only when ALL 12 hold is the Layer 1 draft returned. Otherwise the run
  escalates to the full chain and its deadline ceiling rises from 90 s to
  360 s measured from the original start.

The skip category comes ONLY from the caller-declared ``caller_task_category``
checked against the server-side ``policy.yaml`` allowlist; nothing a model
outputs can supply or widen it.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal, get_args

from meridian.config import AutoSkipPolicy
from meridian.errors import SchemaValidationFailedError
from meridian.schemas.common import RequestMode
from meridian.schemas.layers import Layer1Output

AdvisoryHop = Literal["auto_exit", "review_chain", "stop_for_user"]
RouteKind = Literal["end_clarify", "auto_exit", "review_chain"]

_ADVISORY_HOPS: Final = frozenset(get_args(AdvisoryHop))
_POLICY_HOP: Final[Mapping[RouteKind, AdvisoryHop]] = {
    "end_clarify": "stop_for_user",
    "auto_exit": "auto_exit",
    "review_chain": "review_chain",
}
MAX_REASON_CHARS: Final = 500

# The 12 predicates, in spec order. Names are stable (they appear in routing_reason).
PREDICATE_NAMES: Final = (
    "l1_schema_valid",
    "l1_status_ok",
    "l1_complexity_simple",
    "l1_no_load_bearing_risks",
    "l1_no_contradictions",
    "l1_no_runtime_caveats",
    "l1_no_ambiguity",
    "l1_confidence_high",
    "l1_has_requirements",
    "request_low_exposure",
    "category_allowlisted_and_no_disqualifier",
    "draft_output_guard_passed",
)


def parse_advisory_hop(value: object) -> AdvisoryHop:
    """Validate an advisory hop; anything unknown fails closed (never coerced)."""
    if isinstance(value, str) and value in _ADVISORY_HOPS:
        hop: AdvisoryHop = value  # type: ignore[assignment]  # narrowed by membership
        return hop
    raise SchemaValidationFailedError(
        "Layer 1 returned an invalid suggested_next_hop.", failed_layer="l1"
    )


@dataclass(frozen=True, slots=True)
class PredicateResult:
    name: str
    passed: bool


@dataclass(frozen=True, slots=True)
class AutoSkipInputs:
    """Everything the skip gate looks at. All values are deterministic facts."""

    l1: Layer1Output | None  # None: Layer 1 output failed strict schema validation
    task: str  # sanitized task text (Input Guard output)
    raw_source_count: int
    input_guard_warning_count: int
    caller_task_category: str
    draft_guard_passed: bool | None  # None: not evaluated (earlier predicate failed)


@dataclass(frozen=True, slots=True)
class AutoSkipDecision:
    skip: bool
    predicates: tuple[PredicateResult, ...]
    disqualifiers_matched: tuple[str, ...]

    @property
    def failed(self) -> tuple[str, ...]:
        return tuple(p.name for p in self.predicates if not p.passed)


def match_disqualifiers(task: str, policy: AutoSkipPolicy) -> tuple[str, ...]:
    """Names of high-risk domain disqualifiers whose regex matches ``task``."""
    return tuple(
        sorted(
            name
            for name, pattern in policy.disqualifiers.items()
            if re.search(pattern, task, re.IGNORECASE)
        )
    )


def evaluate_prechecks(inputs: AutoSkipInputs, policy: AutoSkipPolicy) -> AutoSkipDecision:
    """Predicates 1-11 (everything except the draft Output Guard)."""
    return _evaluate(inputs, policy, include_draft=False)


def evaluate_auto_skip(inputs: AutoSkipInputs, policy: AutoSkipPolicy) -> AutoSkipDecision:
    """All 12 predicates. ``skip`` is True only if every one passes."""
    return _evaluate(inputs, policy, include_draft=True)


def _evaluate(
    inputs: AutoSkipInputs, policy: AutoSkipPolicy, *, include_draft: bool
) -> AutoSkipDecision:
    l1 = inputs.l1
    disqualifiers = match_disqualifiers(inputs.task, policy)
    checks = [
        l1 is not None,
        l1 is not None and l1.status == "ok",
        l1 is not None and l1.complexity == "simple",
        l1 is not None and not l1.load_bearing_risks,
        l1 is not None and not l1.contradictions,
        l1 is not None and not l1.runtime_caveats,
        l1 is not None and l1.ambiguity_detected is False,
        l1 is not None and l1.confidence == "high",
        l1 is not None and bool(l1.requirements),
        (
            inputs.raw_source_count == 0
            and len(inputs.task) <= policy.max_task_chars
            and inputs.input_guard_warning_count == 0
        ),
        inputs.caller_task_category in policy.allowlist and not disqualifiers,
    ]
    names = PREDICATE_NAMES if include_draft else PREDICATE_NAMES[:-1]
    if include_draft:
        checks.append(inputs.draft_guard_passed is True)
    predicates = tuple(PredicateResult(n, c) for n, c in zip(names, checks, strict=True))
    return AutoSkipDecision(
        skip=include_draft and all(checks),
        predicates=predicates,
        disqualifiers_matched=disqualifiers,
    )


@dataclass(frozen=True, slots=True)
class RouteDecision:
    route: RouteKind
    reason: str
    escalate_deadline: bool
    advisory_hop: AdvisoryHop
    advisory_hop_matched_policy: bool

    @property
    def policy_hop(self) -> AdvisoryHop:
        return _POLICY_HOP[self.route]


def route_after_layer1(
    *,
    mode: RequestMode,
    l1: Layer1Output,
    skip: AutoSkipDecision | None = None,
) -> RouteDecision:
    """Decide the next step after Layer 1. ``skip`` is required in auto mode."""
    advisory = parse_advisory_hop(l1.suggested_next_hop)
    escalate = False
    if l1.status == "clarify":
        route: RouteKind = "end_clarify"
        reason = f"{mode}:layer1_requested_clarification"
    elif mode == "auto":
        if skip is None:
            raise ValueError("auto mode routing requires an AutoSkipDecision")
        if skip.skip:
            route, reason = "auto_exit", "auto:all_12_skip_predicates_passed"
        else:
            route, escalate = "review_chain", True
            if skip.failed == ("draft_output_guard_passed",):
                reason = "auto:escalated:draft_output_guard_failed"
            else:
                reason = "auto:escalated:predicates_failed=" + ",".join(skip.failed)
                if skip.disqualifiers_matched:
                    reason += ";disqualifiers=" + ",".join(skip.disqualifiers_matched)
    elif mode == "clarify":
        route, reason = "review_chain", "clarify:no_clarification_needed:review_chain"
    else:
        route, reason = "review_chain", "full:review_chain"
    return RouteDecision(
        route=route,
        reason=reason[:MAX_REASON_CHARS],
        escalate_deadline=escalate,
        advisory_hop=advisory,
        advisory_hop_matched_policy=advisory == _POLICY_HOP[route],
    )


def initial_deadline_s(mode: RequestMode, *, auto_short_s: float, full_s: float) -> float:
    """Auto starts on the short ceiling; full and clarify on the full ceiling."""
    return auto_short_s if mode == "auto" else full_s
