"""Priority context packer with a hard ``context_budget_exceeded`` error (spec 4.3).

Before every model call the runner describes the prompt as sections. Each
section is either *mandatory* (system policy and trust boundary, original task,
requirements, open load-bearing risks, output schema and IDs, prior-layer
outputs the next layer needs, raw sources) or *optional* with a ``drop_rank``
(lower ranks go first: polish notes, then non-critical resolved findings, then
redundant prose).

The packer renders the real chat messages for the current set of sections,
estimates their tokens and, while over budget, drops the lowest-ranked optional
section and tries again. Nothing is ever truncated silently: dropped sections
are returned so the caller can record them in ``discarded_findings``. If the
mandatory sections alone do not fit, it raises ``ContextBudgetExceededError``
before any budget is reserved or any provider is called.

Token estimates use the conservative ``ceil(utf8_bytes / bytes_per_token)``
upper bound from models.yaml (default 3.0) because no tokenizer is bundled [U].
"""

from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Final

from meridian.errors import ContextBudgetExceededError

DEFAULT_BYTES_PER_TOKEN: Final = 3.0
# [D] Fixed per-message overhead for role markers / framing in chat formats.
MESSAGE_OVERHEAD_TOKENS: Final = 8


@dataclass(frozen=True, slots=True)
class ContextSection:
    """One piece of prompt context.

    ``trusted`` sections are produced by MERIDIAN code (IDs, schemas, policy).
    Everything that came from the user or from a model is ``trusted=False`` and
    is framed as ``untrusted_data`` when rendered (anti-laundering rule, D40).
    """

    name: str
    content: object
    trusted: bool
    mandatory: bool = True
    drop_rank: int = 0

    def __post_init__(self) -> None:
        if not self.trusted and not isinstance(self.content, str):
            raise TypeError("untrusted section content must be a string")


@dataclass(frozen=True, slots=True)
class ContextBudget:
    context_window_tokens: int
    max_output_tokens: int
    safety_margin_tokens: int

    @property
    def input_budget_tokens(self) -> int:
        return self.context_window_tokens - self.max_output_tokens - self.safety_margin_tokens


@dataclass(frozen=True, slots=True)
class Projection[M]:
    messages: tuple[M, ...]
    included: tuple[ContextSection, ...]
    dropped: tuple[ContextSection, ...]
    est_input_tokens: int
    budget: ContextBudget


def estimate_tokens(text: str, bytes_per_token: float = DEFAULT_BYTES_PER_TOKEN) -> int:
    if bytes_per_token <= 0:
        raise ValueError("bytes_per_token must be positive")
    return math.ceil(len(text.encode("utf-8")) / bytes_per_token)


def estimate_messages_tokens(
    contents: Sequence[str], bytes_per_token: float = DEFAULT_BYTES_PER_TOKEN
) -> int:
    return sum(estimate_tokens(c, bytes_per_token) + MESSAGE_OVERHEAD_TOKENS for c in contents)


def project[M](
    sections: Sequence[ContextSection],
    budget: ContextBudget,
    *,
    render: Callable[[tuple[ContextSection, ...]], tuple[M, ...]],
    content_of: Callable[[M], str],
    bytes_per_token: float = DEFAULT_BYTES_PER_TOKEN,
) -> Projection[M]:
    """Fit ``sections`` into ``budget`` or raise ``ContextBudgetExceededError``."""
    names = [s.name for s in sections]
    if len(names) != len(set(names)):
        raise ValueError("duplicate context section name")
    limit = budget.input_budget_tokens
    if limit <= 0:
        raise ContextBudgetExceededError(
            "Model output reservation leaves no room for input context."
        )
    # Drop order: lowest rank first; among equal ranks, later sections first.
    drop_queue = sorted(
        (s for s in sections if not s.mandatory),
        key=lambda s: (s.drop_rank, -names.index(s.name)),
    )
    current = list(sections)
    dropped: list[ContextSection] = []
    while True:
        messages = render(tuple(current))
        tokens = estimate_messages_tokens([content_of(m) for m in messages], bytes_per_token)
        if tokens <= limit:
            return Projection(
                messages=messages,
                included=tuple(current),
                dropped=tuple(dropped),
                est_input_tokens=tokens,
                budget=budget,
            )
        if not drop_queue:
            raise ContextBudgetExceededError()
        victim = drop_queue.pop(0)
        current.remove(victim)
        dropped.append(victim)
