"""Monotonic run deadline with per-attempt timeout clamping (spec 5.2).

A run gets ONE wall-clock ceiling measured from its original start on a
monotonic clock (never the system clock, which can jump):

* auto mode (no escalation): ``auto_short_s`` (90 s);
* full / clarify / escalated auto: ``full_s`` (360 s) from the ORIGINAL start.

Escalation only ever raises the ceiling up to ``full_s``; it never restarts
the clock. Every attempt asks ``attempt_timeout(tier_timeout_s)``, which
refuses to start below ``min_remaining_for_attempt_s`` (5 s) and otherwise
returns ``min(tier_timeout_s, remaining_s - http_timeout_margin_s)``.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Final

from meridian.errors import DeadlineExceededError

MonotonicClock = Callable[[], float]

DEFAULT_MIN_REMAINING_S: Final = 5.0
DEFAULT_MARGIN_S: Final = 2.0


class RunDeadline:
    __slots__ = ("_budget_s", "_ceiling_s", "_clock", "_margin_s", "_min_remaining_s", "_start")

    def __init__(
        self,
        budget_s: float,
        *,
        ceiling_s: float | None = None,
        min_remaining_s: float = DEFAULT_MIN_REMAINING_S,
        margin_s: float = DEFAULT_MARGIN_S,
        clock: MonotonicClock = time.monotonic,
    ) -> None:
        if budget_s <= 0:
            raise ValueError("budget_s must be positive")
        if margin_s >= min_remaining_s:
            raise ValueError("margin_s must be smaller than min_remaining_s")
        self._ceiling_s = budget_s if ceiling_s is None else ceiling_s
        if self._ceiling_s < budget_s:
            raise ValueError("ceiling_s must be >= budget_s")
        self._clock = clock
        self._start = clock()
        self._budget_s = budget_s
        self._min_remaining_s = min_remaining_s
        self._margin_s = margin_s

    @property
    def budget_s(self) -> float:
        return self._budget_s

    def elapsed_s(self) -> float:
        return max(0.0, self._clock() - self._start)

    def remaining_s(self) -> float:
        return max(0.0, self._budget_s - self.elapsed_s())

    @property
    def expired(self) -> bool:
        return self.remaining_s() <= 0.0

    def extend_to(self, total_s: float) -> None:
        """Raise the ceiling to ``total_s`` from the ORIGINAL start (escalation)."""
        if total_s > self._ceiling_s:
            raise ValueError("cannot extend beyond the configured ceiling")
        self._budget_s = max(self._budget_s, total_s)

    def ensure_time_left(self, layer: str | None = None) -> None:
        if self.expired:
            raise DeadlineExceededError(failed_layer=layer)

    def can_start_attempt(self) -> bool:
        return self.remaining_s() >= self._min_remaining_s

    def attempt_timeout(self, tier_timeout_s: float, *, layer: str | None = None) -> float:
        """Clamped HTTP timeout for the next attempt, or ``DeadlineExceededError``."""
        if tier_timeout_s <= 0:
            raise ValueError("tier_timeout_s must be positive")
        remaining = self.remaining_s()
        if remaining < self._min_remaining_s:
            raise DeadlineExceededError(failed_layer=layer)
        return min(tier_timeout_s, remaining - self._margin_s)

    def clamp_sleep(self, delay_s: float) -> float:
        """Longest part of ``delay_s`` that still leaves room for one more attempt."""
        room = self.remaining_s() - self._min_remaining_s
        return max(0.0, min(delay_s, room))
