"""Process-local circuit breaker, one state machine per gateway alias (spec 5.3).

* CLOSED -> OPEN after ``failure_threshold`` (5) consecutive breaker failures
  (transport errors, timeouts, HTTP 5xx, HTTP 429) that all fall inside
  ``window_s`` (60 s). Any success resets the streak.
* OPEN: the alias is skipped immediately (no HTTP wait) for ``open_cooldown_s``
  (30 s); then the next ``allow`` call moves it to HALF_OPEN.
* HALF_OPEN: at most ``half_open_probes`` (1) request in flight. Probe success
  -> CLOSED; probe failure -> OPEN (cooldown restarts).

Process-local by design (v1.0 has no Redis): every worker process has its own
breakers. A breaker only ever says "skip this alias"; the attempt layer may
then switch to the same tier's backup alias, never to another tier.

Not thread-safe: use it from one asyncio event loop (methods never await).
"""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum

from meridian.config import CircuitBreakerConfig

MonotonicClock = Callable[[], float]


class BreakerState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass(slots=True)
class _AliasBreaker:
    state: BreakerState = BreakerState.CLOSED
    failures: deque[float] = field(default_factory=deque)
    opened_at: float = 0.0
    probes_in_flight: int = 0


class CircuitBreaker:
    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        window_s: float = 60.0,
        open_cooldown_s: float = 30.0,
        half_open_probes: int = 1,
        clock: MonotonicClock = time.monotonic,
    ) -> None:
        if failure_threshold < 1 or half_open_probes < 1:
            raise ValueError("failure_threshold and half_open_probes must be >= 1")
        if window_s <= 0 or open_cooldown_s <= 0:
            raise ValueError("window_s and open_cooldown_s must be positive")
        self._threshold = failure_threshold
        self._window_s = window_s
        self._cooldown_s = open_cooldown_s
        self._max_probes = half_open_probes
        self._clock = clock
        self._aliases: dict[str, _AliasBreaker] = {}

    @classmethod
    def from_config(
        cls, config: CircuitBreakerConfig, *, clock: MonotonicClock = time.monotonic
    ) -> CircuitBreaker:
        return cls(
            failure_threshold=config.failure_threshold,
            window_s=config.window_s,
            open_cooldown_s=config.open_cooldown_s,
            half_open_probes=config.half_open_probes,
            clock=clock,
        )

    def _get(self, alias: str) -> _AliasBreaker:
        return self._aliases.setdefault(alias, _AliasBreaker())

    def state(self, alias: str) -> BreakerState:
        breaker = self._get(alias)
        self._maybe_half_open(breaker)
        return breaker.state

    def _maybe_half_open(self, breaker: _AliasBreaker) -> None:
        if (
            breaker.state is BreakerState.OPEN
            and self._clock() - breaker.opened_at >= self._cooldown_s
        ):
            breaker.state = BreakerState.HALF_OPEN
            breaker.probes_in_flight = 0

    def allow(self, alias: str) -> bool:
        """True if a request may be sent now. In HALF_OPEN this claims a probe slot."""
        breaker = self._get(alias)
        self._maybe_half_open(breaker)
        if breaker.state is BreakerState.CLOSED:
            return True
        if breaker.state is BreakerState.OPEN:
            return False
        if breaker.probes_in_flight >= self._max_probes:
            return False
        breaker.probes_in_flight += 1
        return True

    def record_success(self, alias: str) -> None:
        breaker = self._get(alias)
        breaker.failures.clear()
        breaker.probes_in_flight = 0
        breaker.state = BreakerState.CLOSED

    def record_failure(self, alias: str) -> None:
        breaker = self._get(alias)
        now = self._clock()
        if breaker.state is BreakerState.HALF_OPEN:
            self._open(breaker, now)
            return
        if breaker.state is BreakerState.OPEN:  # late result from before opening
            return
        breaker.failures.append(now)
        while breaker.failures and now - breaker.failures[0] > self._window_s:
            breaker.failures.popleft()
        if len(breaker.failures) >= self._threshold:
            self._open(breaker, now)

    def release_probe(self, alias: str) -> None:
        """A HALF_OPEN probe ended without a verdict (e.g. cancelled)."""
        breaker = self._get(alias)
        if breaker.state is BreakerState.HALF_OPEN and breaker.probes_in_flight > 0:
            breaker.probes_in_flight -= 1

    @staticmethod
    def _open(breaker: _AliasBreaker, now: float) -> None:
        breaker.state = BreakerState.OPEN
        breaker.opened_at = now
        breaker.failures.clear()
        breaker.probes_in_flight = 0
