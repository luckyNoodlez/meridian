"""The single retry owner: per-tier attempts, same-tier backup switching and
AttemptRecord emission (spec 1.4, 5.1, 5.2, 5.4).

Per tier (values from models.yaml):

* aliases are tried in order (``lN-primary`` then ``lN-backup``); never an
  alias of another tier (``ModelsConfig`` refuses cross-tier aliases);
* at most ``max_attempts_per_alias`` (2) per alias and ``max_total_attempts``
  (3) per tier, e.g. primary#1 -> primary#2 -> backup#1. A repair round is one
  attempt with no retry;
* before every attempt: the deadline must have >= 5 s left, the HTTP timeout
  is ``min(tier_timeout, remaining - 2 s)``, a new ``attempt_id`` is created
  and a reservation is taken BEFORE dispatch;
* retryable failures (timeout, transport, HTTP 429, HTTP 5xx) retry the same
  alias after backoff, then switch to the backup alias. Backoff is
  ``min(max_s, base_s * 2**(n-1))`` with full jitter, i.e. uniform in
  ``[0, delay]`` [A: "full jitter" read as the AWS algorithm, so the sleep
  never exceeds the 4 s cap]. ``Retry-After`` is honoured only when it is
  ``<= min(max_s, remaining - 5 s)``; a longer one skips to the backup alias;
* non-retryable HTTP errors (400/401/403/404...) never retry the same alias.
  They switch to the backup only when the client marks the failure
  alias-specific; otherwise the tier fails closed immediately with
  ``GatewayError.to_meridian_error`` (``tier_exhausted``, or
  ``schema_validation_failed`` for a malformed gateway envelope);
* a response that fails strict schema validation gets ONE schema-correction
  retry per tier (counted toward the tier limit), then fails closed with
  ``schema_validation_failed``;
* an OPEN circuit breaker skips its alias without any HTTP wait.

Reservations (spec 5.4 / 6.2). ``ReservationPort`` is the contract implemented
by ``persistence.postgres_store.PostgresLedger`` (authoritative) and
``budgets.ledger.InMemoryLedger`` (Gate 4); ``ZeroCostReservations`` remains the
runner's mock-mode default, a state tracker that charges $0. Rules enforced here:
reserved -> released_unexecuted if we never dispatched; executing ->
uncertain on timeout, transport error, cancellation or missing cost (never
auto-refunded); executing -> reconciled only with a known cost (MockClient
reports exactly $0).

Live cost (Gate 5, spec 6.2 / 6.3), in order: a gateway contract violation
(hidden retry / fallback reported by the proxy) => uncertain; else
``pricing.yaml`` rates x reported usage => ``pricing_table`` (``is_free``
aliases settle at $0); else the proxy-reported cost => ``provider_reported``;
else uncertain. Missing usage is never $0. Settlement after a cancellation runs under
``asyncio.shield`` with a 3 s timeout.

Every attempt, successful or not, emits exactly one ``AttemptRecord`` keyed by
a fresh ``attempt_id``.
"""

from __future__ import annotations

import asyncio
import json
import random
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Final, Protocol

from pydantic import ValidationError

from meridian.budgets.estimates import cost_from_usage
from meridian.config import ModelsConfig, PricingConfig
from meridian.context.prompts import ChatMessage
from meridian.errors import InternalError, SchemaValidationFailedError, TierExhaustedError
from meridian.execution.circuit_breaker import CircuitBreaker
from meridian.execution.client import (
    AsyncGatewayClient,
    GatewayError,
    GatewayErrorKind,
    GatewayRequest,
    GatewayResponse,
)
from meridian.execution.deadlines import RunDeadline
from meridian.guards.detectors import safe_validation_errors
from meridian.schemas.common import ReconciliationStatus, ReservationStatus, TierName
from meridian.schemas.responses import AttemptRecord, AttemptStatus, CostSource

SETTLE_TIMEOUT_S: Final = 3.0
_ZERO: Final = Decimal("0")

AttemptSink = Callable[[AttemptRecord], None]
_STATUS_BY_ERROR_KIND: Final[dict[GatewayErrorKind, AttemptStatus]] = {
    "timeout": "timeout",
    "transport": "transport_error",
    "http": "http_error",
    "malformed": "schema_invalid",
}


# --------------------------------------------------------------------------- budget port
class ReservationPort(Protocol):
    """Per-attempt budget reservation contract (implemented for real at Gate 4)."""

    async def reserve(
        self,
        *,
        run_id: str,
        attempt_id: str,
        tier: TierName,
        alias: str,
        est_input_tokens: int,
        max_output_tokens: int,
    ) -> str: ...

    async def mark_executing(self, reservation_id: str) -> None: ...

    async def reconcile(self, reservation_id: str, *, actual_usd: Decimal) -> None: ...

    async def mark_uncertain(self, reservation_id: str, *, reason: str) -> None: ...

    async def release_unexecuted(self, reservation_id: str, *, reason: str) -> None: ...


_ALLOWED_TRANSITIONS: Final[dict[ReservationStatus, frozenset[ReservationStatus]]] = {
    "reserved": frozenset({"executing", "released_unexecuted"}),
    "executing": frozenset({"reconciled", "uncertain"}),
    "reconciled": frozenset(),
    "uncertain": frozenset(),
    "released_unexecuted": frozenset(),
}


class ZeroCostReservations:
    """Gate 3 stand-in for the Postgres ledger: enforces the state machine, charges $0.

    It is NOT a budget ledger (no caps, no persistence). Pass a real ledger
    (``PostgresLedger`` / ``InMemoryLedger``) as ``reservations=`` to enforce caps.
    """

    def __init__(self, *, new_id: Callable[[], str] | None = None) -> None:
        self._new_id = new_id or (lambda: uuid.uuid4().hex)
        self.states: dict[str, ReservationStatus] = {}
        self.reasons: dict[str, str] = {}
        self.attempt_of: dict[str, str] = {}

    async def reserve(
        self,
        *,
        run_id: str,
        attempt_id: str,
        tier: TierName,
        alias: str,
        est_input_tokens: int,
        max_output_tokens: int,
    ) -> str:
        if attempt_id in self.attempt_of.values():
            raise InternalError("attempt_id already has a reservation")
        reservation_id = self._new_id()
        self.states[reservation_id] = "reserved"
        self.attempt_of[reservation_id] = attempt_id
        return reservation_id

    def _move(self, reservation_id: str, target: ReservationStatus) -> None:
        current = self.states.get(reservation_id)
        if current is None or target not in _ALLOWED_TRANSITIONS[current]:
            raise InternalError("invalid reservation state transition")
        self.states[reservation_id] = target

    async def mark_executing(self, reservation_id: str) -> None:
        self._move(reservation_id, "executing")

    async def reconcile(self, reservation_id: str, *, actual_usd: Decimal) -> None:
        if not isinstance(actual_usd, Decimal) or actual_usd < 0:
            raise InternalError("actual_usd must be a non-negative Decimal")
        self._move(reservation_id, "reconciled")

    async def mark_uncertain(self, reservation_id: str, *, reason: str) -> None:
        self._move(reservation_id, "uncertain")
        self.reasons[reservation_id] = reason

    async def release_unexecuted(self, reservation_id: str, *, reason: str) -> None:
        self._move(reservation_id, "released_unexecuted")
        self.reasons[reservation_id] = reason


# --------------------------------------------------------------------------- call types
@dataclass(frozen=True, slots=True)
class TierCall[T]:
    tier: TierName
    messages: tuple[ChatMessage, ...]
    est_input_tokens: int
    parse: Callable[[str], T]
    schema_retry: bool = True


@dataclass(frozen=True, slots=True)
class TierResult[T]:
    value: T
    alias: str
    attempt_id: str
    actual_model: str
    attempts: tuple[AttemptRecord, ...]


@dataclass(frozen=True, slots=True)
class _Outcome:
    record: AttemptRecord
    response: GatewayResponse | None
    error: GatewayError | None


@dataclass(frozen=True, slots=True)
class _Settlement:
    status: ReconciliationStatus
    cost_source: CostSource
    cost: Decimal | None


@dataclass(slots=True)
class _TierState:
    """Mutable bookkeeping for one tier call (never shared between calls)."""

    aliases: tuple[str, ...]
    per_alias: dict[str, int]
    messages: tuple[ChatMessage, ...]
    alias_idx: int = 0
    total: int = 0
    schema_retry_used: bool = False
    retry_reason: str | None = None
    switch_reason: str | None = None
    previous_alias: str | None = None
    last_failure: str = "no_attempt"

    def switch(self, reason: str) -> None:
        self.switch_reason = reason
        self.alias_idx += 1

    def next_alias(self, breaker: CircuitBreaker, max_per_alias: int) -> str | None:
        """First alias with attempts left whose breaker allows a request now."""
        while self.alias_idx < len(self.aliases):
            candidate = self.aliases[self.alias_idx]
            if self.per_alias[candidate] >= max_per_alias:
                self.switch_reason = self.switch_reason or f"{candidate}:attempts_exhausted"
                self.alias_idx += 1
            elif not breaker.allow(candidate):
                self.last_failure = "circuit_open"
                self.switch(f"{candidate}:circuit_open")
            else:
                return candidate
        return None


async def _settle(action: Awaitable[None]) -> None:
    """Run a reservation settlement that must survive caller cancellation."""
    task = asyncio.ensure_future(asyncio.wait_for(action, SETTLE_TIMEOUT_S))
    await asyncio.shield(task)


# --------------------------------------------------------------------------- runner
class AttemptRunner:
    """Owns every retry, backoff and same-tier fallback decision."""

    def __init__(
        self,
        *,
        client: AsyncGatewayClient,
        models: ModelsConfig,
        breaker: CircuitBreaker,
        reservations: ReservationPort,
        pricing: PricingConfig | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rng: random.Random | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        new_id: Callable[[], str] = lambda: uuid.uuid4().hex,
    ) -> None:
        self._client = client
        self._models = models
        self._breaker = breaker
        self._reservations = reservations
        self._pricing = pricing
        self._sleep = sleep
        # Jitter only; not security sensitive.
        self._rng = rng or random.Random()  # noqa: S311
        self._monotonic = monotonic
        self._now = now
        self._new_id = new_id

    # ------------------------------------------------------------------ policy
    def backoff_delay(
        self, failed_attempts_on_alias: int, retry_after_s: float | None, remaining_s: float
    ) -> float | None:
        """Seconds to wait before retrying the same alias, or None to switch alias."""
        backoff = self._models.backoff
        if retry_after_s is not None:
            limit = min(backoff.max_s, remaining_s - backoff.retry_after_margin_s)
            return max(0.0, retry_after_s) if retry_after_s <= limit else None
        delay = min(backoff.max_s, backoff.base_s * 2 ** (failed_attempts_on_alias - 1))
        return self._rng.uniform(0.0, delay)

    # --------------------------------------------------------------------- run
    async def run[T](
        self,
        call: TierCall[T],
        *,
        run_id: str,
        deadline: RunDeadline,
        sink: AttemptSink,
    ) -> TierResult[T]:
        tier = call.tier
        cfg = self._models.tiers[tier]
        state = _TierState(
            aliases=tuple(cfg.aliases),
            per_alias=dict.fromkeys(cfg.aliases, 0),
            messages=call.messages,
        )
        records: list[AttemptRecord] = []

        while state.total < cfg.max_total_attempts:
            timeout = deadline.attempt_timeout(cfg.attempt_timeout_s, layer=tier)
            alias = state.next_alias(self._breaker, cfg.max_attempts_per_alias)
            if alias is None:
                break
            state.total += 1
            state.per_alias[alias] += 1
            outcome = await self._attempt(
                call,
                messages=state.messages,
                run_id=run_id,
                alias=alias,
                attempt_number=state.total,
                timeout_s=timeout,
                retry_reason=state.retry_reason,
                fallback_reason=state.switch_reason if alias != state.previous_alias else None,
                max_output_tokens=cfg.max_output_tokens,
                sink=sink,
            )
            records.append(outcome.record)
            state.previous_alias = alias
            state.switch_reason = None

            if outcome.response is not None:
                self._breaker.record_success(alias)
                try:
                    value = call.parse(outcome.response.content)
                except ValidationError as exc:
                    state.last_failure = state.retry_reason = "schema_invalid"
                    if not call.schema_retry or state.schema_retry_used:
                        raise SchemaValidationFailedError(failed_layer=tier) from None
                    state.schema_retry_used = True
                    state.messages = (*call.messages, _schema_correction(exc))
                    continue
                return TierResult(
                    value=value,
                    alias=alias,
                    attempt_id=outcome.record.attempt_id,
                    actual_model=outcome.record.actual_model,
                    attempts=tuple(records),
                )
            if outcome.error is None:  # pragma: no cover - _attempt always sets one
                raise InternalError("attempt finished without response or error")
            await self._after_failure(state, alias, outcome.error, tier=tier, deadline=deadline)

        if state.last_failure == "schema_invalid":
            raise SchemaValidationFailedError(failed_layer=tier)
        raise TierExhaustedError(
            f"All attempts for tier {tier} failed ({state.last_failure}).", failed_layer=tier
        )

    async def _after_failure(
        self,
        state: _TierState,
        alias: str,
        error: GatewayError,
        *,
        tier: TierName,
        deadline: RunDeadline,
    ) -> None:
        """Decide retry-same-alias (after backoff), switch-to-backup, or fail closed."""
        cfg = self._models.tiers[tier]
        state.last_failure = state.retry_reason = error.reason
        if error.counts_for_breaker:
            self._breaker.record_failure(alias)
        else:
            self._breaker.record_success(alias)  # the alias answered; the request was bad
        if not error.retryable:
            if not error.alias_specific:
                raise error.to_meridian_error(tier) from None
            state.switch(f"{alias}:{error.reason}")
            return
        same_alias_left = state.per_alias[alias] < cfg.max_attempts_per_alias
        if same_alias_left and state.total < cfg.max_total_attempts:
            delay = self.backoff_delay(
                state.per_alias[alias], error.retry_after_s, deadline.remaining_s()
            )
            if delay is not None:
                await self._sleep(deadline.clamp_sleep(delay))
                return
            state.switch(f"{alias}:retry_after_too_long")
            return
        state.switch(f"{alias}:{error.reason}")

    # ----------------------------------------------------------------- attempt
    async def _attempt[T](
        self,
        call: TierCall[T],
        *,
        messages: tuple[ChatMessage, ...],
        run_id: str,
        alias: str,
        attempt_number: int,
        timeout_s: float,
        retry_reason: str | None,
        fallback_reason: str | None,
        max_output_tokens: int,
        sink: AttemptSink,
    ) -> _Outcome:
        attempt_id = self._new_id()
        try:
            reservation_id = await self._reservations.reserve(
                run_id=run_id,
                attempt_id=attempt_id,
                tier=call.tier,
                alias=alias,
                est_input_tokens=call.est_input_tokens,
                max_output_tokens=max_output_tokens,
            )
        except BaseException:
            self._breaker.release_probe(alias)
            raise
        request = GatewayRequest(
            attempt_id=attempt_id,
            tier=call.tier,
            alias=alias,
            messages=messages,
            max_output_tokens=max_output_tokens,
            timeout_s=timeout_s,
        )

        def emit(
            *,
            status: AttemptStatus,
            settlement: _Settlement,
            response: GatewayResponse | None = None,
            http_status: int | None = None,
        ) -> AttemptRecord:
            record = AttemptRecord(
                attempt_id=attempt_id,
                run_id=run_id,
                reservation_id=reservation_id,
                tier=call.tier,
                requested_alias=alias,
                actual_model=(response.actual_model if response else None) or "unknown",
                provider=(response.provider if response else None) or "unknown",
                attempt_number=attempt_number,
                retry_reason=retry_reason,
                fallback_reason=fallback_reason,
                est_input_tokens=call.est_input_tokens,
                actual_input_tokens=response.input_tokens if response else None,
                actual_output_tokens=response.output_tokens if response else None,
                computed_cost_usd=settlement.cost,
                cost_source=settlement.cost_source,
                latency_ms=max(0, round((self._monotonic() - started) * 1000)),
                http_status=http_status,
                status=status,
                reconciliation_status=settlement.status,
                ts=self._now(),
            )
            sink(record)
            return record

        started = self._monotonic()
        dispatched = False
        try:
            await self._reservations.mark_executing(reservation_id)
            dispatched = True
            response = await asyncio.wait_for(self._client.complete(request), timeout_s)
        except asyncio.CancelledError:
            self._breaker.release_probe(alias)
            if dispatched:
                emit(status="cancelled", settlement=self._unknown_cost())
                await _settle(self._reservations.mark_uncertain(reservation_id, reason="cancelled"))
            else:
                emit(status="cancelled", settlement=self._no_cost())
                await _settle(
                    self._reservations.release_unexecuted(reservation_id, reason="cancelled")
                )
            raise
        except (TimeoutError, GatewayError) as exc:
            error = exc if isinstance(exc, GatewayError) else GatewayError("timeout")
            status = _STATUS_BY_ERROR_KIND[error.kind]
            if self._client.is_mock:
                settlement = self._mock_zero()
                await _settle(self._reservations.reconcile(reservation_id, actual_usd=_ZERO))
            else:
                settlement = self._unknown_cost()
                await _settle(
                    self._reservations.mark_uncertain(reservation_id, reason=error.reason)
                )
            record = emit(status=status, settlement=settlement, http_status=error.http_status)
            return _Outcome(record=record, response=None, error=error)

        settlement = self._settlement_for(response, alias)
        if settlement.cost is not None:
            await _settle(self._reservations.reconcile(reservation_id, actual_usd=settlement.cost))
        else:
            reason = response.gateway_anomaly or "missing_cost"
            await _settle(self._reservations.mark_uncertain(reservation_id, reason=reason))
        record = emit(
            status="success",
            settlement=settlement,
            response=response,
            http_status=response.http_status,
        )
        return _Outcome(record=record, response=response, error=None)

    # -------------------------------------------------------------- settlement
    def _settlement_for(self, response: GatewayResponse, alias: str) -> _Settlement:
        if self._client.is_mock:
            return self._mock_zero()
        if response.gateway_anomaly is not None:
            # The proxy may have made (and billed) more than one provider call.
            return self._unknown_cost()
        if self._pricing is not None:
            priced = cost_from_usage(
                self._pricing.aliases.get(alias),
                input_tokens=response.input_tokens,
                output_tokens=response.output_tokens,
            )
            if priced is not None:
                return _Settlement(status="reconciled", cost_source="pricing_table", cost=priced)
        cost = response.reported_cost_usd
        if cost is None or cost < 0:
            # Missing cost is never $0 (spec 6.3).
            return self._unknown_cost()
        return _Settlement(status="reconciled", cost_source="provider_reported", cost=cost)

    @staticmethod
    def _mock_zero() -> _Settlement:
        return _Settlement(status="mock_zero", cost_source="mock", cost=_ZERO)

    @staticmethod
    def _unknown_cost() -> _Settlement:
        return _Settlement(status="uncertain", cost_source="uncertain", cost=None)

    def _no_cost(self) -> _Settlement:
        if self._client.is_mock:
            return self._mock_zero()
        return _Settlement(status="none", cost_source="estimated", cost=_ZERO)


def _schema_correction(exc: ValidationError) -> ChatMessage:
    """Trusted, code-generated correction note: locations and error types only."""
    errors = [{"loc": e.loc, "type": e.type} for e in safe_validation_errors(exc)[:20]]
    note = {
        "trusted": {
            "schema_correction": {
                "instruction": (
                    "Your previous reply failed strict schema validation. Reply with only "
                    "one corrected JSON object that matches trusted.output_schema."
                ),
                "errors": errors,
            }
        }
    }
    return ChatMessage("user", json.dumps(note, sort_keys=True, separators=(",", ":")))
