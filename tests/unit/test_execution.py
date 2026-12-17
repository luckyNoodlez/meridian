"""Gate 3 unit tests: deadlines, circuit breaker, gateway client, attempt runner."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from decimal import Decimal
from typing import Any

import pytest

from meridian.config import ModelsConfig, Settings
from meridian.context.projection import ContextSection
from meridian.context.prompts import ChatMessage, new_nonce, parse_prompt, render_messages
from meridian.errors import (
    ConfigurationError,
    DeadlineExceededError,
    InternalError,
    SchemaValidationFailedError,
    TierExhaustedError,
)
from meridian.execution.attempts import (
    AttemptRunner,
    TierCall,
    ZeroCostReservations,
)
from meridian.execution.circuit_breaker import BreakerState, CircuitBreaker
from meridian.execution.client import (
    AsyncGatewayClient,
    GatewayError,
    GatewayErrorKind,
    GatewayRequest,
    GatewayResponse,
    MockClient,
    MockReply,
    build_gateway_client,
    default_mock_response,
)
from meridian.execution.deadlines import RunDeadline
from meridian.pipeline.runner import PipelineRunner, RunContext
from meridian.schemas import AttemptRecord, Layer1Output, StrictBaseModel
from meridian.schemas.common import TierName
from tests.pipeline_helpers import (
    FakeClock,
    SleepRecorder,
    l1_ok,
    mock_config,
    request,
    tiers_called,
    with_models,
)


# --------------------------------------------------------------------------- deadlines
class TestRunDeadline:
    def test_attempt_timeout_clamps_to_remaining(self) -> None:
        clock = FakeClock()
        deadline = RunDeadline(90, ceiling_s=360, clock=clock)
        assert deadline.attempt_timeout(20) == 20
        clock.advance(80)  # 10 s left -> min(20, 10 - 2)
        assert deadline.attempt_timeout(20) == pytest.approx(8.0)
        assert deadline.attempt_timeout(60) == pytest.approx(8.0)

    def test_refuses_attempt_below_five_seconds(self) -> None:
        clock = FakeClock()
        deadline = RunDeadline(90, clock=clock)
        clock.advance(85)  # exactly 5 s left is allowed
        assert deadline.can_start_attempt()
        assert deadline.attempt_timeout(60) == pytest.approx(3.0)
        clock.advance(0.01)
        assert not deadline.can_start_attempt()
        with pytest.raises(DeadlineExceededError) as exc_info:
            deadline.attempt_timeout(60, layer="l2")
        assert exc_info.value.failed_layer == "l2"

    def test_escalation_keeps_original_start(self) -> None:
        clock = FakeClock()
        deadline = RunDeadline(90, ceiling_s=360, clock=clock)
        clock.advance(100)
        assert deadline.expired
        deadline.extend_to(360)
        assert deadline.remaining_s() == pytest.approx(260.0)  # 360 from the ORIGINAL start
        assert deadline.budget_s == 360
        deadline.extend_to(200)  # never shrinks
        assert deadline.budget_s == 360

    def test_cannot_extend_beyond_ceiling(self) -> None:
        deadline = RunDeadline(90, ceiling_s=360, clock=FakeClock())
        with pytest.raises(ValueError, match="ceiling"):
            deadline.extend_to(361)

    def test_ensure_time_left(self) -> None:
        clock = FakeClock()
        deadline = RunDeadline(10, clock=clock)
        deadline.ensure_time_left("l1")
        clock.advance(10)
        assert deadline.remaining_s() == 0.0
        with pytest.raises(DeadlineExceededError):
            deadline.ensure_time_left("l1")

    def test_clamp_sleep(self) -> None:
        clock = FakeClock()
        deadline = RunDeadline(20, clock=clock)
        assert deadline.clamp_sleep(4.0) == 4.0
        clock.advance(14)  # 6 s left, keep 5 for the next attempt
        assert deadline.clamp_sleep(4.0) == pytest.approx(1.0)
        clock.advance(2)
        assert deadline.clamp_sleep(4.0) == 0.0

    def test_elapsed_never_negative(self) -> None:
        clock = FakeClock()
        deadline = RunDeadline(10, clock=clock)
        clock.advance(-5)  # a misbehaving clock cannot add time
        assert deadline.elapsed_s() == 0.0

    @pytest.mark.parametrize(
        ("args", "match"),
        [
            ({"budget_s": 0}, "positive"),
            ({"budget_s": 10, "margin_s": 5.0}, "margin"),
            ({"budget_s": 10, "ceiling_s": 5}, "ceiling"),
        ],
    )
    def test_invalid_construction(self, args: dict[str, Any], match: str) -> None:
        with pytest.raises(ValueError, match=match):
            RunDeadline(**args)

    def test_invalid_tier_timeout(self) -> None:
        with pytest.raises(ValueError, match="positive"):
            RunDeadline(10).attempt_timeout(0)


# --------------------------------------------------------------------------- breaker
class TestCircuitBreaker:
    def make(self, clock: FakeClock) -> CircuitBreaker:
        return CircuitBreaker(
            failure_threshold=5, window_s=60, open_cooldown_s=30, half_open_probes=1, clock=clock
        )

    def test_opens_after_five_consecutive_failures(self) -> None:
        clock = FakeClock()
        breaker = self.make(clock)
        for _ in range(4):
            breaker.record_failure("l1-primary")
            assert breaker.state("l1-primary") is BreakerState.CLOSED
        breaker.record_failure("l1-primary")
        assert breaker.state("l1-primary") is BreakerState.OPEN
        assert breaker.allow("l1-primary") is False
        assert breaker.allow("l1-backup") is True  # per-alias isolation

    def test_success_resets_streak(self) -> None:
        breaker = self.make(FakeClock())
        for _ in range(4):
            breaker.record_failure("a")
        breaker.record_success("a")
        for _ in range(4):
            breaker.record_failure("a")
        assert breaker.state("a") is BreakerState.CLOSED

    def test_failures_outside_window_do_not_count(self) -> None:
        clock = FakeClock()
        breaker = self.make(clock)
        for _ in range(4):
            breaker.record_failure("a")
        clock.advance(61)
        breaker.record_failure("a")
        assert breaker.state("a") is BreakerState.CLOSED

    def test_half_open_single_probe_then_close(self) -> None:
        clock = FakeClock()
        breaker = self.make(clock)
        for _ in range(5):
            breaker.record_failure("a")
        clock.advance(29.9)
        assert breaker.allow("a") is False
        clock.advance(0.1)
        assert breaker.state("a") is BreakerState.HALF_OPEN
        assert breaker.allow("a") is True  # the one probe
        assert breaker.allow("a") is False  # no second concurrent probe
        breaker.record_success("a")
        assert breaker.state("a") is BreakerState.CLOSED
        assert breaker.allow("a") is True

    def test_half_open_probe_failure_reopens(self) -> None:
        clock = FakeClock()
        breaker = self.make(clock)
        for _ in range(5):
            breaker.record_failure("a")
        clock.advance(30)
        assert breaker.allow("a") is True
        breaker.record_failure("a")
        assert breaker.state("a") is BreakerState.OPEN
        clock.advance(29)
        assert breaker.allow("a") is False  # cooldown restarted

    def test_release_probe_frees_slot(self) -> None:
        clock = FakeClock()
        breaker = self.make(clock)
        for _ in range(5):
            breaker.record_failure("a")
        clock.advance(30)
        assert breaker.allow("a") is True
        breaker.release_probe("a")
        assert breaker.allow("a") is True
        breaker.release_probe("b")  # unknown / closed alias: no-op
        assert breaker.state("b") is BreakerState.CLOSED

    def test_late_failure_while_open_is_ignored(self) -> None:
        clock = FakeClock()
        breaker = self.make(clock)
        for _ in range(5):
            breaker.record_failure("a")
        clock.advance(10)
        breaker.record_failure("a")
        clock.advance(20)
        assert breaker.state("a") is BreakerState.HALF_OPEN  # cooldown not restarted

    def test_from_config(self, clean_env: pytest.MonkeyPatch) -> None:
        cfg = mock_config().models.circuit_breaker
        breaker = CircuitBreaker.from_config(cfg, clock=FakeClock())
        for _ in range(cfg.failure_threshold):
            breaker.record_failure("x")
        assert breaker.state("x") is BreakerState.OPEN

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"failure_threshold": 0},
            {"half_open_probes": 0},
            {"window_s": 0},
            {"open_cooldown_s": 0},
        ],
    )
    def test_invalid(self, kwargs: dict[str, Any]) -> None:
        with pytest.raises(ValueError, match="must be"):
            CircuitBreaker(**kwargs)


# --------------------------------------------------------------------------- client
def messages(tier: TierName = "l1", task: str = "Rewrite formally: hi") -> tuple[ChatMessage, ...]:
    return render_messages(
        tier,
        [ContextSection("original_task", task, trusted=False)],
        mode="full",
        nonce=new_nonce(),
    )


def gw_request(tier: TierName = "l1", task: str = "Rewrite formally: hi") -> GatewayRequest:
    return GatewayRequest(
        attempt_id="a1",
        tier=tier,
        alias=f"{'l4' if tier == 'repair' else tier}-primary",
        messages=messages(tier, task),
        max_output_tokens=100,
        timeout_s=5,
    )


class TestGatewayClient:
    @pytest.mark.parametrize(
        ("error", "retryable"),
        [
            (GatewayError("timeout"), True),
            (GatewayError("transport"), True),
            (GatewayError("http", http_status=429), True),
            (GatewayError("http", http_status=500), True),
            (GatewayError("http", http_status=503), True),
            (GatewayError("http", http_status=400), False),
            (GatewayError("http", http_status=401), False),
            (GatewayError("http", http_status=404), False),
        ],
    )
    def test_retry_classification(self, error: GatewayError, retryable: bool) -> None:
        assert error.retryable is retryable
        assert error.counts_for_breaker is retryable

    def test_error_message_is_safe(self) -> None:
        assert str(GatewayError("http", http_status=503)) == "gateway http error (HTTP 503)"
        assert GatewayError("http", http_status=503).reason == "http_503"
        assert GatewayError("timeout").reason == "timeout"

    def test_mock_is_deterministic(self) -> None:
        first = asyncio.run(MockClient().complete(gw_request()))
        second = asyncio.run(MockClient().complete(gw_request()))
        assert first.content == second.content
        assert first.reported_cost_usd == Decimal("0")
        assert first.provider == "mock"
        assert first.actual_model == "mock/l1-primary"
        Layer1Output.model_validate_json(first.content)

    @pytest.mark.parametrize("tier", ["l1", "l2", "l3", "l4", "repair"])
    def test_default_responder_validates_for_every_tier(self, tier: TierName) -> None:
        from meridian.pipeline.runner import _OUTPUT_SCHEMAS  # noqa: PLC0415
        from meridian.schemas import (  # noqa: PLC0415
            Layer2Output,
            Layer3Output,
            Layer4Output,
        )

        assert tier in _OUTPUT_SCHEMAS
        req = gw_request(tier)
        content = default_mock_response(req, parse_prompt(req.messages))
        models: dict[str, type[StrictBaseModel]] = {
            "l1": Layer1Output,
            "l2": Layer2Output,
            "l3": Layer3Output,
            "l4": Layer4Output,
            "repair": Layer4Output,
        }
        models[tier].model_validate_json(content)

    def test_clarify_mode_short_task(self) -> None:
        req = GatewayRequest(
            attempt_id="a",
            tier="l1",
            alias="l1-primary",
            messages=render_messages(
                "l1",
                [ContextSection("original_task", "Fix it", trusted=False)],
                mode="clarify",
                nonce=new_nonce(),
            ),
            max_output_tokens=10,
            timeout_s=5,
        )
        out = Layer1Output.model_validate_json(asyncio.run(MockClient().complete(req)).content)
        assert out.status == "clarify"

    def test_script_then_default_and_calls_recorded(self) -> None:
        client = MockClient({"l1": [MockReply.fail(GatewayError("transport"))]})
        with pytest.raises(GatewayError):
            asyncio.run(client.complete(gw_request()))
        client.queue("l1", MockReply.ok(l1_ok(), actual_model="mock/custom"))
        assert asyncio.run(client.complete(gw_request())).actual_model == "mock/custom"
        assert asyncio.run(client.complete(gw_request())).actual_model == "mock/l1-primary"
        assert len(client.calls_for("l1")) == 3
        assert tiers_called(client.calls) == ["l1"]

    def test_repr_never_prints_prompt(self) -> None:
        req = gw_request(task="TOP SECRET TASK")
        assert "TOP SECRET" not in repr(req)
        assert "TOP SECRET" not in repr(req.messages[1])
        assert "content" not in repr(GatewayResponse(content="TOP SECRET"))

    def test_build_client(self, clean_env: pytest.MonkeyPatch) -> None:
        assert isinstance(build_gateway_client(Settings()), MockClient)
        clean_env.setenv("MOCK_LLM", "false")
        with pytest.raises(ConfigurationError, match="LITELLM_BASE_URL"):
            build_gateway_client(Settings())

    def test_runner_refuses_non_mock_client_in_mock_mode(
        self, clean_env: pytest.MonkeyPatch
    ) -> None:
        with pytest.raises(ConfigurationError, match="MockClient"):
            PipelineRunner(mock_config(), client=FakeLiveClient([]))


# --------------------------------------------------------------------------- attempts
class FakeLiveClient(AsyncGatewayClient):
    """A non-mock client double: exercises the real (uncertain-cost) settlement paths."""

    def __init__(self, outcomes: list[GatewayResponse | GatewayError]) -> None:
        self.outcomes = outcomes
        self.calls: list[GatewayRequest] = []

    async def complete(self, request: GatewayRequest) -> GatewayResponse:
        self.calls.append(request)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, GatewayError):
            raise outcome
        return outcome


class Harness:
    def __init__(
        self,
        models: ModelsConfig,
        client: AsyncGatewayClient,
        *,
        clock: FakeClock | None = None,
        breaker: CircuitBreaker | None = None,
        reservations: Any = None,
    ) -> None:
        self.clock = clock or FakeClock()
        self.sleep = SleepRecorder(self.clock)
        self.records: list[AttemptRecord] = []
        self.reservations = reservations or ZeroCostReservations()
        self.breaker = breaker or CircuitBreaker(clock=self.clock)
        self.runner = AttemptRunner(
            client=client,
            models=models,
            breaker=self.breaker,
            reservations=self.reservations,
            sleep=self.sleep,
            rng=random.Random(7),  # noqa: S311 - deterministic jitter in tests
            monotonic=self.clock,
        )

    def call(
        self,
        tier: TierName = "l1",
        *,
        parse: Callable[[str], Any] = Layer1Output.model_validate_json,
        schema_retry: bool = True,
        deadline: RunDeadline | None = None,
    ) -> Any:
        return asyncio.run(
            self.runner.run(
                TierCall(
                    tier=tier,
                    messages=messages(tier),
                    est_input_tokens=42,
                    parse=parse,
                    schema_retry=schema_retry,
                ),
                run_id="run-1",
                deadline=deadline or RunDeadline(360, clock=self.clock),
                sink=self.records.append,
            )
        )


@pytest.fixture
def models(clean_env: pytest.MonkeyPatch) -> ModelsConfig:
    return mock_config().models


def ok_reply() -> MockReply:
    return MockReply.ok(l1_ok())


def err(status: int | None = None, *, kind: GatewayErrorKind = "transport", **kw: Any) -> MockReply:
    return MockReply.fail(GatewayError("http" if status else kind, http_status=status, **kw))


class TestAttemptRunner:
    def test_first_attempt_success(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [ok_reply()]}))
        result = h.call()
        assert result.alias == "l1-primary"
        assert len(h.records) == 1
        record = h.records[0]
        assert record.attempt_number == 1
        assert record.status == "success"
        assert record.cost_source == "mock"
        assert record.reconciliation_status == "mock_zero"
        assert record.retry_reason is None
        assert record.fallback_reason is None
        assert record.est_input_tokens == 42
        assert result.attempts == (record,)
        assert h.reservations.states[record.reservation_id] == "reconciled"

    def test_retry_same_alias_with_capped_backoff(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [err(503), ok_reply()]}))
        result = h.call()
        assert result.alias == "l1-primary"
        assert [r.requested_alias for r in h.records] == ["l1-primary", "l1-primary"]
        assert [r.status for r in h.records] == ["http_error", "success"]
        assert h.records[1].retry_reason == "http_503"
        assert h.records[1].fallback_reason is None
        assert len(h.sleep.calls) == 1
        assert 0.0 <= h.sleep.calls[0] <= 1.0  # min(4, 1 * 2**0) with full jitter

    def test_retry_after_honoured_when_small(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [err(429, retry_after_s=2.0), ok_reply()]}))
        h.call()
        assert h.sleep.calls == [2.0]

    def test_retry_after_too_long_switches_to_backup(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [err(429, retry_after_s=30.0), ok_reply()]}))
        result = h.call()
        assert result.alias == "l1-backup"
        assert h.sleep.calls == []
        assert h.records[1].fallback_reason == "l1-primary:retry_after_too_long"
        assert h.records[1].retry_reason == "http_429"

    def test_primary_twice_then_backup(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [err(kind="timeout"), err(500), ok_reply()]}))
        result = h.call()
        assert result.alias == "l1-backup"
        assert [r.requested_alias for r in h.records] == ["l1-primary", "l1-primary", "l1-backup"]
        assert [r.attempt_number for r in h.records] == [1, 2, 3]
        assert [r.status for r in h.records] == ["timeout", "http_error", "success"]
        assert h.records[2].fallback_reason == "l1-primary:http_500"

    def test_tier_exhausted_after_three(self, models: ModelsConfig) -> None:
        client = MockClient({"l1": [err(502), err(502), err(502), ok_reply()]})
        h = Harness(models, client)
        with pytest.raises(TierExhaustedError) as exc_info:
            h.call()
        assert exc_info.value.failed_layer == "l1"
        assert len(client.calls) == 3  # never a 4th attempt
        assert len({r.attempt_id for r in h.records}) == 3
        assert len({r.reservation_id for r in h.records}) == 3

    def test_non_retryable_fails_closed_immediately(self, models: ModelsConfig) -> None:
        client = MockClient({"l1": [err(400), ok_reply()]})
        h = Harness(models, client)
        with pytest.raises(TierExhaustedError, match="non-retryable"):
            h.call()
        assert len(client.calls) == 1
        assert h.sleep.calls == []

    def test_alias_specific_auth_error_switches_alias(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [err(401, alias_specific=True), ok_reply()]}))
        assert h.call().alias == "l1-backup"
        assert h.records[1].fallback_reason == "l1-primary:http_401"

    def test_schema_correction_retry_once(self, models: ModelsConfig) -> None:
        client = MockClient({"l1": [MockReply.ok('{"status": "ok"}'), ok_reply()]})
        h = Harness(models, client)
        h.call()
        assert [r.status for r in h.records] == ["success", "success"]
        assert h.records[1].retry_reason == "schema_invalid"
        assert len(client.calls[0].messages) == 2
        correction = client.calls[1].messages[2]
        assert correction.role == "user"
        assert "schema_correction" in correction.content
        assert h.sleep.calls == []

    def test_schema_retry_moves_to_backup_when_primary_used_up(self, models: ModelsConfig) -> None:
        client = MockClient({"l1": [err(500), MockReply.ok("{}"), ok_reply()]})
        h = Harness(models, client)
        assert h.call().alias == "l1-backup"
        assert [c.alias for c in client.calls] == ["l1-primary", "l1-primary", "l1-backup"]
        assert h.records[2].retry_reason == "schema_invalid"
        assert h.records[2].fallback_reason == "l1-primary:attempts_exhausted"

    def test_schema_invalid_twice_fails_closed(self, models: ModelsConfig) -> None:
        bad = MockReply.ok("not json")
        client = MockClient({"l1": [bad, bad, ok_reply()]})
        h = Harness(models, client)
        with pytest.raises(SchemaValidationFailedError) as exc_info:
            h.call()
        assert exc_info.value.failed_layer == "l1"
        assert len(client.calls) == 2

    def test_schema_retry_disabled(self, models: ModelsConfig) -> None:
        client = MockClient({"l1": [MockReply.ok("{}")]})
        with pytest.raises(SchemaValidationFailedError):
            Harness(models, client).call(schema_retry=False)
        assert len(client.calls) == 1

    def test_schema_retry_on_last_attempt_fails_closed(self, models: ModelsConfig) -> None:
        client = MockClient({"l1": [err(500), err(500), MockReply.ok("{}"), ok_reply()]})
        with pytest.raises(SchemaValidationFailedError):
            Harness(models, client).call()
        assert len(client.calls) == 3  # the tier limit wins over the correction retry

    def test_open_circuit_skips_alias_without_http(self, models: ModelsConfig) -> None:
        clock = FakeClock()
        breaker = CircuitBreaker(clock=clock)
        for _ in range(5):
            breaker.record_failure("l1-primary")
        client = MockClient({"l1": [ok_reply()]})
        h = Harness(models, client, clock=clock, breaker=breaker)
        assert h.call().alias == "l1-backup"
        assert [c.alias for c in client.calls] == ["l1-backup"]
        assert h.records[0].fallback_reason == "l1-primary:circuit_open"

    def test_all_circuits_open(self, models: ModelsConfig) -> None:
        clock = FakeClock()
        breaker = CircuitBreaker(clock=clock)
        for alias in ("l1-primary", "l1-backup"):
            for _ in range(5):
                breaker.record_failure(alias)
        client = MockClient()
        with pytest.raises(TierExhaustedError, match="circuit_open"):
            Harness(models, client, clock=clock, breaker=breaker).call()
        assert client.calls == []

    def test_failures_feed_the_breaker(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [err(503), err(503), err(503)]}))
        with pytest.raises(TierExhaustedError):
            h.call()
        assert h.breaker.state("l1-primary") is BreakerState.CLOSED  # 2 < 5

    def test_deadline_too_short_makes_no_call(self, models: ModelsConfig) -> None:
        clock = FakeClock()
        client = MockClient()
        h = Harness(models, client, clock=clock)
        deadline = RunDeadline(90, clock=clock)
        clock.advance(86)
        with pytest.raises(DeadlineExceededError):
            h.call(deadline=deadline)
        assert client.calls == []
        assert h.records == []

    def test_dispatch_timeout_is_clamped_by_deadline(self, models: ModelsConfig) -> None:
        clock = FakeClock()
        client = MockClient({"l1": [ok_reply()]})
        h = Harness(models, client, clock=clock)
        deadline = RunDeadline(90, clock=clock)
        clock.advance(80)
        h.call(deadline=deadline)
        assert client.calls[0].timeout_s == pytest.approx(8.0)  # min(20, 10 - 2)

    def test_backoff_never_eats_last_attempt_window(self, models: ModelsConfig) -> None:
        clock = FakeClock()
        h = Harness(models, MockClient({"l1": [err(503), ok_reply()]}), clock=clock)
        deadline = RunDeadline(90, clock=clock)
        clock.advance(84.8)  # 5.2 s left -> any backoff is clamped to <= 0.2 s
        assert h.call(deadline=deadline).alias == "l1-primary"
        assert len(h.sleep.calls) == 1
        assert 0.0 <= h.sleep.calls[0] <= 0.2 + 1e-9

    def test_retry_after_beyond_remaining_window_switches(self, models: ModelsConfig) -> None:
        clock = FakeClock()
        client = MockClient({"l1": [err(429, retry_after_s=0.5), ok_reply()]})
        h = Harness(models, client, clock=clock)
        deadline = RunDeadline(90, clock=clock)
        clock.advance(84.8)  # Retry-After 0.5 > min(4, 5.2 - 5) -> not honoured
        assert h.call(deadline=deadline).alias == "l1-backup"
        assert h.sleep.calls == []

    def test_real_timeout_via_wait_for(self, models: ModelsConfig) -> None:
        fast = models.model_copy(deep=True)
        fast.tiers["l1"].attempt_timeout_s = 0.05
        client = MockClient({"l1": [MockReply.hanging(), ok_reply()]})
        h = Harness(fast, client)
        h.call()
        assert [r.status for r in h.records] == ["timeout", "success"]
        assert h.records[1].retry_reason == "timeout"

    def test_backoff_formula(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient())
        runner = h.runner
        for n, cap in [(1, 1.0), (2, 2.0), (3, 4.0), (4, 4.0), (9, 4.0)]:
            delays = [runner.backoff_delay(n, None, 300) for _ in range(50)]
            assert all(d is not None and 0.0 <= d <= cap for d in delays)
        assert runner.backoff_delay(1, 4.0, 300) == 4.0
        assert runner.backoff_delay(1, 4.1, 300) is None  # > max_s
        assert runner.backoff_delay(1, 3.0, 7.0) is None  # > remaining - 5
        assert runner.backoff_delay(1, -1.0, 300) == 0.0

    def test_repair_tier_single_attempt(self, models: ModelsConfig) -> None:
        client = MockClient({"repair": [err(503), MockReply.ok("{}")]})
        with pytest.raises(TierExhaustedError):
            Harness(models, client).call("repair", parse=str, schema_retry=False)
        assert len(client.calls) == 1
        assert client.calls[0].alias == "l4-primary"

    def test_unique_attempt_ids_across_calls(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [err(500), ok_reply(), ok_reply()]}))
        h.call()
        h.call()
        ids = [r.attempt_id for r in h.records]
        assert len(ids) == len(set(ids)) == 3


class TestSettlementAndCancellation:
    def test_live_success_with_reported_cost_reconciles(self, models: ModelsConfig) -> None:
        response = GatewayResponse(
            content=l1_ok().model_dump_json(),
            actual_model="vendor/model-x",
            provider="vendor",
            input_tokens=10,
            output_tokens=20,
            reported_cost_usd=Decimal("0.00012"),
        )
        h = Harness(models, FakeLiveClient([response]))
        h.call()
        record = h.records[0]
        assert record.cost_source == "provider_reported"
        assert record.computed_cost_usd == Decimal("0.00012")
        assert record.reconciliation_status == "reconciled"
        assert record.actual_model == "vendor/model-x"
        assert h.reservations.states[record.reservation_id] == "reconciled"

    def test_live_missing_cost_is_uncertain_never_zero(self, models: ModelsConfig) -> None:
        h = Harness(models, FakeLiveClient([GatewayResponse(content=l1_ok().model_dump_json())]))
        h.call()
        record = h.records[0]
        assert record.cost_source == "uncertain"
        assert record.computed_cost_usd is None
        assert h.reservations.states[record.reservation_id] == "uncertain"
        assert h.reservations.reasons[record.reservation_id] == "missing_cost"

    def test_live_timeout_is_uncertain(self, models: ModelsConfig) -> None:
        response = GatewayResponse(content=l1_ok().model_dump_json(), reported_cost_usd=Decimal(0))
        h = Harness(models, FakeLiveClient([GatewayError("timeout"), response]))
        h.call()
        first = h.records[0]
        assert first.status == "timeout"
        assert h.reservations.states[first.reservation_id] == "uncertain"
        assert h.reservations.reasons[first.reservation_id] == "timeout"

    def test_cancel_during_http_marks_uncertain(self, models: ModelsConfig) -> None:
        client = MockClient({"l1": [MockReply.hanging()]})
        h = Harness(models, client)

        async def scenario() -> None:
            task = asyncio.create_task(
                h.runner.run(
                    TierCall("l1", messages(), 1, Layer1Output.model_validate_json),
                    run_id="run-1",
                    deadline=RunDeadline(360, clock=h.clock),
                    sink=h.records.append,
                )
            )
            while not client.calls:
                await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(scenario())
        assert [r.status for r in h.records] == ["cancelled"]
        assert h.reservations.states[h.records[0].reservation_id] == "uncertain"
        assert h.reservations.reasons[h.records[0].reservation_id] == "cancelled"

    @pytest.mark.parametrize("live", [True, False])
    def test_cancel_before_dispatch_releases(self, models: ModelsConfig, live: bool) -> None:
        gate = asyncio.Event()

        class SlowReservations(ZeroCostReservations):
            async def mark_executing(self, reservation_id: str) -> None:
                await gate.wait()
                await super().mark_executing(reservation_id)

        reservations = SlowReservations()
        client: AsyncGatewayClient = FakeLiveClient([]) if live else MockClient()
        h = Harness(models, client, reservations=reservations)

        async def scenario() -> None:
            task = asyncio.create_task(
                h.runner.run(
                    TierCall("l1", messages(), 1, Layer1Output.model_validate_json),
                    run_id="run-1",
                    deadline=RunDeadline(360, clock=h.clock),
                    sink=h.records.append,
                )
            )
            while not reservations.states:
                await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(scenario())
        assert client.calls == []  # type: ignore[attr-defined]
        record = h.records[0]
        assert record.status == "cancelled"
        assert record.cost_source == ("estimated" if live else "mock")
        assert reservations.states[record.reservation_id] == "released_unexecuted"

    def test_reservation_state_machine(self) -> None:
        reservations = ZeroCostReservations()

        async def scenario() -> None:
            rid = await reservations.reserve(
                run_id="r",
                attempt_id="a",
                tier="l1",
                alias="l1-primary",
                est_input_tokens=1,
                max_output_tokens=1,
            )
            with pytest.raises(InternalError):
                await reservations.reconcile(rid, actual_usd=Decimal(0))  # not executing yet
            await reservations.mark_executing(rid)
            with pytest.raises(InternalError):
                await reservations.release_unexecuted(rid, reason="x")  # never after dispatch
            with pytest.raises(InternalError):
                await reservations.reconcile(rid, actual_usd=Decimal("-1"))
            await reservations.mark_uncertain(rid, reason="cancelled")
            with pytest.raises(InternalError):
                await reservations.reconcile(rid, actual_usd=Decimal(0))  # never auto-refunded
            with pytest.raises(InternalError, match="already has"):
                await reservations.reserve(
                    run_id="r",
                    attempt_id="a",
                    tier="l1",
                    alias="l1-primary",
                    est_input_tokens=1,
                    max_output_tokens=1,
                )
            with pytest.raises(InternalError):
                await reservations.mark_executing("unknown")

        asyncio.run(scenario())

    def test_reserve_failure_releases_half_open_probe(self, models: ModelsConfig) -> None:
        class Broken(ZeroCostReservations):
            async def reserve(self, **kwargs: Any) -> str:
                raise InternalError("ledger down")

        clock = FakeClock()
        breaker = CircuitBreaker(clock=clock)
        for _ in range(5):
            breaker.record_failure("l1-primary")
        clock.advance(30)
        h = Harness(models, MockClient(), clock=clock, breaker=breaker, reservations=Broken())
        with pytest.raises(InternalError):
            h.call()
        assert breaker.allow("l1-primary") is True  # probe slot was given back


class TestAttemptUniqueness:
    def test_run_context_rejects_duplicate_attempt_id(self, models: ModelsConfig) -> None:
        h = Harness(models, MockClient({"l1": [ok_reply()]}))
        h.call()
        record = h.records[0]
        ctx = RunContext(run_id="run-1", caller_id="c", request=request(), deadline=RunDeadline(10))
        ctx.record_attempt(record)
        with pytest.raises(InternalError, match="duplicate attempt_id"):
            ctx.record_attempt(record)
        other = RunContext(
            run_id="run-2", caller_id="c", request=request(), deadline=RunDeadline(10)
        )
        with pytest.raises(InternalError, match="another run"):
            other.record_attempt(record)

    def test_with_models_helper_revalidates(self, clean_env: pytest.MonkeyPatch) -> None:
        cfg = mock_config()
        changed = with_models(cfg, repair={"max_rounds": 1})
        assert changed.models.repair.max_rounds == 1
        with pytest.raises(Exception, match="validation"):
            with_models(cfg, repair={"max_rounds": 3})
