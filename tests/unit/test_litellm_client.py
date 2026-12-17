"""Gate 5: the live LiteLLM gateway client, against a mocked HTTP transport.

Every test here runs with MOCK_LLM=true in the environment, so the socket trap
in ``tests/conftest.py`` stays armed: ``httpx.MockTransport`` answers in
process, and any real connect / DNS lookup would fail the test. That proves
the live client's whole request/response path without a single socket.

The fake gateway mimics the OpenAI-compatible ``/chat/completions`` shape and
the LiteLLM proxy response headers documented upstream; prices are the
SYNTHETIC test values from ``tests/budget_helpers.py``, not real prices.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import random
import time
import traceback
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import format_datetime
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from meridian.budgets.estimates import cost_from_usage
from meridian.budgets.ledger import InMemoryLedger, caller_caps_from
from meridian.cli import _resolve_caller
from meridian.config import AppConfig, CallerKeyEntry, ModelsConfig, Settings
from meridian.context.prompts import ChatMessage, parse_prompt
from meridian.errors import (
    ConfigurationError,
    SchemaValidationFailedError,
    TierExhaustedError,
)
from meridian.execution import litellm_client
from meridian.execution.attempts import AttemptRunner, TierCall, ZeroCostReservations
from meridian.execution.circuit_breaker import CircuitBreaker
from meridian.execution.client import (
    GatewayError,
    GatewayRequest,
    MockClient,
    build_gateway_client,
    default_mock_response,
)
from meridian.execution.deadlines import RunDeadline
from meridian.execution.litellm_client import (
    MAX_ATTEMPT_TIMEOUT_S,
    MAX_RETRY_AFTER_S,
    LiteLLMClient,
    parse_cost_header,
    parse_retry_after,
)
from meridian.pipeline.factory import open_pipeline_runner
from meridian.pipeline.runner import PipelineRunner
from meridian.schemas.common import TierName
from meridian.schemas.layers import Layer1Output
from meridian.schemas.responses import AttemptRecord
from tests.budget_helpers import synthetic_pricing
from tests.conftest import OutboundNetworkBlocked
from tests.pipeline_helpers import FakeClock, SleepRecorder, l1_ok, mock_config, request
from tests.unit.test_budgets import LedgerLinkedStore

KEY = "sk-test-MASTER-KEY-MARKER-0123456789"
PROMPT_MARKER = "PRIVATE-PROMPT-MARKER"
PROVIDER_MARKER = "PROVIDER-ERROR-PAYLOAD-MARKER"
BASE_URL = "http://litellm:4000"
NOW = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)

Handler = Callable[[httpx.Request], httpx.Response | Awaitable[httpx.Response]]


# --------------------------------------------------------------------------- helpers
class FakeGateway:
    """Records every HTTP request and answers with scripted responses in order."""

    def __init__(self, *answers: httpx.Response | Exception | Handler) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    async def __call__(self, req: httpx.Request) -> httpx.Response:
        self.requests.append(req)
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, httpx.Response):
            return answer
        result = answer(req)
        return result if isinstance(result, httpx.Response) else await result

    def bodies(self) -> list[dict[str, Any]]:
        return [json.loads(r.content) for r in self.requests]

    def aliases(self) -> list[str]:
        return [str(b["model"]) for b in self.bodies()]


def envelope(
    content: str = '{"ok": true}',
    *,
    model: object = "provider/model-x",
    usage: object = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
    }
    if usage is not None:
        body["usage"] = usage
    return body


def ok(
    content: str = '{"ok": true}',
    *,
    usage: object = None,
    headers: dict[str, str] | None = None,
    model: object = "provider/model-x",
) -> httpx.Response:
    if usage is None:
        usage = {"prompt_tokens": 120, "completion_tokens": 30, "total_tokens": 150}
    return httpx.Response(
        200, json=envelope(content, model=model, usage=usage), headers=headers or {}
    )


def status(code: int, *, headers: dict[str, str] | None = None) -> httpx.Response:
    payload = {"error": {"message": f"{PROVIDER_MARKER} key={KEY}", "type": "provider_error"}}
    return httpx.Response(code, json=payload, headers=headers or {})


def make_client(gateway: FakeGateway, **kwargs: Any) -> LiteLLMClient:
    kwargs.setdefault("now", lambda: NOW)
    return LiteLLMClient(
        base_url=kwargs.pop("base_url", BASE_URL),
        api_key=SecretStr(KEY),
        transport=httpx.MockTransport(gateway),
        **kwargs,
    )


def gw_request(
    alias: str = "l1-primary", *, tier: TierName = "l1", timeout_s: float = 5.0
) -> GatewayRequest:
    return GatewayRequest(
        attempt_id="att-1",
        tier=tier,
        alias=alias,
        messages=(
            ChatMessage("system", "trusted policy"),
            ChatMessage("user", json.dumps({"untrusted": {"original_task": PROMPT_MARKER}})),
        ),
        max_output_tokens=256,
        timeout_s=timeout_s,
    )


def complete(client: LiteLLMClient, req: GatewayRequest | None = None) -> Any:
    async def go() -> Any:
        try:
            return await client.complete(req or gw_request())
        finally:
            await client.aclose()

    return asyncio.run(go())


def failure(client: LiteLLMClient, req: GatewayRequest | None = None) -> GatewayError:
    with pytest.raises(GatewayError) as info:
        complete(client, req)
    return info.value


def assert_secret_free(error: BaseException, log_text: str = "") -> None:
    rendered = "".join(traceback.format_exception(error)) + repr(error) + str(error) + log_text
    for marker in (KEY, PROMPT_MARKER, PROVIDER_MARKER):
        assert marker not in rendered
    assert error.__cause__ is None
    assert error.__context__ is None  # no httpx exception (with request headers) attached


# --------------------------------------------------------------------------- request
class TestRequestShape:
    def test_one_openai_compatible_post(self) -> None:
        gateway = FakeGateway(ok())
        complete(make_client(gateway), gw_request("l2-backup", tier="l2"))
        assert len(gateway.requests) == 1
        sent = gateway.requests[0]
        assert sent.method == "POST"
        assert str(sent.url) == "http://litellm:4000/chat/completions"
        assert sent.headers["authorization"] == f"Bearer {KEY}"
        assert sent.headers["content-type"] == "application/json"
        body = gateway.bodies()[0]
        # Only these fields: never `user`, never caller-supplied model IDs or URLs.
        assert set(body) == {"model", "messages", "max_tokens", "stream"}
        assert body["model"] == "l2-backup"
        assert body["max_tokens"] == 256
        assert body["stream"] is False
        assert [m["role"] for m in body["messages"]] == ["system", "user"]

    @pytest.mark.parametrize(
        ("base_url", "endpoint"),
        [
            ("http://litellm:4000", "http://litellm:4000/chat/completions"),
            ("http://litellm:4000/", "http://litellm:4000/chat/completions"),
            ("https://gw.internal/proxy/", "https://gw.internal/proxy/chat/completions"),
        ],
    )
    def test_endpoint_join(self, base_url: str, endpoint: str) -> None:
        client = make_client(FakeGateway(ok()), base_url=base_url)
        assert client.endpoint == endpoint
        asyncio.run(client.aclose())

    @pytest.mark.parametrize(
        "base_url",
        [
            "ftp://litellm:4000",
            "litellm:4000",
            "http://user:SECRET-PW@litellm:4000",
            "http://litellm:4000?token=SECRET-PW",
            "http://litellm:4000#frag",
            "http://litellm:notaport",
            "http://",
        ],
    )
    def test_bad_base_url_refused(self, base_url: str) -> None:
        with pytest.raises(ConfigurationError) as info:
            make_client(FakeGateway(ok()), base_url=base_url)
        assert "SECRET-PW" not in str(info.value)

    @pytest.mark.parametrize("key", ["", "   ", "abc\r\nX-Injected: 1"])
    def test_bad_master_key_refused(self, key: str) -> None:
        with pytest.raises(ConfigurationError, match="LITELLM_MASTER_KEY"):
            LiteLLMClient(base_url=BASE_URL, api_key=SecretStr(key))

    def test_repr_has_no_key(self) -> None:
        client = make_client(FakeGateway(ok()))
        assert KEY not in repr(client)
        assert "litellm:4000" in repr(client)
        asyncio.run(client.aclose())


# --------------------------------------------------------------------------- success
class TestSuccess:
    def test_content_tokens_model_cost_extracted(self) -> None:
        headers = {
            "x-litellm-response-cost": "0.000123",
            "x-litellm-model-api-base": "https://api.provider.example/v1?api-key=SECRETQ",
            "x-litellm-attempted-retries": "0",
            "x-litellm-attempted-fallbacks": "0",
            "x-litellm-model-group": "l1-primary",
        }
        response = complete(make_client(FakeGateway(ok("hello", headers=headers))))
        assert response.content == "hello"
        assert response.actual_model == "provider/model-x"
        assert response.provider == "api.provider.example"
        assert response.http_status == 200
        assert (response.input_tokens, response.output_tokens) == (120, 30)
        assert response.reported_cost_usd == Decimal("0.00012300")
        assert response.gateway_anomaly is None

    @pytest.mark.parametrize(
        "usage",
        [
            {},
            {"prompt_tokens": True, "completion_tokens": False},
            {"prompt_tokens": -1, "completion_tokens": "30"},
            {"prompt_tokens": 1.5, "completion_tokens": None},
            "not-a-dict",
        ],
    )
    def test_missing_or_invalid_usage_is_none(self, usage: object) -> None:
        response = complete(make_client(FakeGateway(ok(usage=usage))))
        assert (response.input_tokens, response.output_tokens) == (None, None)
        assert response.reported_cost_usd is None

    def test_missing_usage_key(self) -> None:
        body = envelope()
        response = complete(make_client(FakeGateway(httpx.Response(200, json=body))))
        assert (response.input_tokens, response.output_tokens) == (None, None)

    @pytest.mark.parametrize("model", [None, 42, "", "bad model id with spaces", "x" * 300])
    def test_unsafe_model_ids_become_unknown(self, model: object) -> None:
        assert complete(make_client(FakeGateway(ok(model=model)))).actual_model == "unknown"

    @pytest.mark.parametrize(
        ("api_base", "provider"),
        [
            (None, "unknown"),
            ("not a url", "unknown"),
            ("https://USER:pw@Host.Example:8443/x", "host.example"),
        ],
    )
    def test_provider_is_api_base_hostname_only(self, api_base: str | None, provider: str) -> None:
        headers = {} if api_base is None else {"x-litellm-model-api-base": api_base}
        assert complete(make_client(FakeGateway(ok(headers=headers)))).provider == provider


class TestCostHeader:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (None, None),
            ("", None),
            ("None", None),
            ("0", Decimal("0E-8")),
            ("0.5", Decimal("0.50000000")),
            ("1.5e-05", Decimal("0.00001500")),
            ("0.000000001", Decimal("0.00000001")),  # rounded UP, never under-booked
            ("-0.01", None),
            ("NaN", None),
            ("Infinity", None),
            ("1e999999", None),
            ("abc", None),
        ],
    )
    def test_parse(self, raw: str | None, expected: Decimal | None) -> None:
        assert parse_cost_header(raw) == expected


# --------------------------------------------------------------------------- timeouts
class TestTimeouts:
    @pytest.mark.parametrize(
        "exc",
        [
            httpx.ConnectTimeout("connect"),
            httpx.ReadTimeout("read"),
            httpx.WriteTimeout("write"),
            httpx.PoolTimeout("pool"),
        ],
    )
    def test_httpx_timeouts_map_to_timeout(self, exc: Exception) -> None:
        error = failure(make_client(FakeGateway(exc)))
        assert error.kind == "timeout"
        assert error.retryable
        assert error.failure_code == "tier_exhausted"
        assert_secret_free(error)

    def test_total_wall_clock_bound(self) -> None:
        async def slow(_req: httpx.Request) -> httpx.Response:
            await asyncio.sleep(30)
            return ok()  # pragma: no cover - never reached

        started = time.monotonic()
        error = failure(make_client(FakeGateway(slow)), gw_request(timeout_s=0.05))
        assert error.kind == "timeout"
        assert time.monotonic() - started < 5

    def test_per_call_timeout_reaches_httpx(self) -> None:
        gateway = FakeGateway(ok())
        complete(make_client(gateway), gw_request(timeout_s=7.5))
        assert gateway.requests[0].extensions["timeout"]["read"] == 7.5

    def test_timeout_clamped_to_client_maximum(self) -> None:
        gateway = FakeGateway(ok())
        complete(make_client(gateway), gw_request(timeout_s=10_000))
        assert gateway.requests[0].extensions["timeout"]["read"] == MAX_ATTEMPT_TIMEOUT_S

    @pytest.mark.parametrize("timeout_s", [0.0, -1.0, float("nan"), float("inf")])
    def test_unusable_timeout_never_dispatches(self, timeout_s: float) -> None:
        gateway = FakeGateway(ok())
        assert failure(make_client(gateway), gw_request(timeout_s=timeout_s)).kind == "timeout"
        assert gateway.requests == []

    def test_max_timeout_must_stay_below_reaper_ttl(self) -> None:
        with pytest.raises(ConfigurationError):
            make_client(FakeGateway(ok()), max_timeout_s=MAX_ATTEMPT_TIMEOUT_S + 1)


# --------------------------------------------------------------------------- errors
class TestTransportErrors:
    @pytest.mark.parametrize(
        "exc",
        [
            httpx.ConnectError(f"connection refused {KEY}"),
            httpx.ReadError("reset"),
            httpx.RemoteProtocolError("garbage"),
            httpx.DecodingError("bad gzip"),
        ],
    )
    def test_map_to_transport(self, exc: Exception) -> None:
        error = failure(make_client(FakeGateway(exc)))
        assert (error.kind, error.http_status, error.retryable) == ("transport", None, True)
        assert_secret_free(error)


class TestHttpErrors:
    @pytest.mark.parametrize(
        ("code", "retryable", "alias_specific"),
        [
            (408, True, False),
            (429, True, False),
            (500, True, False),
            (502, True, False),
            (503, True, False),
            (504, True, False),
            (400, False, False),
            (401, False, True),
            (403, False, True),
            (404, False, True),
            (409, False, False),
            (413, False, False),
            (422, False, False),
        ],
    )
    def test_classification(self, code: int, retryable: bool, alias_specific: bool) -> None:
        gateway = FakeGateway(status(code))
        error = failure(make_client(gateway))
        assert (error.kind, error.http_status) == ("http", code)
        assert error.retryable is retryable
        assert error.alias_specific is alias_specific
        assert error.reason == f"http_{code}"
        assert error.failure_code == "tier_exhausted"
        assert isinstance(error.to_meridian_error("l1"), TierExhaustedError)
        assert len(gateway.requests) == 1  # exactly one HTTP call, no hidden retry
        assert_secret_free(error)

    def test_redirects_are_not_followed(self) -> None:
        gateway = FakeGateway(
            httpx.Response(307, headers={"location": "http://evil.example/chat/completions"})
        )
        error = failure(make_client(gateway))
        assert (error.kind, error.http_status, error.retryable) == ("http", 307, False)
        assert len(gateway.requests) == 1

    @pytest.mark.parametrize("code", [429, 503])
    def test_retry_after_seconds(self, code: int) -> None:
        error = failure(make_client(FakeGateway(status(code, headers={"retry-after": "2"}))))
        assert error.retry_after_s == 2.0

    def test_retry_after_http_date(self) -> None:
        when = format_datetime(NOW + timedelta(seconds=30), usegmt=True)
        error = failure(make_client(FakeGateway(status(429, headers={"retry-after": when}))))
        assert error.retry_after_s == 30.0

    def test_no_retry_after(self) -> None:
        assert failure(make_client(FakeGateway(status(429)))).retry_after_s is None


class TestRetryAfterParsing:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (None, None),
            ("", None),
            ("0", 0.0),
            ("2", 2.0),
            (" 1.5 ", 1.5),
            ("-5", None),
            ("soon", None),
            ("999999999", MAX_RETRY_AFTER_S),
            ("Thu, 17 Dec 2026 12:00:10 GMT", 10.0),
            ("Thu, 17 Dec 2026 11:00:00 GMT", 0.0),  # in the past
            ("Thu, 17 Dec 2026 12:00:04 -0000", 4.0),
        ],
    )
    def test_parse(self, raw: str | None, expected: float | None) -> None:
        assert parse_retry_after(raw, now=NOW) == expected


class TestMalformed:
    @pytest.mark.parametrize(
        "body",
        [
            b"not json at all",
            b"\xff\xfe\xfa invalid utf-8",
            b"[]",
            b"null",
            b"{}",
            b'{"error": {"message": "x"}}',
            b'{"choices": []}',
            b'{"choices": ["text"]}',
            b'{"choices": [{"text": "legacy completion"}]}',
            b'{"choices": [{"message": {"role": "assistant", "content": null}}]}',
            b'{"choices": [{"message": {"content": [{"type": "text", "text": "x"}]}}]}',
            b"[" * 100_000,
        ],
    )
    def test_unusable_envelope(self, body: bytes) -> None:
        gateway = FakeGateway(httpx.Response(200, content=body))
        error = failure(make_client(gateway))
        assert (error.kind, error.http_status) == ("malformed", 200)
        assert not error.retryable
        assert error.failure_code == "schema_validation_failed"
        assert isinstance(error.to_meridian_error("l1"), SchemaValidationFailedError)
        assert len(gateway.requests) == 1
        assert_secret_free(error)

    def test_oversized_body(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(litellm_client, "MAX_RESPONSE_BYTES", 64)
        big = ok("x" * 500)
        assert failure(make_client(FakeGateway(big))).kind == "malformed"

    def test_oversized_declared_length(self) -> None:
        huge = httpx.Response(200, content=b"{}", headers={"content-length": "9" * 40})
        assert failure(make_client(FakeGateway(huge))).kind == "malformed"


class TestErrorMapping:
    @pytest.mark.parametrize(
        ("error", "code", "http"),
        [
            (GatewayError("timeout"), "tier_exhausted", 502),
            (GatewayError("transport"), "tier_exhausted", 502),
            (GatewayError("http", http_status=500), "tier_exhausted", 502),
            (GatewayError("http", http_status=400), "tier_exhausted", 502),
            (GatewayError("malformed", http_status=200), "schema_validation_failed", 502),
        ],
    )
    def test_failure_codes(self, error: GatewayError, code: str, http: int) -> None:
        mapped = error.to_meridian_error("l3")
        assert error.failure_code == code
        assert mapped.code == code
        assert mapped.http_status == http
        assert mapped.failed_layer == "l3"


class TestGatewayContract:
    @pytest.mark.parametrize(
        ("headers", "anomaly"),
        [
            ({}, None),
            ({"x-litellm-attempted-retries": "0"}, None),
            ({"x-litellm-attempted-retries": "None"}, None),
            ({"x-litellm-attempted-retries": "1"}, "gateway_hidden_retry"),
            ({"x-litellm-attempted-retries": "lots"}, "gateway_hidden_retry"),
            ({"x-litellm-attempted-fallbacks": "1"}, "gateway_hidden_fallback"),
            ({"x-litellm-model-group": "l1-primary"}, None),
            ({"x-litellm-model-group": "l1-backup"}, "gateway_model_group_mismatch"),
        ],
    )
    def test_hidden_retry_or_fallback_flagged(
        self, headers: dict[str, str], anomaly: str | None, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.DEBUG)
        response = complete(make_client(FakeGateway(ok(headers=headers))))
        assert response.gateway_anomaly == anomaly
        assert ("gateway_contract_violation" in caplog.text) is (anomaly is not None)


# --------------------------------------------------------------------------- secrets
class TestSecretFreeLogs:
    @pytest.mark.parametrize(
        "answer",
        [
            httpx.ReadTimeout(f"read {KEY}"),
            httpx.ConnectError(f"refused {KEY}"),
            status(500),
            status(401),
            httpx.Response(200, content=f"{PROVIDER_MARKER} {KEY}".encode()),
        ],
    )
    def test_failures_never_leak(self, answer: Any, caplog: pytest.LogCaptureFixture) -> None:
        caplog.set_level(logging.DEBUG)  # includes httpx / httpcore debug logs
        error = failure(make_client(FakeGateway(answer)))
        assert_secret_free(error, caplog.text)
        assert "gateway_call_failed" in caplog.text

    def test_success_logs_ids_not_content(self, caplog: pytest.LogCaptureFixture) -> None:
        caplog.set_level(logging.DEBUG)
        complete(make_client(FakeGateway(ok(f"answer {PROMPT_MARKER}"))))
        record = next(r for r in caplog.records if r.getMessage() == "gateway_call")
        assert record.__dict__["attempt_id"] == "att-1"
        assert record.__dict__["alias"] == "l1-primary"
        for marker in (KEY, PROMPT_MARKER):
            assert marker not in caplog.text


# --------------------------------------------------------------------------- attempts
@pytest.fixture
def models(clean_env: pytest.MonkeyPatch) -> ModelsConfig:
    return mock_config().models


class AttemptHarness:
    """The real attempt layer (single retry owner) driving the real live client."""

    def __init__(self, models: ModelsConfig, gateway: FakeGateway, *, pricing: Any = None) -> None:
        self.gateway = gateway
        self.clock = FakeClock()
        self.sleep = SleepRecorder(self.clock)
        self.records: list[AttemptRecord] = []
        self.reservations = ZeroCostReservations()
        self.client = make_client(gateway)
        self.runner = AttemptRunner(
            client=self.client,
            models=models,
            breaker=CircuitBreaker(clock=self.clock),
            reservations=self.reservations,
            pricing=pricing,
            sleep=self.sleep,
            rng=random.Random(7),  # noqa: S311 - deterministic jitter in tests
            monotonic=self.clock,
        )

    def call(self, *, deadline: RunDeadline | None = None) -> Any:
        async def go() -> Any:
            try:
                return await self.runner.run(
                    TierCall(
                        tier="l1",
                        messages=gw_request().messages,
                        est_input_tokens=100,
                        parse=Layer1Output.model_validate_json,
                    ),
                    run_id="run-1",
                    deadline=deadline or RunDeadline(360, clock=self.clock),
                    sink=self.records.append,
                )
            finally:
                await self.client.aclose()

        return asyncio.run(go())

    def reservation_states(self) -> list[str]:
        return list(self.reservations.states.values())


L1_JSON = l1_ok().model_dump_json()


class TestWithAttemptRunner:
    def test_http_calls_equal_app_attempts(self, models: ModelsConfig) -> None:
        """num_retries 0 end to end: 3 app attempts == 3 HTTP requests, never more."""
        h = AttemptHarness(models, FakeGateway(status(500)))
        with pytest.raises(TierExhaustedError):
            h.call()
        assert h.gateway.aliases() == ["l1-primary", "l1-primary", "l1-backup"]
        assert [r.status for r in h.records] == ["http_error"] * 3
        assert [r.http_status for r in h.records] == [500] * 3
        # A paid call that failed is never refunded: uncertain, not released.
        assert h.reservation_states() == ["uncertain"] * 3

    def test_retry_after_honoured_then_success(self, models: ModelsConfig) -> None:
        gateway = FakeGateway(status(429, headers={"retry-after": "1"}), ok(L1_JSON))
        h = AttemptHarness(models, gateway)
        result = h.call()
        assert result.alias == "l1-primary"
        assert h.sleep.calls == [1.0]
        assert gateway.aliases() == ["l1-primary", "l1-primary"]

    def test_retry_after_too_long_switches_to_backup(self, models: ModelsConfig) -> None:
        gateway = FakeGateway(status(429, headers={"retry-after": "3600"}), ok(L1_JSON))
        h = AttemptHarness(models, gateway)
        assert h.call().alias == "l1-backup"
        assert h.sleep.calls == []
        assert h.records[1].fallback_reason == "l1-primary:retry_after_too_long"

    def test_alias_specific_auth_failure_switches(self, models: ModelsConfig) -> None:
        h = AttemptHarness(models, FakeGateway(status(401), ok(L1_JSON)))
        assert h.call().alias == "l1-backup"
        assert h.records[1].fallback_reason == "l1-primary:http_401"

    def test_bad_request_fails_closed_after_one_call(self, models: ModelsConfig) -> None:
        h = AttemptHarness(models, FakeGateway(status(400)))
        with pytest.raises(TierExhaustedError, match="non-retryable"):
            h.call()
        assert len(h.gateway.requests) == 1

    def test_malformed_envelope_fails_closed(self, models: ModelsConfig) -> None:
        h = AttemptHarness(models, FakeGateway(httpx.Response(200, content=b"<html>")))
        with pytest.raises(SchemaValidationFailedError):
            h.call()
        assert len(h.gateway.requests) == 1
        assert h.records[0].status == "schema_invalid"
        assert h.records[0].cost_source == "uncertain"
        assert h.reservation_states() == ["uncertain"]

    def test_timeout_is_clamped_by_run_deadline(self, models: ModelsConfig) -> None:
        h = AttemptHarness(models, FakeGateway(ok(L1_JSON)))
        deadline = RunDeadline(90, clock=h.clock)
        h.clock.advance(84.0)  # 6 s left -> min(20 s tier, 6 - 2) = 4 s
        h.call(deadline=deadline)
        assert h.gateway.requests[0].extensions["timeout"]["read"] == pytest.approx(4.0)

    def test_pricing_table_settles_known_usage(self, models: ModelsConfig) -> None:
        pricing = synthetic_pricing()
        h = AttemptHarness(models, FakeGateway(ok(L1_JSON)), pricing=pricing)
        h.call()
        record = h.records[0]
        expected = cost_from_usage(
            pricing.aliases["l1-primary"], input_tokens=120, output_tokens=30
        )
        assert expected == Decimal("0.00081000")  # (120 * 3 + 30 * 15) / 1e6
        assert (record.cost_source, record.computed_cost_usd) == ("pricing_table", expected)
        assert record.reconciliation_status == "reconciled"
        assert record.actual_model == "provider/model-x"
        assert h.reservation_states() == ["reconciled"]

    def test_reported_cost_used_without_pricing(self, models: ModelsConfig) -> None:
        usage = {"prompt_tokens": 120, "completion_tokens": 30}
        reply = ok(L1_JSON, usage=usage, headers={"x-litellm-response-cost": "0.0042"})
        pricing = synthetic_pricing(unpriced=("l1-primary",))
        h = AttemptHarness(models, FakeGateway(reply), pricing=pricing)
        h.call()
        assert h.records[0].cost_source == "provider_reported"
        assert h.records[0].computed_cost_usd == Decimal("0.0042")

    @pytest.mark.parametrize(
        "usage",
        [
            {},
            # [V Gate 6] LiteLLM v1.108.32 fabricates zero usage when the provider
            # sends none; the cost header it derives from that is $0 and untrusted.
            {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
            {"prompt_tokens": 120, "completion_tokens": 0},
        ],
    )
    def test_cost_header_without_real_usage_is_uncertain(
        self, models: ModelsConfig, usage: dict[str, int]
    ) -> None:
        reply = ok(L1_JSON, usage=usage, headers={"x-litellm-response-cost": "0"})
        h = AttemptHarness(models, FakeGateway(reply), pricing=synthetic_pricing())
        h.call()
        assert h.records[0].cost_source == "uncertain"
        assert h.records[0].computed_cost_usd is None  # never $0
        assert (h.records[0].actual_input_tokens, h.records[0].actual_output_tokens) == (
            None,
            None,
        )
        assert h.reservation_states() == ["uncertain"]

    def test_missing_usage_and_cost_is_uncertain(self, models: ModelsConfig) -> None:
        h = AttemptHarness(models, FakeGateway(ok(L1_JSON, usage={})), pricing=synthetic_pricing())
        h.call()
        assert h.records[0].cost_source == "uncertain"
        assert h.records[0].computed_cost_usd is None  # never $0
        assert h.reservation_states() == ["uncertain"]
        assert h.reservations.reasons == {next(iter(h.reservations.states)): "missing_cost"}

    def test_free_alias_without_usage_is_zero(self, models: ModelsConfig) -> None:
        pricing = synthetic_pricing(free=("l1-primary",))
        h = AttemptHarness(models, FakeGateway(ok(L1_JSON, usage={})), pricing=pricing)
        h.call()
        assert (h.records[0].cost_source, h.records[0].computed_cost_usd) == (
            "pricing_table",
            Decimal("0"),
        )

    def test_hidden_retry_makes_cost_uncertain(self, models: ModelsConfig) -> None:
        reply = ok(L1_JSON, headers={"x-litellm-attempted-retries": "2"})
        h = AttemptHarness(models, FakeGateway(reply), pricing=synthetic_pricing())
        assert h.call().alias == "l1-primary"  # the content is still usable
        assert h.records[0].cost_source == "uncertain"
        assert list(h.reservations.reasons.values()) == ["gateway_hidden_retry"]


# --------------------------------------------------------------------------- wiring
def _live_env(clean_env: pytest.MonkeyPatch) -> None:
    clean_env.setenv("MOCK_LLM", "false")
    clean_env.setenv("LITELLM_BASE_URL", BASE_URL)
    clean_env.setenv("LITELLM_MASTER_KEY", KEY)


def live_config(clean_env: pytest.MonkeyPatch) -> AppConfig:
    """Real models/policy with SYNTHETIC prices, switched to live mode in memory.

    The process environment keeps MOCK_LLM=true, so the socket trap stays armed.
    """
    config = mock_config()
    live = config.settings.model_copy(
        update={
            "mock_llm": False,
            "litellm_base_url": BASE_URL,
            "litellm_master_key": SecretStr(KEY),
        }
    )
    return dataclasses.replace(config, settings=live, pricing=synthetic_pricing())


class TestSocketTrapArmed:
    def test_real_transport_is_blocked_in_this_suite(self) -> None:
        """Without the mocked transport the live client would hit the socket trap:
        proves the mocked-transport tests above really ran with zero sockets."""
        client = LiteLLMClient(base_url="http://127.0.0.1:9", api_key=SecretStr(KEY))
        with pytest.raises(BaseException) as info:  # noqa: PT011 - asyncio may wrap it
            complete(client)
        assert _contains(info.value, OutboundNetworkBlocked)


def _contains(exc: BaseException | None, kind: type[BaseException], depth: int = 0) -> bool:
    """True if ``kind`` is ``exc``, its cause/context, or inside an exception group."""
    if exc is None or depth > 20:
        return False
    if isinstance(exc, kind):
        return True
    nested = list(exc.exceptions) if isinstance(exc, BaseExceptionGroup) else []
    nested += [exc.__cause__, exc.__context__]
    return any(_contains(e, kind, depth + 1) for e in nested)


class TestFactory:
    def test_mock_settings_build_mock_client(self, clean_env: pytest.MonkeyPatch) -> None:
        assert isinstance(build_gateway_client(Settings()), MockClient)

    def test_mock_settings_refuse_a_transport(self, clean_env: pytest.MonkeyPatch) -> None:
        with pytest.raises(ConfigurationError, match="no transport"):
            build_gateway_client(Settings(), transport=httpx.MockTransport(FakeGateway(ok())))

    def test_live_settings_build_litellm_client(self, clean_env: pytest.MonkeyPatch) -> None:
        _live_env(clean_env)
        client = build_gateway_client(Settings())
        assert isinstance(client, LiteLLMClient)
        assert not client.is_mock
        assert client.endpoint == "http://litellm:4000/chat/completions"
        asyncio.run(client.aclose())

    def test_live_settings_need_gateway(self, clean_env: pytest.MonkeyPatch) -> None:
        clean_env.setenv("MOCK_LLM", "false")
        with pytest.raises(ConfigurationError, match="LITELLM_BASE_URL"):
            build_gateway_client(Settings())

    def test_open_runner_mock_mode(self, clean_env: pytest.MonkeyPatch) -> None:
        async def go() -> str:
            async with open_pipeline_runner(mock_config()) as runner:
                return (await runner.run(request())).status

        assert asyncio.run(go()) == "ok"

    def test_open_runner_mock_mode_refuses_network_parts(
        self, clean_env: pytest.MonkeyPatch
    ) -> None:
        async def go() -> None:
            transport = httpx.MockTransport(FakeGateway(ok()))
            async with open_pipeline_runner(mock_config(), transport=transport):
                pass  # pragma: no cover

        with pytest.raises(ConfigurationError, match="zero-network"):
            asyncio.run(go())

    def test_open_runner_live_needs_callers(self, clean_env: pytest.MonkeyPatch) -> None:
        async def go() -> None:
            async with open_pipeline_runner(live_config(clean_env)):
                pass  # pragma: no cover

        with pytest.raises(ConfigurationError, match="MERIDIAN_CALLER_KEY_HASHES"):
            asyncio.run(go())

    def test_runner_refuses_mock_client_in_live_mode(self, clean_env: pytest.MonkeyPatch) -> None:
        ledger = InMemoryLedger(
            pricing=synthetic_pricing(),
            global_daily_cap_usd=Decimal("3.00"),
            caller_daily_cap=caller_caps_from({"local-mock": Decimal("2.00")}),
        )
        with pytest.raises(ConfigurationError, match="live gateway client"):
            PipelineRunner(
                live_config(clean_env),
                client=MockClient(),
                store=LedgerLinkedStore(ledger),
                reservations=ledger,
            )


def stub_litellm(req: httpx.Request) -> httpx.Response:
    """A fake LiteLLM proxy: answers each alias with the deterministic mock output."""
    body = json.loads(req.content)
    alias = str(body["model"])
    messages = tuple(ChatMessage(m["role"], m["content"]) for m in body["messages"])
    tier: TierName = (
        "l1"
        if alias.startswith("l1")
        else "l2"
        if alias.startswith("l2")
        else ("l3" if alias.startswith("l3") else "l4")
    )
    gw = GatewayRequest(
        attempt_id="stub",
        tier=tier,
        alias=alias,
        messages=messages,
        max_output_tokens=int(body["max_tokens"]),
        timeout_s=1.0,
    )
    content = default_mock_response(gw, parse_prompt(messages))
    usage = {"prompt_tokens": 500, "completion_tokens": 100}
    return httpx.Response(
        200,
        json=envelope(content, model=f"provider/{alias}-model", usage=usage),
        headers={"x-litellm-attempted-retries": "0", "x-litellm-model-group": alias},
    )


class TestLivePipelineEndToEnd:
    def test_full_run_through_live_client_and_ledger(self, clean_env: pytest.MonkeyPatch) -> None:
        """Runner + LiteLLMClient + budget ledger, with zero sockets (trap armed)."""
        config = live_config(clean_env)
        ledger = InMemoryLedger(
            pricing=config.pricing,
            global_daily_cap_usd=Decimal("3.00"),
            caller_daily_cap=caller_caps_from({"local-mock": Decimal("2.00")}),
        )
        gateway = FakeGateway(stub_litellm)
        client = make_client(gateway)
        runner = PipelineRunner(
            config,
            client=client,
            store=LedgerLinkedStore(ledger),
            reservations=ledger,
            sleep=SleepRecorder(),
        )

        async def go() -> Any:
            try:
                return await runner.execute(request())
            finally:
                await client.aclose()

        result = asyncio.run(go())
        response = result.response
        assert response.status == "ok"
        assert gateway.aliases() == ["l1-primary", "l2-primary", "l3-primary", "l4-primary"]
        per_call = cost_from_usage(
            config.pricing.aliases["l1-primary"], input_tokens=500, output_tokens=100
        )
        assert per_call == Decimal("0.00300000")
        assert response.cost.reconciliation_status == "reconciled"
        assert response.cost.cost_by_layer == dict.fromkeys(("l1", "l2", "l3", "l4"), per_call)
        assert {a.cost_source for a in result.attempts} == {"pricing_table"}
        assert {a.actual_model for a in result.attempts} == {
            f"provider/{t}-primary-model" for t in ("l1", "l2", "l3", "l4")
        }
        assert {r.status for r in ledger._reservations.values()} == {"reconciled"}


class TestCliCallerSelection:
    def test_mock_mode_defaults_to_local_caller(self, clean_env: pytest.MonkeyPatch) -> None:
        assert _resolve_caller(mock_config(), None) == "local-mock"
        assert _resolve_caller(mock_config(), "tester") == "tester"

    def test_live_mode_uses_configured_callers_only(self, clean_env: pytest.MonkeyPatch) -> None:
        alice = CallerKeyEntry(caller_id="alice", key_sha256="0" * 64, daily_cap_usd=Decimal("1"))
        bob = CallerKeyEntry(caller_id="bob", key_sha256="1" * 64, daily_cap_usd=Decimal("1"))
        one = dataclasses.replace(live_config(clean_env), caller_keys=(alice,))
        two = dataclasses.replace(one, caller_keys=(alice, bob))
        assert _resolve_caller(one, None) == "alice"
        assert _resolve_caller(two, "bob") == "bob"
        with pytest.raises(ConfigurationError, match="--caller-id"):
            _resolve_caller(two, None)
        with pytest.raises(ConfigurationError, match="not a caller"):
            _resolve_caller(one, "mallory")
