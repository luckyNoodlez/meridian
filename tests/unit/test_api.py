"""Gate 6: HTTP API service (FastAPI) in-process, zero network (socket trap armed).

Mock-mode tests use the real factory (MockClient + MockStore). "Live" tests use
the live-mode config with SYNTHETIC prices, the real ``LiteLLMClient`` over
``httpx.MockTransport`` (a fake LiteLLM proxy) and the in-memory budget ledger,
so auth, idempotency, budgets (402), ledger cost read-back and readiness are
proven end to end without a socket. The Postgres-backed API test lives in
``tests/integration/test_api_pg.py``.
"""

from __future__ import annotations

import asyncio
import json
import logging
from decimal import Decimal
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from meridian.api.app import create_app
from meridian.api.auth import CallerAuthenticator, InflightLimiter, TokenBucketLimiter
from meridian.budgets.estimates import cost_from_usage
from meridian.budgets.ledger import InMemoryLedger, caller_caps_from
from meridian.config import AppConfig
from meridian.errors import ConfigurationError, RateLimitedError, UnauthorizedError
from meridian.execution.client import MockClient
from meridian.execution.idempotency import IdempotencyClaim, request_hash
from meridian.persistence.mock_store import MockStore
from meridian.pipeline.runner import PipelineRunner, RunResult
from meridian.schemas.requests import PipelineRequest
from meridian.schemas.responses import PipelineResponse
from tests.api_helpers import (
    ALICE,
    ALICE_TOKEN,
    BOB_TOKEN,
    api_client,
    auth,
    body,
    run_headers,
    service,
    with_callers,
    with_policy,
)
from tests.pipeline_helpers import FakeClock, SleepRecorder, mock_config
from tests.unit.test_budgets import LedgerLinkedStore
from tests.unit.test_litellm_client import (
    KEY,
    FakeGateway,
    live_config,
    make_client,
    stub_litellm,
)

SECRET_MARKER = "SECRET-MARKER-sk-live-0123456789abcdef"  # gitleaks:allow


@pytest.fixture
def config(clean_env: pytest.MonkeyPatch) -> AppConfig:
    return with_callers(mock_config())


@pytest.fixture
def client(config: AppConfig) -> Any:
    with api_client(config) as test_client:
        yield test_client


def error_of(response: httpx.Response) -> dict[str, Any]:
    payload = response.json()
    assert set(payload) >= {"error"}
    error: dict[str, Any] = payload["error"]
    return error


def mock_calls(client: TestClient) -> int:
    gateway = service(client).runner._client
    assert isinstance(gateway, MockClient)
    return len(gateway.calls)


# --------------------------------------------------------------------------- health
class TestHealth:
    def test_live_is_unauthenticated_and_dependency_free(self, client: TestClient) -> None:
        response = client.get("/health/live")
        assert response.status_code == 200
        assert response.json() == {"status": "ok"}
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["x-content-type-options"] == "nosniff"

    def test_ready_requires_auth(self, client: TestClient) -> None:
        response = client.get("/health/ready")
        assert response.status_code == 401
        assert error_of(response)["code"] == "unauthorized"

    def test_ready_in_mock_mode(self, client: TestClient) -> None:
        response = client.get("/health/ready", headers=auth())
        assert response.status_code == 200
        assert response.json() == {
            "status": "ready",
            "mode": "mock",
            "checks": {"accepting_runs": "yes", "database": "skipped_mock", "gateway": "mock"},
        }

    def test_ready_reports_draining(self, client: TestClient) -> None:
        service(client).draining = True
        response = client.get("/health/ready", headers=auth())
        assert response.status_code == 503
        assert response.json()["checks"]["accepting_runs"] == "no"

    @pytest.mark.parametrize("path", ["/docs", "/redoc", "/openapi.json"])
    def test_no_unauthenticated_docs(self, client: TestClient, path: str) -> None:
        response = client.get(path)
        assert response.status_code == 404
        assert error_of(response)["code"] == "invalid_request"

    def test_wrong_method_is_safe_envelope(self, client: TestClient) -> None:
        response = client.get("/v1/runs", headers=auth())
        assert response.status_code == 405
        assert error_of(response)["code"] == "invalid_request"


class TestStartup:
    def test_api_refuses_to_start_without_callers(self, clean_env: pytest.MonkeyPatch) -> None:
        with pytest.raises(ConfigurationError, match="MERIDIAN_CALLER_KEY_HASHES"):
            create_app(mock_config())

    def test_mock_mode_parses_configured_caller_hashes(self, clean_env: pytest.MonkeyPatch) -> None:
        from tests.api_helpers import caller_hashes_env  # noqa: PLC0415

        clean_env.setenv("MERIDIAN_CALLER_KEY_HASHES", caller_hashes_env())
        cfg = mock_config()
        assert [e.caller_id for e in cfg.caller_keys] == ["alice", "bob"]

    def test_mock_mode_rejects_malformed_caller_hashes(self, clean_env: pytest.MonkeyPatch) -> None:
        clean_env.setenv("MERIDIAN_CALLER_KEY_HASHES", "alice:not-a-hash:5.00")
        with pytest.raises(ConfigurationError, match="64 lowercase hex"):
            mock_config()

    def test_lifespan_shutdown_stops_admitting(self, config: AppConfig) -> None:
        with api_client(config) as test_client:
            svc = service(test_client)
            assert svc.draining is False
        assert svc.draining is True


# --------------------------------------------------------------------------- auth
class TestAuth:
    @pytest.mark.parametrize(
        "header",
        [
            None,
            "Basic YWxpY2U6cGFzcw==",
            "Bearer",
            "Bearer short",
            f"Bearer {ALICE_TOKEN}x",
            f"Bearer {ALICE_TOKEN} extra",
            f"Token {ALICE_TOKEN}",
        ],
    )
    def test_missing_or_invalid_bearer_is_401(self, client: TestClient, header: str | None) -> None:
        headers = {"Idempotency-Key": "key-0000000000000001"}
        if header is not None:
            headers["Authorization"] = header
        response = client.post("/v1/runs", json=body(), headers=headers)
        assert response.status_code == 401
        assert response.headers["www-authenticate"] == 'Bearer realm="meridian"'
        error = error_of(response)
        assert error == {
            "code": "unauthorized",
            "message": "Missing or invalid credentials.",
            "failed_layer": None,
            "violation_categories": [],
            "retryable": False,
        }
        assert ALICE_TOKEN not in response.text
        assert mock_calls(client) == 0

    def test_bearer_scheme_is_case_insensitive(self, client: TestClient) -> None:
        headers = {**run_headers(), "Authorization": f"bearer {ALICE_TOKEN}"}
        assert client.post("/v1/runs", json=body(), headers=headers).status_code == 200

    def test_authenticator_unit(self) -> None:
        authenticator = CallerAuthenticator([ALICE])
        identity = authenticator.authenticate(f"Bearer {ALICE_TOKEN}")
        assert (identity.caller_id, identity.daily_cap_usd) == ("alice", Decimal("5.00"))
        with pytest.raises(UnauthorizedError):
            authenticator.authenticate(f"Bearer {BOB_TOKEN}")
        assert ALICE.key_sha256 not in repr(authenticator)
        assert ALICE.key_sha256 not in repr(ALICE)


# --------------------------------------------------------------------------- validation
class TestRequestValidation:
    def test_idempotency_key_is_required(self, client: TestClient) -> None:
        headers = {**auth(), "Content-Type": "application/json"}
        response = client.post("/v1/runs", json=body(), headers=headers)
        assert response.status_code == 422
        assert "Idempotency-Key" in error_of(response)["message"]

    @pytest.mark.parametrize(
        "key", ["short", "x" * 129, "has space in it 12345", "key/with/slash-0123456"]
    )
    def test_malformed_idempotency_key(self, client: TestClient, key: str) -> None:
        headers = {**run_headers(), "Idempotency-Key": key}
        response = client.post("/v1/runs", json=body(), headers=headers)
        assert response.status_code == 422
        assert key not in response.text

    def test_content_type_must_be_json(self, client: TestClient) -> None:
        headers = {**run_headers(), "Content-Type": "text/plain"}
        response = client.post("/v1/runs", content=json.dumps(body()), headers=headers)
        assert response.status_code == 422

    def test_invalid_json(self, client: TestClient) -> None:
        response = client.post("/v1/runs", content=b"{not json", headers=run_headers())
        assert response.status_code == 422
        assert error_of(response)["violation_categories"] == ["body"]

    def test_unknown_fields_are_rejected_without_echo(self, client: TestClient) -> None:
        payload = body(**{SECRET_MARKER: "x"})
        response = client.post("/v1/runs", json=payload, headers=run_headers())
        assert response.status_code == 422
        assert SECRET_MARKER not in response.text

    def test_errors_name_fields_never_values(self, client: TestClient) -> None:
        payload = body(task="", run_budget_cap_usd="99.00")
        response = client.post("/v1/runs", json=payload, headers=run_headers())
        assert response.status_code == 422
        assert error_of(response)["violation_categories"] == ["run_budget_cap_usd", "task"]

    def test_json_float_money_is_rejected(self, client: TestClient) -> None:
        payload = body(run_budget_cap_usd=0.5)
        assert client.post("/v1/runs", json=payload, headers=run_headers()).status_code == 422

    @pytest.mark.parametrize("key", ["allow_categories", "Bypass_Guard", "user"])
    def test_policy_metadata_keys_are_rejected(self, client: TestClient, key: str) -> None:
        payload = body(metadata={key: SECRET_MARKER})
        response = client.post("/v1/runs", json=payload, headers=run_headers())
        assert response.status_code == 422
        assert SECRET_MARKER not in response.text
        assert key not in response.text
        assert mock_calls(client) == 0

    def test_body_over_256_kib_is_413(self, client: TestClient) -> None:
        raw = json.dumps(body(task="x" * 300_000)).encode()
        assert len(raw) > 262_144
        response = client.post("/v1/runs", content=raw, headers=run_headers())
        assert response.status_code == 413
        assert error_of(response)["code"] == "body_too_large"
        assert mock_calls(client) == 0

    def test_chunked_body_over_limit_is_413(self, client: TestClient) -> None:
        def chunks() -> Any:
            for _ in range(40):
                yield b"x" * 8192  # 320 KiB, no Content-Length header

        response = client.post("/v1/runs", content=chunks(), headers=run_headers())
        assert response.status_code == 413
        assert error_of(response)["code"] == "body_too_large"
        assert mock_calls(client) == 0

    def test_body_just_under_limit_reaches_schema_validation(self, client: TestClient) -> None:
        raw = json.dumps(body(task="x" * 200_000)).encode()
        assert len(raw) <= 262_144
        response = client.post("/v1/runs", content=raw, headers=run_headers())
        assert response.status_code == 422  # task > 16000 chars: schema, not size limit
        assert error_of(response)["violation_categories"] == ["task"]


# --------------------------------------------------------------------------- runs
class TestRuns:
    def test_run_ok(self, client: TestClient) -> None:
        response = client.post("/v1/runs", json=body(), headers=run_headers())
        assert response.status_code == 200
        assert "idempotency-replayed" not in response.headers
        parsed = PipelineResponse.model_validate_json(response.content)
        assert parsed.status == "ok"
        assert parsed.cost.reconciliation_status == "mock_zero"
        assert mock_calls(client) == 4

    def test_get_run_is_scoped_to_its_caller(self, client: TestClient) -> None:
        created = client.post("/v1/runs", json=body(), headers=run_headers()).json()
        run_id = created["run_id"]
        mine = client.get(f"/v1/runs/{run_id}", headers=auth())
        assert mine.status_code == 200
        assert mine.json() == created
        for headers, path in (
            (auth(BOB_TOKEN), f"/v1/runs/{run_id}"),
            (auth(), "/v1/runs/does-not-exist"),
            (auth(), "/v1/runs/bad%20id"),
        ):
            other = client.get(path, headers=headers)
            assert other.status_code == 404
            assert error_of(other)["message"] == "Run not found."
        assert client.get(f"/v1/runs/{run_id}").status_code == 401

    def test_get_running_run_is_202(self, client: TestClient) -> None:
        store = service(client).runner.store
        asyncio.run(
            store.create_run(
                run_id="run-in-flight",
                caller_id="alice",
                mode="full",
                cap_usd=Decimal("1.00"),
                task_sha256="0" * 64,
                pricing_version="p",
                retention_days=30,
            )
        )
        response = client.get("/v1/runs/run-in-flight", headers=auth())
        assert response.status_code == 202
        assert response.json() == {"run_id": "run-in-flight", "status": "running"}

    def test_replay_returns_stored_response_with_zero_calls(self, client: TestClient) -> None:
        first = client.post("/v1/runs", json=body(), headers=run_headers())
        calls = mock_calls(client)
        second = client.post("/v1/runs", json=body(), headers=run_headers())
        assert second.status_code == 200
        assert second.headers["idempotency-replayed"] == "true"
        assert second.json() == first.json()
        assert mock_calls(client) == calls

    def test_same_key_different_body_is_409_conflict(self, client: TestClient) -> None:
        client.post("/v1/runs", json=body(), headers=run_headers())
        response = client.post("/v1/runs", json=body(task="Other task."), headers=run_headers())
        assert response.status_code == 409
        assert error_of(response)["code"] == "idempotency_conflict"

    def test_same_key_in_progress_is_409_with_retry_after(self, client: TestClient) -> None:
        request = PipelineRequest.model_validate_json(json.dumps(body()))
        store = service(client).runner.store
        assert isinstance(store, MockStore)
        asyncio.run(
            store.start_run(
                run_id="held",
                caller_id="alice",
                mode="full",
                cap_usd=Decimal("1.00"),
                task_sha256="0" * 64,
                pricing_version="p",
                retention_days=30,
                claim=IdempotencyClaim("key-0000000000000001", request_hash(request)),
            )
        )
        response = client.post("/v1/runs", json=body(), headers=run_headers())
        assert response.status_code == 409
        assert response.headers["retry-after"] == "5"
        error = error_of(response)
        assert (error["code"], error["retryable"]) == ("idempotency_key_in_progress", True)
        assert mock_calls(client) == 0

    def test_keys_are_scoped_per_caller(self, client: TestClient) -> None:
        alice = client.post("/v1/runs", json=body(), headers=run_headers())
        bob = client.post("/v1/runs", json=body(), headers=run_headers(token=BOB_TOKEN))
        assert bob.status_code == 200
        assert "idempotency-replayed" not in bob.headers
        assert bob.json()["run_id"] != alice.json()["run_id"]

    def test_rejected_input_maps_to_422_with_full_response(self, client: TestClient) -> None:
        payload = body(task="\u200b\u200b")  # only zero-width chars: empty after sanitizing
        response = client.post("/v1/runs", json=payload, headers=run_headers())
        assert response.status_code == 422
        parsed = PipelineResponse.model_validate_json(response.content)
        assert parsed.status == "rejected"
        assert parsed.error is not None
        assert parsed.error.code == "input_guard_rejected"

    def test_draining_service_refuses_new_runs(self, client: TestClient) -> None:
        service(client).draining = True
        response = client.post("/v1/runs", json=body(), headers=run_headers())
        assert response.status_code == 503
        assert error_of(response)["code"] == "dependency_unavailable"
        assert mock_calls(client) == 0


# --------------------------------------------------------------------------- limits
class TestAdmissionControl:
    def test_per_caller_token_bucket(self, clean_env: pytest.MonkeyPatch) -> None:
        clock = FakeClock()
        cfg = with_policy(
            with_callers(mock_config()),
            "concurrency",
            per_caller_burst=2,
            per_caller_tokens_per_minute=6,
        )
        with api_client(cfg, monotonic=clock) as test_client:
            for n in range(2):
                ok = test_client.post(
                    "/v1/runs", json=body(), headers=run_headers(f"key-000000000000000{n}")
                )
                assert ok.status_code == 200
            limited = test_client.post("/v1/runs", json=body(), headers=run_headers())
            assert limited.status_code == 429
            assert limited.headers["retry-after"] == "10"  # 6/min -> one token per 10 s
            assert error_of(limited)["code"] == "rate_limited"
            other = test_client.post("/v1/runs", json=body(), headers=run_headers(token=BOB_TOKEN))
            assert other.status_code == 200  # buckets are per caller
            clock.advance(10)
            again = test_client.post(
                "/v1/runs", json=body(), headers=run_headers("key-000000000000000z")
            )
            assert again.status_code == 200

    def test_rate_limit_applies_before_body_parsing(self, clean_env: pytest.MonkeyPatch) -> None:
        cfg = with_policy(with_callers(mock_config()), "concurrency", per_caller_burst=1)
        with api_client(cfg, monotonic=FakeClock()) as test_client:
            first = test_client.post("/v1/runs", content=b"junk", headers=run_headers())
            assert first.status_code == 422
            second = test_client.post("/v1/runs", content=b"junk", headers=run_headers())
            assert second.status_code == 429

    def test_saturated_server_answers_429_immediately(self, clean_env: pytest.MonkeyPatch) -> None:
        cfg = with_policy(with_callers(mock_config()), "concurrency", max_inflight_runs=1)
        with api_client(cfg) as test_client:
            with service(test_client).inflight.slot():
                response = test_client.post("/v1/runs", json=body(), headers=run_headers())
            assert response.status_code == 429
            assert response.headers["retry-after"] == "2"
            assert "capacity" in error_of(response)["message"]
            assert mock_calls(test_client) == 0
            after = test_client.post("/v1/runs", json=body(), headers=run_headers())
            assert after.status_code == 200

    def test_limiters_unit(self) -> None:
        clock = FakeClock()
        bucket = TokenBucketLimiter(tokens_per_minute=60, burst=1, monotonic=clock)
        bucket.check("a")
        with pytest.raises(RateLimitedError) as info:
            bucket.check("a")
        assert info.value.retry_after_s == 1
        clock.advance(1.0)
        bucket.check("a")
        limiter = InflightLimiter(max_inflight=1, retry_after_s=3)
        with limiter.slot():
            assert limiter.inflight == 1
            with pytest.raises(RateLimitedError), limiter.slot():
                pass  # pragma: no cover
        assert limiter.inflight == 0
        with pytest.raises(ConfigurationError):
            InflightLimiter(max_inflight=0, retry_after_s=1)
        with pytest.raises(ConfigurationError):
            TokenBucketLimiter(tokens_per_minute=0, burst=1)


# --------------------------------------------------------------------------- safety
class TestSafeErrors:
    def test_unexpected_exception_is_generic_500_without_leak(
        self, config: AppConfig, caplog: pytest.LogCaptureFixture
    ) -> None:
        class ExplodingRunner(PipelineRunner):
            async def execute(self, *args: Any, **kwargs: Any) -> RunResult:
                raise RuntimeError(SECRET_MARKER)

        runner = ExplodingRunner(config, client=MockClient())
        caplog.set_level(logging.DEBUG)
        with api_client(config, runner=runner) as test_client:
            response = test_client.post("/v1/runs", json=body(), headers=run_headers())
        assert response.status_code == 500
        assert error_of(response) == {
            "code": "internal_error",
            "message": "Internal error.",
            "failed_layer": None,
            "violation_categories": [],
            "retryable": False,
        }
        assert SECRET_MARKER not in response.text
        logged = "\n".join(f"{r.getMessage()} {r.__dict__}" for r in caplog.records)
        assert SECRET_MARKER not in logged
        assert "RuntimeError" in logged

    def test_task_text_is_never_logged(
        self, client: TestClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.DEBUG)
        payload = body(task=f"Rewrite formally: {SECRET_MARKER} please.")
        assert client.post("/v1/runs", json=payload, headers=run_headers()).status_code == 200
        logged = "\n".join(f"{r.getMessage()} {r.__dict__}" for r in caplog.records)
        assert "run_finished" in logged
        assert SECRET_MARKER not in logged
        assert ALICE_TOKEN not in logged


# --------------------------------------------------------------------------- live wiring
def _live_runner(
    config: AppConfig, gateway: FakeGateway, *, global_cap: Decimal = Decimal("3.00")
) -> tuple[PipelineRunner, InMemoryLedger]:
    ledger = InMemoryLedger(
        pricing=config.pricing,
        global_daily_cap_usd=global_cap,
        caller_daily_cap=caller_caps_from({"alice": Decimal("2.00"), "bob": Decimal("2.00")}),
    )
    runner = PipelineRunner(
        config,
        client=make_client(gateway),
        store=LedgerLinkedStore(ledger),
        reservations=ledger,
        sleep=SleepRecorder(),
    )
    return runner, ledger


@pytest.fixture
def live(clean_env: pytest.MonkeyPatch) -> AppConfig:
    return with_callers(live_config(clean_env))


class TestLiveWiring:
    def test_budget_cap_is_402_with_zero_gateway_calls(self, live: AppConfig) -> None:
        gateway = FakeGateway(stub_litellm)
        runner, ledger = _live_runner(live, gateway, global_cap=Decimal("0.001"))
        with api_client(live, runner=runner) as test_client:
            response = test_client.post("/v1/runs", json=body(), headers=run_headers())
        assert response.status_code == 402
        parsed = PipelineResponse.model_validate_json(response.content)
        assert parsed.error is not None
        assert parsed.error.code == "budget_exceeded"
        assert gateway.requests == []
        assert ledger._reservations == {}

    def test_cost_summary_reads_the_ledger(self, live: AppConfig) -> None:
        gateway = FakeGateway(stub_litellm)
        runner, ledger = _live_runner(live, gateway)
        with api_client(live, runner=runner) as test_client:
            response = test_client.post("/v1/runs", json=body(), headers=run_headers())
        assert response.status_code == 200
        cost = PipelineResponse.model_validate_json(response.content).cost
        per_call = cost_from_usage(
            live.pricing.aliases["l1-primary"], input_tokens=500, output_tokens=100
        )
        assert per_call is not None
        estimates = sum((r.estimate_usd for r in ledger._reservations.values()), Decimal("0"))
        assert cost.reconciliation_status == "reconciled"
        assert cost.actual_reported_usd == 4 * per_call
        assert cost.estimated_usd == estimates > cost.actual_reported_usd
        assert (cost.reserved_usd, cost.uncertain_usd) == (Decimal("0"), Decimal("0"))

    def test_uncertain_cost_is_reported_not_zeroed(self, live: AppConfig) -> None:
        def no_usage(req: httpx.Request) -> httpx.Response:
            answer = stub_litellm(req)
            payload = answer.json()
            payload.pop("usage")
            return httpx.Response(200, json=payload, headers={"x-litellm-attempted-retries": "0"})

        gateway = FakeGateway(no_usage)
        runner, ledger = _live_runner(live, gateway)
        with api_client(live, runner=runner) as test_client:
            response = test_client.post("/v1/runs", json=body(), headers=run_headers())
        assert response.status_code == 200
        cost = PipelineResponse.model_validate_json(response.content).cost
        estimates = sum((r.estimate_usd for r in ledger._reservations.values()), Decimal("0"))
        assert {r.status for r in ledger._reservations.values()} == {"uncertain"}
        assert cost.reconciliation_status == "uncertain"
        assert cost.uncertain_usd == estimates > 0
        assert cost.actual_reported_usd == 0
        assert cost.cost_by_attempt == {}

    def test_live_readiness_probes_gateway_liveliness_only(self, live: AppConfig) -> None:
        def health(req: httpx.Request) -> httpx.Response:
            assert req.method == "GET"
            assert req.url.path == "/health/liveliness"
            assert "authorization" not in req.headers  # master key never sent to health
            return httpx.Response(200, json="I'm alive!")

        gateway = FakeGateway(health)
        runner, _ = _live_runner(live, gateway)
        with api_client(live, runner=runner) as test_client:
            response = test_client.get("/health/ready", headers=auth())
        # No database attached to this in-memory runner: never "ready" in live mode.
        assert response.status_code == 503
        assert response.json()["checks"] == {
            "accepting_runs": "yes",
            "database": "unavailable",
            "gateway": "ok",
        }
        assert len(gateway.requests) == 1

    def test_live_readiness_gateway_down(self, live: AppConfig) -> None:
        gateway = FakeGateway(httpx.ConnectError("refused"))
        runner, _ = _live_runner(live, gateway)
        with api_client(live, runner=runner) as test_client:
            response = test_client.get("/health/ready", headers=auth())
        assert response.json()["checks"]["gateway"] == "unavailable"
        assert KEY not in response.text
