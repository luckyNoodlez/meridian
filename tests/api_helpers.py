"""Builders for the Gate 6 HTTP API tests (zero network: in-process ASGI only)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from decimal import Decimal
from typing import Any

from fastapi.testclient import TestClient

from meridian.api.app import ApiService, create_app
from meridian.api.auth import hash_token
from meridian.config import AppConfig, CallerKeyEntry
from meridian.pipeline.runner import PipelineRunner

ALICE_TOKEN = "alice-test-token-0123456789abcdef"
BOB_TOKEN = "bob-test-token-fedcba9876543210"
ALICE = CallerKeyEntry("alice", hash_token(ALICE_TOKEN), Decimal("5.00"))
BOB = CallerKeyEntry("bob", hash_token(BOB_TOKEN), Decimal("5.00"))
TASK = "Rewrite formally: hey team, meeting moved to 3."


def caller_hashes_env() -> str:
    """MERIDIAN_CALLER_KEY_HASHES value for ALICE and BOB (hashes only)."""
    return ",".join(f"{e.caller_id}:{e.key_sha256}:{e.daily_cap_usd}" for e in (ALICE, BOB))


def with_callers(config: AppConfig) -> AppConfig:
    return dataclasses.replace(config, caller_keys=(ALICE, BOB))


def with_policy(config: AppConfig, section: str, **updates: Any) -> AppConfig:
    """Copy ``config`` with one policy.yaml section updated (validated again)."""
    data = config.policy.model_dump(mode="json")
    data[section] = {**data[section], **updates}
    policy = type(config.policy).model_validate_json(json.dumps(data))
    return dataclasses.replace(config, policy=policy)


def auth(token: str = ALICE_TOKEN) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def run_headers(key: str = "key-0000000000000001", token: str = ALICE_TOKEN) -> dict[str, str]:
    return {**auth(token), "Idempotency-Key": key, "Content-Type": "application/json"}


def body(task: str = TASK, **extra: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "task": task,
        "mode": "full",
        "caller_task_category": "text_rewrite",
        "run_budget_cap_usd": "1.00",
    }
    payload.update(extra)
    return payload


@contextmanager
def api_client(
    config: AppConfig, *, runner: PipelineRunner | None = None, **kwargs: Any
) -> Iterator[TestClient]:
    """Run the app's lifespan around a TestClient (in-process: no sockets)."""
    app = create_app(config, runner=runner, **kwargs)
    backend_options: dict[str, Any] | None = (
        {"loop_factory": asyncio.SelectorEventLoop} if sys.platform == "win32" else None
    )
    with TestClient(app, raise_server_exceptions=False, backend_options=backend_options) as client:
        yield client


def service(client: TestClient) -> ApiService:
    svc = client.app.state.service  # type: ignore[attr-defined]
    assert isinstance(svc, ApiService)
    return svc
