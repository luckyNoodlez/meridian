"""Offline unit tests for live-mode branches in ``meridian.pipeline.factory``."""

from __future__ import annotations

import asyncio
import dataclasses
from decimal import Decimal
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

import meridian.persistence.postgres_store as pg_mod
import meridian.pipeline.factory as factory_mod
from meridian.config import CallerKeyEntry
from meridian.errors import ConfigurationError
from meridian.execution.client import AsyncGatewayClient, GatewayRequest, GatewayResponse
from meridian.pipeline.factory import open_pipeline_runner
from tests.unit.test_litellm_client import live_config


class _FakeDatabase:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _FakeGatewayClient(AsyncGatewayClient):
    def __init__(self) -> None:
        self.closed = False

    async def complete(self, request: GatewayRequest) -> GatewayResponse:
        raise AssertionError("complete should not be called")

    async def aclose(self) -> None:
        self.closed = True


class _FakeRunStore:
    def __init__(self, database: Any) -> None:
        self.database = database


class _FakeLedger:
    def __init__(
        self,
        database: Any,
        *,
        pricing: Any,
        global_daily_cap_usd: Decimal,
        caller_daily_cap: Any,
    ) -> None:
        self.database = database
        self.pricing = pricing
        self.global_daily_cap_usd = global_daily_cap_usd
        self.caller_daily_cap = caller_daily_cap


def _live_cfg(clean_env: pytest.MonkeyPatch, *, with_db_url: bool = True) -> Any:
    entry = CallerKeyEntry(caller_id="alice", key_sha256="a" * 64, daily_cap_usd=Decimal("1.50"))
    cfg = dataclasses.replace(live_config(clean_env), caller_keys=(entry,))
    dsn = SecretStr("postgresql://meridian:pw@127.0.0.1:5432/meridian") if with_db_url else None
    settings = cfg.settings.model_copy(update={"database_url": dsn})
    return dataclasses.replace(cfg, settings=settings)


def test_live_mode_requires_database_url_when_no_pool_passed(
    clean_env: pytest.MonkeyPatch,
) -> None:
    cfg = _live_cfg(clean_env, with_db_url=False)

    async def go() -> None:
        async with open_pipeline_runner(cfg):
            pass  # pragma: no cover

    with pytest.raises(ConfigurationError, match="DATABASE_URL"):
        asyncio.run(go())


def test_live_mode_opens_and_closes_owned_database_and_client(
    clean_env: pytest.MonkeyPatch, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _live_cfg(clean_env)
    opened_dsn: list[str] = []
    fake_db = _FakeDatabase()
    fake_client = _FakeGatewayClient()
    captured_ledger: list[_FakeLedger] = []

    async def fake_open(dsn: str) -> _FakeDatabase:
        opened_dsn.append(dsn)
        return fake_db

    def fake_build(_settings: Any, *, transport: httpx.AsyncBaseTransport | None = None) -> Any:
        assert transport is None
        return fake_client

    def fake_ledger(*args: Any, **kwargs: Any) -> _FakeLedger:
        instance = _FakeLedger(*args, **kwargs)
        captured_ledger.append(instance)
        return instance

    monkeypatch.setattr(pg_mod.PostgresDatabase, "open", fake_open)
    monkeypatch.setattr(pg_mod, "PostgresLedger", fake_ledger)
    monkeypatch.setattr(pg_mod, "PostgresRunStore", _FakeRunStore)
    monkeypatch.setattr(factory_mod, "build_gateway_client", fake_build)

    async def go() -> None:
        async with open_pipeline_runner(cfg) as runner:
            assert isinstance(runner.store, _FakeRunStore)
            assert runner.store.database is fake_db
            assert not fake_db.closed
            assert not fake_client.closed

    asyncio.run(go())
    assert len(opened_dsn) == 1
    assert fake_client.closed
    assert fake_db.closed
    assert len(captured_ledger) == 1
    assert captured_ledger[0].database is fake_db
    assert captured_ledger[0].global_daily_cap_usd == cfg.policy.budgets.global_daily_cap_usd
    assert captured_ledger[0].pricing is cfg.pricing


def test_live_mode_borrowed_database_is_not_closed_on_error(
    clean_env: pytest.MonkeyPatch, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _live_cfg(clean_env, with_db_url=False)
    borrowed_db = _FakeDatabase()
    fake_client = _FakeGatewayClient()
    transport = httpx.MockTransport(lambda _req: httpx.Response(200))

    async def fail_if_called(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("PostgresDatabase.open must not run when database is borrowed")

    def fake_build(_settings: Any, *, transport: httpx.AsyncBaseTransport | None = None) -> Any:
        assert transport is not None
        return fake_client

    monkeypatch.setattr(pg_mod.PostgresDatabase, "open", fail_if_called)
    monkeypatch.setattr(pg_mod, "PostgresLedger", _FakeLedger)
    monkeypatch.setattr(pg_mod, "PostgresRunStore", _FakeRunStore)
    monkeypatch.setattr(factory_mod, "build_gateway_client", fake_build)

    async def go() -> None:
        async with open_pipeline_runner(
            cfg,
            transport=transport,
            database=borrowed_db,  # type: ignore[arg-type]
        ):
            raise RuntimeError("caller boom")

    with pytest.raises(RuntimeError, match="caller boom"):
        asyncio.run(go())
    assert fake_client.closed
    assert not borrowed_db.closed
