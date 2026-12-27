"""Offline unit tests for validation and error-guard branches in config and postgres_store."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pytest
from pydantic import ValidationError

from meridian.config import (
    AliasPricing,
    AutoSkipPolicy,
    DeadlineConfig,
    TierConfig,
    _read_yaml,
    _validate_yaml,
    parse_caller_key_hashes,
)
from meridian.errors import ConfigurationError, InternalError, PersistenceFailedError
from meridian.persistence import postgres_store as ps_mod
from meridian.persistence.postgres_store import _check_new_run, _db_errors, _NewRun, _rejected_row


# --------------------------------------------------------------------------- config.py
def test_parse_caller_key_hashes_non_decimal() -> None:
    bad_hash = "a" * 64
    with pytest.raises(ConfigurationError, match="cap is not a decimal"):
        parse_caller_key_hashes(f"caller1:{bad_hash}:notanumber")


def test_tier_config_attempt_bounds_validators() -> None:
    with pytest.raises(ValidationError, match="duplicate alias in tier"):
        TierConfig(
            attempt_timeout_s=10,
            aliases=["l1-primary", "l1-primary"],
            max_attempts_per_alias=1,
            max_total_attempts=1,
            max_output_tokens=100,
        )

    with pytest.raises(ValidationError, match="max_total_attempts exceeds"):
        TierConfig(
            attempt_timeout_s=10,
            aliases=["l1-primary"],
            max_attempts_per_alias=1,
            max_total_attempts=2,
            max_output_tokens=100,
        )


def test_deadline_config_ordering_validators() -> None:
    with pytest.raises(ValidationError, match="auto_short_s must be <= full_s"):
        DeadlineConfig(
            auto_short_s=30,
            full_s=10,
            min_remaining_for_attempt_s=5,
            http_timeout_margin_s=1,
        )

    with pytest.raises(ValidationError, match="http_timeout_margin_s must be <"):
        DeadlineConfig(
            auto_short_s=10,
            full_s=30,
            min_remaining_for_attempt_s=5,
            http_timeout_margin_s=5,
        )


def test_alias_pricing_consistency_validators() -> None:
    with pytest.raises(ValidationError, match="set both input and output rates"):
        AliasPricing(
            input_usd_per_1m=Decimal("1.0"),
            output_usd_per_1m=None,
            is_free=False,
            source_url="https://example.com/pricing",
            effective_date=date(2026, 1, 1),
        )

    with pytest.raises(ValidationError, match="require source_url and effective_date"):
        AliasPricing(
            input_usd_per_1m=Decimal("1.0"),
            output_usd_per_1m=Decimal("2.0"),
            is_free=False,
            source_url=None,
            effective_date=None,
        )


def test_auto_skip_policy_invalid_regex() -> None:
    with pytest.raises(ValidationError, match="is not a valid regex"):
        AutoSkipPolicy(
            allowlist=["docs"],
            max_task_chars=100,
            disqualifiers={"bad": "[unclosed"},
        )


def test_read_and_validate_yaml_errors(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="cannot read config file"):
        _read_yaml(tmp_path / "missing.yaml")

    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text("a: [unclosed", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="is not valid YAML"):
        _read_yaml(bad_yaml)

    with pytest.raises(ConfigurationError, match="non-JSON scalar"):
        _validate_yaml(AutoSkipPolicy, {"bad": date(2026, 1, 1)}, "policy.yaml")


# --------------------------------------------------------------------------- postgres_store.py
def test_db_errors_maps_psycopg_error() -> None:
    with (
        pytest.raises(InternalError, match=r"A database operation failed\."),
        _db_errors(PersistenceFailedError, "test_op"),
    ):
        raise psycopg.ProgrammingError("secret dsn leak")


def test_check_new_run_and_rejected_row() -> None:
    bad_cap = _NewRun(
        run_id="r1",
        caller_id="c1",
        mode="full",
        cap_usd=Decimal("0"),
        task_sha256="a" * 64,
        pricing_version="v1",
        retention_days=30,
    )
    with pytest.raises(InternalError, match="positive Decimal"):
        _check_new_run(bad_cap)

    bad_ret = _NewRun(
        run_id="r1",
        caller_id="c1",
        mode="full",
        cap_usd=Decimal("1.00"),
        task_sha256="a" * 64,
        pricing_version="v1",
        retention_days=0,
    )
    with pytest.raises(InternalError, match="retention_days must be >= 1"):
        _check_new_run(bad_ret)

    err = _rejected_row("attempt")
    assert isinstance(err, InternalError)
    assert "attempt" in str(err)


@pytest.mark.anyio
async def test_complete_idempotent_unknown_key_raises() -> None:
    class _FakeCursor:
        async def fetchone(self) -> None:
            return None

    class _FakeConn:
        async def execute(self, _sql: str, _params: tuple[Any, ...] = ()) -> _FakeCursor:
            return _FakeCursor()

    class _FakeTx:
        async def __aenter__(self) -> _FakeConn:
            return _FakeConn()

        async def __aexit__(self, *_args: Any) -> None:
            return None

    class _FakeDb:
        def transaction(self, *, failure: Any, operation: str) -> _FakeTx:
            _ = (failure, operation)
            return _FakeTx()

    store = ps_mod.PostgresRunStore(db=_FakeDb())  # type: ignore[arg-type]
    with pytest.raises(InternalError, match="unknown idempotency key"):
        await store.complete_idempotent(caller_id="c1", idempotency_key="missing")
