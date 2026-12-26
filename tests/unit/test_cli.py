"""Offline unit tests for uncovered branches in ``meridian.cli``."""

from __future__ import annotations

import argparse
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

import meridian.persistence.migrate as migrate_mod
import meridian.persistence.postgres_store as pg_mod
import meridian.pipeline.factory as factory_mod
from meridian.budgets.reservations import ReapResult, ReservationRecord
from meridian.cli import (
    EXIT_CONFIG,
    EXIT_DATABASE,
    EXIT_INVALID_REQUEST,
    EXIT_OK,
    EXIT_RUN_FAILED,
    EXIT_USAGE,
    _decimal_arg,
    _positive_int,
    _ttl_arg,
    main,
)
from meridian.errors import ConfigurationError, DependencyUnavailableError
from meridian.persistence.migrate import MigrationReport
from meridian.schemas.common import CostSummary
from meridian.schemas.responses import ErrorEnvelope, Lineage, PipelineResponse

_LIVE_DSN = "postgresql://meridian:pw@127.0.0.1:5432/meridian"


class _FakeDb:
    """Async context manager stand-in for ``PostgresDatabase``."""

    async def __aenter__(self) -> _FakeDb:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None


def _reservation(
    *,
    status: str = "uncertain",
    estimate: Decimal = Decimal("0.01000000"),
    actual: Decimal | None = None,
    reason: str | None = "timeout",
) -> ReservationRecord:
    return ReservationRecord(
        reservation_id="res-1",
        run_id="run-1",
        attempt_id="att-1",
        caller_id="alice",
        budget_date=datetime(2026, 12, 26, tzinfo=UTC).date(),
        tier="l1",
        alias="l1-primary",
        estimate_usd=estimate,
        actual_usd=actual,
        status=status,  # type: ignore[arg-type]
        reason=reason,
        created_at=datetime(2026, 12, 26, 11, 59, tzinfo=UTC),
        updated_at=datetime(2026, 12, 26, 12, 0, tzinfo=UTC),
    )


def _set_live_db(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MOCK_LLM", "false")
    monkeypatch.setenv("DATABASE_URL", _LIVE_DSN)


def _patch_open(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_open(*_args: Any, **_kwargs: Any) -> _FakeDb:
        return _FakeDb()

    monkeypatch.setattr(pg_mod.PostgresDatabase, "open", fake_open)


# ------------------------------------------------------------------ arg parsers
@pytest.mark.parametrize("bad", ["abc", "NaN", "Infinity", "-Infinity"])
def test_decimal_arg_rejects_invalid_or_non_finite(bad: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        _decimal_arg(bad)


@pytest.mark.parametrize("bad", ["xyz", "0", "-3"])
def test_positive_int_rejects_non_int_or_non_positive(bad: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        _positive_int(bad)


def test_ttl_arg_enforces_floor_and_accepts_valid() -> None:
    with pytest.raises(argparse.ArgumentTypeError, match=">= 120"):
        _ttl_arg("119")
    assert _ttl_arg("120") == 120


# ----------------------------------------------------------------- _database_url
def test_database_url_reports_invalid_settings(
    clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    clean_env.setenv("MOCK_LLM", "not-a-bool")
    assert main(["migrate"]) == EXIT_CONFIG
    assert "invalid environment settings" in capsys.readouterr().err


# --------------------------------------------------------------------- _cmd_run
def test_run_returns_config_error_for_unconfigured_live_caller(
    clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    clean_env.setenv("MOCK_LLM", "false")
    assert main(["run", "--task", "hello", "--caller-id", "unknown"]) == EXIT_CONFIG
    assert "config error:" in capsys.readouterr().err


class _RaisingCtx:
    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    async def __aenter__(self) -> Any:
        raise self._exc

    async def __aexit__(self, *_: object) -> None:
        return None


def test_run_maps_configuration_error_from_factory(
    clean_env: pytest.MonkeyPatch,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def boom(*_args: Any, **_kwargs: Any) -> _RaisingCtx:
        return _RaisingCtx(ConfigurationError("bad factory config"))

    monkeypatch.setattr(factory_mod, "open_pipeline_runner", boom)
    assert main(["run", "--task", "hello"]) == EXIT_CONFIG
    assert "bad factory config" in capsys.readouterr().err


def test_run_maps_meridian_error_to_exit_database(
    clean_env: pytest.MonkeyPatch,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def down(*_args: Any, **_kwargs: Any) -> _RaisingCtx:
        return _RaisingCtx(DependencyUnavailableError(failed_layer="persistence"))

    monkeypatch.setattr(factory_mod, "open_pipeline_runner", down)
    assert main(["run", "--task", "hello"]) == EXIT_DATABASE
    assert "database error:" in capsys.readouterr().err


def test_run_returns_exit_run_failed_on_failed_response(
    clean_env: pytest.MonkeyPatch,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    failed = PipelineResponse(
        run_id="r1",
        mode="full",
        status="failed",
        final_output=None,
        lineage=Lineage(
            layers_executed=["l1"],
            final_producer="none",
            repair_count=0,
            routing_reason="test",
        ),
        cost=CostSummary.zero("mock_zero"),
        error=ErrorEnvelope(code="tier_exhausted", message="down"),
    )

    class _FakeRunner:
        async def run(self, *_args: Any, **_kwargs: Any) -> PipelineResponse:
            return failed

    @asynccontextmanager
    async def fake_open(*_args: Any, **_kwargs: Any) -> Any:
        yield _FakeRunner()

    monkeypatch.setattr(factory_mod, "open_pipeline_runner", fake_open)
    assert main(["run", "--task", "hello"]) == EXIT_RUN_FAILED
    assert '"status": "failed"' in capsys.readouterr().out


# ----------------------------------------------------------------- _cmd_migrate
def test_migrate_outputs_dry_run_applied_up_to_date_and_error(
    clean_env: pytest.MonkeyPatch,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _set_live_db(clean_env)
    _patch_open(monkeypatch)

    reports = iter(
        [
            MigrationReport(applied=(), already_applied=("0001.sql",), pending=("0002.sql",)),
            MigrationReport(applied=("0002.sql",), already_applied=("0001.sql",)),
            MigrationReport(applied=(), already_applied=("0001.sql", "0002.sql")),
        ]
    )

    async def fake_migrate(*_args: Any, **_kwargs: Any) -> MigrationReport:
        return next(reports)

    monkeypatch.setattr(migrate_mod, "migrate", fake_migrate)

    assert main(["migrate", "--dry-run"]) == EXIT_OK
    out = capsys.readouterr().out
    assert "pending: 0002.sql" in out
    assert "already_applied: 0001.sql" in out

    assert main(["migrate"]) == EXIT_OK
    assert "applied: 0002.sql" in capsys.readouterr().out

    assert main(["migrate"]) == EXIT_OK
    assert "up to date (2 migration(s) applied)" in capsys.readouterr().out

    async def db_down(*_args: Any, **_kwargs: Any) -> MigrationReport:
        raise DependencyUnavailableError(failed_layer="persistence")

    monkeypatch.setattr(migrate_mod, "migrate", db_down)
    assert main(["migrate"]) == EXIT_DATABASE
    assert "database error:" in capsys.readouterr().err


# -------------------------------------------------------------------- _cmd_reap
def test_reap_outputs_dry_run_uncertain_note_and_error(
    clean_env: pytest.MonkeyPatch,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _set_live_db(clean_env)
    _patch_open(monkeypatch)

    async def fake_count(*_args: Any, **_kwargs: Any) -> dict[str, int]:
        return {"reserved": 2, "executing": 1}

    async def fake_reap(*_args: Any, **_kwargs: Any) -> ReapResult:
        return ReapResult(released_unexecuted=2, uncertain=1, skipped=3)

    monkeypatch.setattr(pg_mod, "count_stale_reservations", fake_count)
    monkeypatch.setattr(pg_mod, "reap_stale_reservations", fake_reap)

    assert main(["reap-reservations", "--dry-run"]) == EXIT_OK
    assert "reserved=2 executing=1" in capsys.readouterr().out

    assert main(["reap-reservations"]) == EXIT_OK
    captured = capsys.readouterr()
    assert "released_unexecuted=2 uncertain=1 skipped=3" in captured.out
    assert "never refunded" in captured.err

    async def fake_reap_clean(*_args: Any, **_kwargs: Any) -> ReapResult:
        return ReapResult(released_unexecuted=1, uncertain=0, skipped=0)

    monkeypatch.setattr(pg_mod, "reap_stale_reservations", fake_reap_clean)
    assert main(["reap-reservations"]) == EXIT_OK
    clean_captured = capsys.readouterr()
    assert "released_unexecuted=1 uncertain=0 skipped=0" in clean_captured.out
    assert clean_captured.err == ""

    async def db_down(*_args: Any, **_kwargs: Any) -> ReapResult:
        raise DependencyUnavailableError(failed_layer="persistence")

    monkeypatch.setattr(pg_mod, "reap_stale_reservations", db_down)
    assert main(["reap-reservations"]) == EXIT_DATABASE
    assert "database error:" in capsys.readouterr().err


# -------------------------------------------------------- _cmd_settle_uncertain
def test_settle_uncertain_list_missing_wrong_state_dry_run_overrun_and_error(
    clean_env: pytest.MonkeyPatch,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _set_live_db(clean_env)
    _patch_open(monkeypatch)

    async def fake_list(*_args: Any, **_kwargs: Any) -> list[ReservationRecord]:
        return [_reservation(reason=None)]

    monkeypatch.setattr(pg_mod, "list_uncertain_reservations", fake_list)
    assert main(["settle-uncertain", "--list", "--limit", "5"]) == EXIT_OK
    out = capsys.readouterr().out
    assert "uncertain reservations: 1" in out
    assert "reason=-" in out

    base = ["settle-uncertain", "--reservation-id", "res-1", "--actual-usd", "0.02", "--reason"]
    cmd = [*base, "invoice-1"]

    # Missing reservation
    async def fetch_none(*_args: Any, **_kwargs: Any) -> ReservationRecord | None:
        return None

    monkeypatch.setattr(pg_mod, "fetch_reservation", fetch_none)
    assert main(cmd) == EXIT_INVALID_REQUEST
    assert "no such reservation" in capsys.readouterr().err

    # Wrong state
    async def fetch_reconciled(*_args: Any, **_kwargs: Any) -> ReservationRecord | None:
        return _reservation(status="reconciled")

    monkeypatch.setattr(pg_mod, "fetch_reservation", fetch_reconciled)
    assert main(cmd) == EXIT_INVALID_REQUEST
    assert "not uncertain" in capsys.readouterr().err

    # Dry run
    async def fetch_uncertain(*_args: Any, **_kwargs: Any) -> ReservationRecord | None:
        return _reservation(status="uncertain", estimate=Decimal("0.01"))

    monkeypatch.setattr(pg_mod, "fetch_reservation", fetch_uncertain)
    assert main([*cmd, "--dry-run"]) == EXIT_OK
    assert "nothing changed" in capsys.readouterr().out

    # Settled with overrun note (0.02 > 0.01)
    async def fake_resolve(*_args: Any, **_kwargs: Any) -> ReservationRecord:
        return _reservation(status="reconciled", actual=Decimal("0.02"))

    monkeypatch.setattr(pg_mod, "resolve_uncertain_reservation", fake_resolve)
    assert main(cmd) == EXIT_OK
    captured = capsys.readouterr()
    assert "settled:" in captured.out
    assert "actual cost exceeds" in captured.err

    # DB failure
    async def db_down(*_args: Any, **_kwargs: Any) -> ReservationRecord | None:
        raise DependencyUnavailableError(failed_layer="persistence")

    monkeypatch.setattr(pg_mod, "fetch_reservation", db_down)
    assert main(cmd) == EXIT_DATABASE
    assert "database error:" in capsys.readouterr().err


# ------------------------------------------------------------------ eval errors
def test_eval_missing_dataset_returns_exit_config(
    clean_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "does_not_exist.jsonl"
    assert main(["eval", "--dataset", str(missing)]) == EXIT_CONFIG
    assert "evaluation failed:" in capsys.readouterr().err


def test_eval_json_format_cli_and_invalid_choice(
    clean_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(
        b'{"case_id":"one","category":"normal","split":"dev","task":"Say hello."}\n'
    )
    assert main(["eval", "--dataset", str(dataset), "--format", "json"]) == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema_version"] == "meridian-eval-v1"
    assert payload["quality_scores_fabricated"] is False
    assert [s["strategy"] for s in payload["strategies"]] == [
        "single_pass",
        "two_stage",
        "four_tier",
    ]
    with pytest.raises(SystemExit) as info:
        main(["eval", "--dataset", str(dataset), "--format", "xml"])
    assert info.value.code == EXIT_USAGE


def test_usage_error_exit_code_for_unknown_command() -> None:
    with pytest.raises(SystemExit) as info:
        main(["nonexistent"])
    assert info.value.code == EXIT_USAGE
