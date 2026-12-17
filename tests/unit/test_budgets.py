"""Gate 4 unit tests: estimates, the reservation state machine, the in-memory
ledger and run-store contracts, idempotency helpers, migration files and the
new CLI commands. Zero network: no Postgres here (see tests/integration)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Any, get_args

import pytest

from meridian.budgets.estimates import (
    USD_QUANTUM,
    UnpricedAliasError,
    cost_from_usage,
    estimate_attempt_usd,
    pricing_for,
    quantize_usd,
)
from meridian.budgets.ledger import InMemoryLedger, caller_caps_from
from meridian.budgets.reservations import (
    ALLOWED_TRANSITIONS,
    BudgetCounters,
    Delta,
    ReservationStateError,
    reaper_target,
    transition_delta,
)
from meridian.cli import EXIT_CONFIG, EXIT_USAGE, build_parser, main
from meridian.config import AppConfig, load_config
from meridian.errors import (
    ConfigurationError,
    DependencyUnavailableError,
    InternalError,
    InvalidRequestError,
)
from meridian.execution.client import MockReply
from meridian.execution.idempotency import (
    DEFAULT_IDEMPOTENCY_LEASE_S,
    IdempotencyClaim,
    canonical_json,
    request_hash,
    validate_idempotency_key,
)
from meridian.persistence.migrate import BOOTSTRAP_SQL, load_migrations
from meridian.persistence.mock_store import MockStore
from meridian.persistence.ports import IdempotencyOutcome, IdempotencyResult
from meridian.persistence.postgres_store import PostgresDatabase, run_async
from meridian.schemas.common import RequestMode, ReservationStatus
from meridian.schemas.requests import PipelineRequest
from tests.budget_helpers import (
    CALLER_CAPS,
    EST,
    GLOBAL_CAP,
    LEDGER_SCENARIOS,
    STORE_SCENARIOS,
    InMemoryHarness,
    LedgerHarness,
    MockStoreHarness,
    StoreHarness,
    scenario_id,
    synthetic_pricing,
)
from tests.pipeline_helpers import make_runner, request

Z = Decimal("0")


# --------------------------------------------------------------------------- estimates
class TestEstimates:
    def test_estimate_formula_and_ceiling(self) -> None:
        pricing = synthetic_pricing().aliases["l1-primary"]
        assert estimate_attempt_usd(pricing, est_input_tokens=1000, max_output_tokens=1000) == EST
        # 1 input token at $3/1M = 0.000003 exactly; 1 output token = 0.000015.
        assert estimate_attempt_usd(pricing, est_input_tokens=1, max_output_tokens=0) == Decimal(
            "0.00000300"
        )
        assert estimate_attempt_usd(pricing, est_input_tokens=0, max_output_tokens=0) == Z

    def test_ceiling_never_under_reserves(self) -> None:
        assert quantize_usd(Decimal("0.000000001")) == USD_QUANTUM
        assert quantize_usd(Decimal("0.123456781")) == Decimal("0.12345679")
        assert quantize_usd(Decimal("0.12345678")) == Decimal("0.12345678")

    def test_free_alias_costs_zero_and_unpriced_refuses(self) -> None:
        pricing = synthetic_pricing(free=("l1-backup",), unpriced=("l2-backup",))
        free = pricing_for(pricing, "l1-backup")
        assert estimate_attempt_usd(free, est_input_tokens=10**6, max_output_tokens=10**6) == Z
        with pytest.raises(UnpricedAliasError):
            pricing_for(pricing, "l2-backup")
        with pytest.raises(UnpricedAliasError):
            pricing_for(pricing, "l9-primary")

    @pytest.mark.parametrize("bad", [-1, True, 1.5])
    def test_token_counts_are_validated(self, bad: Any) -> None:
        pricing = synthetic_pricing().aliases["l1-primary"]
        with pytest.raises(InternalError):
            estimate_attempt_usd(pricing, est_input_tokens=bad, max_output_tokens=1)

    def test_float_never_enters_money_math(self) -> None:
        with pytest.raises(InternalError):
            quantize_usd(0.1)  # type: ignore[arg-type]
        with pytest.raises(InternalError):
            quantize_usd(Decimal("NaN"))

    def test_cost_from_usage_missing_is_none_not_zero(self) -> None:
        pricing = synthetic_pricing(free=("l1-backup",), unpriced=("l2-backup",))
        priced = pricing.aliases["l1-primary"]
        assert cost_from_usage(priced, input_tokens=1000, output_tokens=1000) == EST
        assert cost_from_usage(priced, input_tokens=None, output_tokens=10) is None
        assert cost_from_usage(priced, input_tokens=10, output_tokens=None) is None
        assert (
            cost_from_usage(pricing.aliases["l2-backup"], input_tokens=1, output_tokens=1) is None
        )
        assert cost_from_usage(None, input_tokens=1, output_tokens=1) is None
        free = pricing.aliases["l1-backup"]
        assert cost_from_usage(free, input_tokens=None, output_tokens=None) == Z


# --------------------------------------------------------------------------- state machine
class TestStateMachine:
    def test_transition_table_matches_status_literal(self) -> None:
        assert set(ALLOWED_TRANSITIONS) == set(get_args(ReservationStatus))

    def test_terminal_states(self) -> None:
        assert ALLOWED_TRANSITIONS["reconciled"] == frozenset()
        assert ALLOWED_TRANSITIONS["released_unexecuted"] == frozenset()
        assert "released_unexecuted" not in ALLOWED_TRANSITIONS["executing"]
        assert "released_unexecuted" not in ALLOWED_TRANSITIONS["uncertain"]

    def test_deltas(self) -> None:
        e, a = Decimal("0.5"), Decimal("0.2")
        assert transition_delta(None, "reserved", estimate=e) == Delta(reserved=e)
        assert transition_delta("reserved", "executing", estimate=e) == Delta()
        assert transition_delta("reserved", "released_unexecuted", estimate=e) == Delta(reserved=-e)
        assert transition_delta("executing", "reconciled", estimate=e, actual=a) == Delta(
            reserved=-e, settled=a
        )
        assert transition_delta("executing", "uncertain", estimate=e) == Delta(
            reserved=-e, uncertain=e
        )
        assert transition_delta("uncertain", "reconciled", estimate=e, actual=a) == Delta(
            settled=a, uncertain=-e
        )

    @pytest.mark.parametrize(
        ("current", "target"),
        [
            ("reserved", "uncertain"),
            ("reserved", "reconciled"),
            ("executing", "released_unexecuted"),
            ("uncertain", "released_unexecuted"),
            ("reconciled", "uncertain"),
            ("released_unexecuted", "executing"),
            (None, "executing"),
        ],
    )
    def test_forbidden_transitions(
        self, current: ReservationStatus | None, target: ReservationStatus
    ) -> None:
        with pytest.raises(ReservationStateError):
            transition_delta(current, target, estimate=Decimal("1"), actual=Decimal("1"))

    def test_reconcile_requires_decimal_actual(self) -> None:
        with pytest.raises(InternalError):
            transition_delta("executing", "reconciled", estimate=Decimal("1"))
        with pytest.raises(InternalError):
            transition_delta("executing", "reconciled", estimate=Decimal(1), actual=Decimal(-1))

    def test_reaper_targets(self) -> None:
        assert reaper_target("reserved") == "released_unexecuted"
        assert reaper_target("executing") == "uncertain"
        with pytest.raises(ReservationStateError):
            reaper_target("uncertain")

    def test_counters_admit_boundary_and_never_go_negative(self) -> None:
        row = BudgetCounters(cap_usd=Decimal("1.00"), settled_usd=Decimal("0.40"))
        assert row.admits(Decimal("0.60"))
        assert not row.admits(Decimal("0.60000001"))
        with pytest.raises(InternalError):
            row.apply(Delta(reserved=Decimal("-0.00000001")))


# --------------------------------------------------------------------------- ledger contract
@pytest.mark.parametrize("scenario", LEDGER_SCENARIOS, ids=scenario_id)
def test_in_memory_ledger_contract(scenario: Callable[[LedgerHarness], Awaitable[None]]) -> None:
    run_async(scenario(InMemoryHarness()))


@pytest.mark.parametrize("scenario", STORE_SCENARIOS, ids=scenario_id)
def test_mock_store_contract(scenario: Callable[[StoreHarness], Awaitable[None]]) -> None:
    run_async(scenario(MockStoreHarness()))


class TestInMemoryLedgerExtras:
    def test_ten_way_concurrency_admits_exactly_what_fits(self) -> None:
        harness = InMemoryHarness()

        async def scenario() -> list[Any]:
            for n in range(10):
                await harness.open_run(f"run-{n}", cap=Decimal("1.00"))
            # Caller cap 2.00 / 0.18 per reservation -> exactly 11 of 20 fit.
            return await asyncio.gather(
                *(
                    harness.ledger.reserve(
                        run_id=f"run-{n % 10}",
                        attempt_id=f"att-{n}",
                        tier="l1",
                        alias="l1-primary",
                        est_input_tokens=10_000,
                        max_output_tokens=10_000,
                    )
                    for n in range(20)
                ),
                return_exceptions=True,
            )

        results = asyncio.run(scenario())
        assert sum(isinstance(r, str) for r in results) == 11

    def test_rejects_non_positive_global_cap(self) -> None:
        with pytest.raises(InternalError):
            InMemoryLedger(
                pricing=synthetic_pricing(),
                global_daily_cap_usd=Z,
                caller_daily_cap=caller_caps_from(CALLER_CAPS),
            )

    def test_unknown_caller_has_no_cap(self) -> None:
        harness = InMemoryHarness()

        async def scenario() -> None:
            await harness.open_run("run-x", caller_id="nobody")
            with pytest.raises(InternalError):
                await harness.ledger.reserve(
                    run_id="run-x",
                    attempt_id="a",
                    tier="l1",
                    alias="l1-primary",
                    est_input_tokens=1,
                    max_output_tokens=1,
                )

        asyncio.run(scenario())


# --------------------------------------------------------------------------- runner wiring
@pytest.fixture
def config(clean_env: pytest.MonkeyPatch) -> AppConfig:
    return load_config(environ={})


class LedgerLinkedStore(MockStore):
    """MockStore that registers each new run with the in-memory ledger (the
    Postgres ledger reads the shared ``runs`` row instead)."""

    def __init__(self, ledger: InMemoryLedger) -> None:
        super().__init__()
        self.ledger = ledger

    async def start_run(
        self,
        *,
        run_id: str,
        caller_id: str,
        mode: RequestMode,
        cap_usd: Decimal,
        task_sha256: str,
        pricing_version: str,
        retention_days: int,
        claim: IdempotencyClaim | None = None,
        lease_s: float = DEFAULT_IDEMPOTENCY_LEASE_S,
    ) -> IdempotencyResult:
        result = await super().start_run(
            run_id=run_id,
            caller_id=caller_id,
            mode=mode,
            cap_usd=cap_usd,
            task_sha256=task_sha256,
            pricing_version=pricing_version,
            retention_days=retention_days,
            claim=claim,
            lease_s=lease_s,
        )
        if result.outcome is IdempotencyOutcome.NEW:
            record = await self.get_run(run_id)
            assert record is not None
            await self.ledger.open_run(
                run_id=run_id, caller_id=caller_id, cap_usd=cap_usd, budget_date=record.budget_date
            )
        return result


def _ledger(global_cap: Decimal = GLOBAL_CAP) -> InMemoryLedger:
    return InMemoryLedger(
        pricing=synthetic_pricing(),
        global_daily_cap_usd=global_cap,
        caller_daily_cap=caller_caps_from({"local-mock": Decimal("2.00")}),
    )


class TestRunnerWithLedger:
    def test_mock_run_reconciles_every_reservation_at_zero(self, config: AppConfig) -> None:
        ledger = _ledger()
        runner, client = make_runner(config, reservations=ledger, store=LedgerLinkedStore(ledger))

        async def scenario() -> None:
            # The ledger needs the run registered: mirror what the Postgres run row gives.
            result = await runner.execute(request())
            assert result.response.status == "ok"
            counters = await ledger.run_counters(result.response.run_id)
            assert counters is not None
            assert (counters[0].reserved_usd, counters[0].settled_usd) == (Z, Z)
            assert counters[0].uncertain_usd == Z

        asyncio.run(scenario())
        statuses = {r.status for r in ledger._reservations.values()}
        assert statuses == {"reconciled"}
        assert len(ledger._reservations) == len(client.calls) == 4

    def test_estimate_above_remaining_cap_is_402_with_zero_calls(self, config: AppConfig) -> None:
        ledger = _ledger(global_cap=Decimal("0.001"))
        runner, client = make_runner(config, reservations=ledger, store=LedgerLinkedStore(ledger))
        l1_max_out = config.models.tiers["l1"].max_output_tokens
        pricing = synthetic_pricing().aliases["l1-primary"]
        smallest = estimate_attempt_usd(pricing, est_input_tokens=0, max_output_tokens=l1_max_out)
        assert smallest > Decimal("0.001")  # any L1 attempt exceeds the remaining global cap

        async def scenario() -> Any:
            return await runner.execute(request())

        result = asyncio.run(scenario())
        response = result.response
        assert response.status == "failed"
        assert response.error is not None
        assert response.error.code == "budget_exceeded"
        assert client.calls == []
        assert ledger._reservations == {}

    def test_cancel_during_dispatch_marks_uncertain(self, config: AppConfig) -> None:
        ledger = _ledger()
        runner, client = make_runner(
            config,
            {"l1": [MockReply(hang=True)]},
            reservations=ledger,
            store=LedgerLinkedStore(ledger),
        )

        async def scenario() -> None:
            task = asyncio.ensure_future(runner.execute(request()))
            while not client.calls:
                await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(scenario())
        (record,) = ledger._reservations.values()
        assert (record.status, record.reason) == ("uncertain", "cancelled")
        counters = asyncio.run(ledger.run_counters(record.run_id))
        assert counters is not None
        assert counters[0].uncertain_usd == record.estimate_usd > Z


# --------------------------------------------------------------------------- idempotency
class TestIdempotencyHelpers:
    @pytest.mark.parametrize("key", ["a" * 16, "A.b_c-0123456789", "x" * 128])
    def test_valid_keys(self, key: str) -> None:
        assert validate_idempotency_key(key) == key

    @pytest.mark.parametrize("key", ["short", "x" * 129, "has space 123456", "ünïcödé-key-12345"])
    def test_invalid_keys(self, key: str) -> None:
        with pytest.raises(InvalidRequestError) as info:
            validate_idempotency_key(key)
        assert key not in info.value.safe_message

    def test_canonical_json_is_order_independent(self) -> None:
        assert canonical_json({"b": 1, "a": [1, {"d": 2, "c": "é"}]}) == canonical_json(
            {"a": [1, {"c": "é", "d": 2}], "b": 1}
        )
        assert canonical_json({"a": "é"}) == '{"a":"é"}'

    def test_request_hash_tracks_content(self) -> None:
        base = {"task": "Summarise this.", "mode": "full", "run_budget_cap_usd": "0.50"}
        a = PipelineRequest.model_validate_json(json.dumps(base))
        b = PipelineRequest.model_validate_json(json.dumps(dict(reversed(base.items()))))
        c = PipelineRequest.model_validate_json(json.dumps({**base, "task": "Summarise that."}))
        assert request_hash(a) == request_hash(b)
        assert request_hash(a) != request_hash(c)
        assert re.fullmatch(r"[a-f0-9]{64}", request_hash(a))

    def test_claim_validates_inputs(self) -> None:
        with pytest.raises(InvalidRequestError):
            IdempotencyClaim("short", "a" * 64)
        with pytest.raises(InvalidRequestError):
            IdempotencyClaim("k" * 16, "not-a-hash")


# --------------------------------------------------------------------------- migrations
class TestMigrationFiles:
    def test_packaged_and_ordered(self) -> None:
        migrations = load_migrations()
        assert migrations[0].name == "0001_initial.sql"
        assert [m.version for m in migrations] == sorted(m.version for m in migrations)
        assert all(re.fullmatch(r"[a-f0-9]{64}", m.checksum) for m in migrations)

    @pytest.fixture
    def sql(self) -> str:
        return load_migrations()[0].sql

    def test_spec_tables_present(self, sql: str) -> None:
        tables = set(re.findall(r"CREATE TABLE IF NOT EXISTS (\w+)", sql))
        assert tables == {
            "daily_budgets",
            "caller_daily_budgets",
            "runs",
            "idempotency_keys",
            "budget_reservations",
            "model_attempts",
            "node_events",
            "budget_ledger_events",
        }
        assert "schema_migrations" in BOOTSTRAP_SQL

    def test_money_is_numeric_12_8_never_float(self, sql: str) -> None:
        for column, sql_type in re.findall(r"^\s+(\w+_(?:usd|delta))\s+(.+)$", sql, re.M):
            assert sql_type.startswith("NUMERIC(12, 8)"), column
        code = re.sub(r"--[^\n]*", "", sql)  # comments may say "Money"
        assert not re.search(r"\b(FLOAT|REAL|DOUBLE PRECISION|MONEY)\b", code, re.IGNORECASE)

    def test_status_checks_match_python_literal(self, sql: str) -> None:
        expected = set(get_args(ReservationStatus))
        lists = re.findall(r"status IN \(([^)]*)\)", sql)
        reservation_lists = [
            {v.strip().strip("'") for v in group.split(",")}
            for group in lists
            if "released_unexecuted" in group
        ]
        assert reservation_lists
        assert all(values == expected for values in reservation_lists)

    def test_append_only_ledger_and_inflight_index(self, sql: str) -> None:
        assert "BEFORE UPDATE OR DELETE ON budget_ledger_events" in sql
        assert "idx_res_inflight" in sql
        assert "WHERE status IN ('reserved', 'executing')" in sql

    def test_statements_are_well_formed(self, sql: str) -> None:
        body = re.sub(r"--[^\n]*", "", sql)
        body = re.sub(r"\$\$.*?\$\$", "$$$$", body, flags=re.S)
        assert body.count("(") == body.count(")")
        statements = [s.strip() for s in body.split(";") if s.strip()]
        assert statements
        for statement in statements:
            assert statement.split()[0].upper() in {"CREATE", "DROP"}, statement[:40]
        assert not re.search(r"\bDROP\s+(TABLE|SCHEMA|INDEX)\b", body, re.IGNORECASE)


# --------------------------------------------------------------------------- config
class TestBudgetPolicy:
    def test_policy_has_budget_section(self, config: AppConfig) -> None:
        budgets = config.policy.budgets
        assert budgets.global_daily_cap_usd > 0
        assert budgets.idempotency_lease_s > config.models.deadlines.full_s

    def test_lease_shorter_than_deadline_is_refused(
        self, clean_env: pytest.MonkeyPatch, tmp_path: Any, config_dir: Any
    ) -> None:
        for name in ("models.yaml", "pricing.yaml"):
            (tmp_path / name).write_bytes((config_dir / name).read_bytes())
        policy = (
            (config_dir / "policy.yaml")
            .read_text()
            .replace("idempotency_lease_s: 420", "idempotency_lease_s: 300")
        )
        (tmp_path / "policy.yaml").write_text(policy)
        clean_env.setenv("MERIDIAN_CONFIG_DIR", str(tmp_path))
        with pytest.raises(ConfigurationError, match="idempotency_lease_s"):
            load_config(environ={})

    def test_attempt_timeout_must_stay_below_reaper_ttl(
        self, clean_env: pytest.MonkeyPatch, tmp_path: Any, config_dir: Any
    ) -> None:
        for name in ("pricing.yaml", "policy.yaml"):
            (tmp_path / name).write_bytes((config_dir / name).read_bytes())
        models = (config_dir / "models.yaml").read_text()
        assert "attempt_timeout_s: 60" in models
        (tmp_path / "models.yaml").write_text(
            models.replace("attempt_timeout_s: 60", "attempt_timeout_s: 120", 1)
        )
        clean_env.setenv("MERIDIAN_CONFIG_DIR", str(tmp_path))
        with pytest.raises(ConfigurationError, match="reaper TTL"):
            load_config(environ={})


# --------------------------------------------------------------------------- CLI
class TestCli:
    @pytest.mark.parametrize("command", ["migrate", "reap-reservations"])
    def test_refused_in_mock_mode(
        self, command: str, clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        clean_env.setenv("DATABASE_URL", "postgresql://u:secret-pw@db.invalid/x")
        assert main([command]) == EXIT_CONFIG
        err = capsys.readouterr().err
        assert "MOCK_LLM" in err
        assert "secret-pw" not in err

    @pytest.mark.parametrize("command", ["migrate", "reap-reservations"])
    def test_requires_database_url(
        self, command: str, clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        clean_env.setenv("MOCK_LLM", "false")
        assert main([command]) == EXIT_CONFIG
        assert "DATABASE_URL" in capsys.readouterr().err

    def test_rejects_non_postgres_url(
        self, clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        clean_env.setenv("MOCK_LLM", "false")
        clean_env.setenv("DATABASE_URL", "mysql://u:secret-pw@db.invalid/x")
        assert main(["migrate"]) == EXIT_CONFIG
        err = capsys.readouterr().err
        assert "postgresql://" in err
        assert "secret-pw" not in err

    def test_reaper_ttl_floor(self, capsys: pytest.CaptureFixture[str]) -> None:
        with pytest.raises(SystemExit) as info:
            build_parser().parse_args(["reap-reservations", "--ttl-seconds", "30"])
        assert info.value.code == EXIT_USAGE
        assert ">= 120" in capsys.readouterr().err
        args = build_parser().parse_args(["reap-reservations"])
        assert (args.ttl_seconds, args.limit, args.dry_run) == (120, 500, False)

    def test_socket_trap_also_blocks_libpq(self, caplog: pytest.LogCaptureFixture) -> None:
        # libpq connects in C, below the Python socket trap; the trap therefore
        # replaces psycopg's connect too. The pool sees it fail and we fail closed.
        with pytest.raises(DependencyUnavailableError):
            run_async(PostgresDatabase.open("postgresql://u:pw@127.0.0.1:1/x", pool_timeout_s=0.3))
        assert "network access blocked in MOCK_LLM=true: psycopg" in caplog.text
        assert "pw@" not in caplog.text


def test_dataclass_records_are_frozen() -> None:
    harness = InMemoryHarness()
    asyncio.run(harness.open_run("run-1"))
    rid = asyncio.run(
        harness.ledger.reserve(
            run_id="run-1",
            attempt_id="a",
            tier="l1",
            alias="l1-primary",
            est_input_tokens=1,
            max_output_tokens=1,
        )
    )
    record = harness.ledger._reservations[rid]
    with pytest.raises(dataclasses.FrozenInstanceError):
        record.status = "reconciled"  # type: ignore[misc]
