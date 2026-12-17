"""Gate 1 foundation checks beyond schemas: socket trap, config fail-fast,
mock store semantics, and the CLI running with zero keys and zero sockets."""

from __future__ import annotations

import asyncio
import hashlib
import socket
import urllib.request
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from meridian.cli import EXIT_CONFIG, EXIT_NOT_IMPLEMENTED, EXIT_OK, main
from meridian.config import Settings, load_config, parse_caller_key_hashes
from meridian.errors import ConfigurationError, IdempotencyConflictError, InternalError
from meridian.persistence.mock_store import IdempotencyOutcome, MockStore
from meridian.schemas import AttemptRecord, NodeEvent
from tests.conftest import OutboundNetworkBlocked

FAKE_PROVIDER_KEY = "sk-fake-provider-key-for-tests"


# --------------------------------------------------------------------------- socket trap
class TestSocketTrap:
    def test_create_connection_blocked(self) -> None:
        with pytest.raises(OutboundNetworkBlocked):
            socket.create_connection(("192.0.2.1", 443), timeout=0.1)

    def test_raw_socket_connect_blocked(self) -> None:
        with (
            socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s,
            pytest.raises(OutboundNetworkBlocked),
        ):
            s.connect(("192.0.2.1", 443))

    def test_dns_blocked(self) -> None:
        with pytest.raises(OutboundNetworkBlocked):
            socket.getaddrinfo("example.com", 443)

    def test_udp_sendto_blocked(self) -> None:
        with (
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s,
            pytest.raises(OutboundNetworkBlocked),
        ):
            s.sendto(b"x", ("192.0.2.1", 53))

    def test_urllib_blocked(self) -> None:
        with pytest.raises(OutboundNetworkBlocked):
            urllib.request.urlopen("http://192.0.2.1/", timeout=0.1)

    def test_asyncio_event_loop_still_works(self) -> None:
        # asyncio's self-pipe uses socketpair(); that must not trip the trap.
        async def _noop() -> int:
            await asyncio.sleep(0)
            return 1

        assert asyncio.run(_noop()) == 1

    def test_asyncio_open_connection_blocked(self) -> None:
        async def _dial() -> None:
            await asyncio.open_connection("192.0.2.1", 443)

        with pytest.raises(OutboundNetworkBlocked):
            asyncio.run(_dial())


# --------------------------------------------------------------------------- config
class TestConfig:
    def test_mock_mode_loads_with_zero_keys(self, clean_env: pytest.MonkeyPatch) -> None:
        cfg = load_config()
        assert cfg.settings.mock_llm is True
        assert cfg.settings.guardrails_enabled is False
        assert set(cfg.models.tiers) == {"l1", "l2", "l3", "l4", "repair"}
        assert len(cfg.pricing_sha256) == 64
        assert cfg.caller_keys == ()

    def test_settings_do_not_read_dotenv(
        self, clean_env: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (tmp_path / ".env").write_text("MOCK_LLM=false\n", encoding="utf-8")
        clean_env.chdir(tmp_path)
        assert Settings().mock_llm is True

    def test_provider_key_in_api_env_refused(self, clean_env: pytest.MonkeyPatch) -> None:
        clean_env.setenv("L2_BACKUP_API_KEY", FAKE_PROVIDER_KEY)
        with pytest.raises(ConfigurationError, match="L2_BACKUP_API_KEY") as exc_info:
            load_config()
        assert FAKE_PROVIDER_KEY not in str(exc_info.value)

    def test_live_mode_fails_fast_listing_missing_settings(
        self, clean_env: pytest.MonkeyPatch
    ) -> None:
        clean_env.setenv("MOCK_LLM", "false")
        with pytest.raises(ConfigurationError, match=r"DATABASE_URL.*LITELLM_BASE_URL"):
            load_config()

    def test_live_mode_refuses_unpriced_aliases(self, clean_env: pytest.MonkeyPatch) -> None:
        clean_env.setenv("MOCK_LLM", "false")
        clean_env.setenv("DATABASE_URL", "postgresql://u:pw-secret@db:5432/m")
        clean_env.setenv("LITELLM_BASE_URL", "http://litellm:4000")
        clean_env.setenv("LITELLM_MASTER_KEY", "master-secret")
        clean_env.setenv("MERIDIAN_CALLER_KEY_HASHES", f"alice:{'a' * 64}:5.00")
        with pytest.raises(ConfigurationError, match="pricing") as exc_info:
            load_config()
        assert "pw-secret" not in str(exc_info.value)
        assert "master-secret" not in str(exc_info.value)

    def test_live_mode_rejects_base_url_with_credentials(
        self, clean_env: pytest.MonkeyPatch
    ) -> None:
        clean_env.setenv("MOCK_LLM", "false")
        clean_env.setenv("DATABASE_URL", "postgresql://u:p@db/m")
        clean_env.setenv("LITELLM_BASE_URL", "http://user:pass@litellm:4000")
        clean_env.setenv("LITELLM_MASTER_KEY", "k")
        clean_env.setenv("MERIDIAN_CALLER_KEY_HASHES", f"alice:{'a' * 64}:5.00")
        with pytest.raises(ConfigurationError, match="credentials"):
            load_config()

    def test_empty_env_values_count_as_unset(self, clean_env: pytest.MonkeyPatch) -> None:
        clean_env.setenv("DATABASE_URL", "")
        assert Settings().database_url is None

    def test_secret_settings_never_rendered(self, clean_env: pytest.MonkeyPatch) -> None:
        clean_env.setenv("LITELLM_MASTER_KEY", "master-secret-value")
        rendered = repr(Settings()) + str(Settings())
        assert "master-secret-value" not in rendered

    def test_guardrails_enabled_without_extra_fails(self, clean_env: pytest.MonkeyPatch) -> None:
        clean_env.setenv("GUARDRAILS_ENABLED", "true")
        with pytest.raises(ConfigurationError, match="guardrails"):
            load_config()

    def test_caller_key_parsing(self) -> None:
        digest = hashlib.sha256(b"token").hexdigest()
        (entry,) = parse_caller_key_hashes(f"alice:{digest}:2.50")
        assert entry.caller_id == "alice"
        assert entry.daily_cap_usd == Decimal("2.50")
        assert digest not in repr(entry)

    @pytest.mark.parametrize(
        "raw",
        [
            "",
            "alice",
            f"alice:{'A' * 64}:1",
            f"alice:{'a' * 64}:0",
            f"alice:{'a' * 64}:NaN",
            f"bad id:{'a' * 64}:1",
            f"a:{'a' * 64}:1,a:{'b' * 64}:1",
        ],
    )
    def test_caller_key_parsing_rejects(self, raw: str) -> None:
        with pytest.raises(ConfigurationError):
            parse_caller_key_hashes(raw)

    def test_cross_tier_alias_rejected(
        self, clean_env: pytest.MonkeyPatch, tmp_path: Path, config_dir: Path
    ) -> None:
        for name in ("models.yaml", "pricing.yaml", "policy.yaml"):
            (tmp_path / name).write_bytes((config_dir / name).read_bytes())
        models = (tmp_path / "models.yaml").read_text(encoding="utf-8")
        (tmp_path / "models.yaml").write_text(
            models.replace("aliases: [l3-primary, l3-backup]", "aliases: [l3-primary, l2-backup]"),
            encoding="utf-8",
        )
        clean_env.setenv("MERIDIAN_CONFIG_DIR", str(tmp_path))
        with pytest.raises(ConfigurationError, match=r"models\.yaml"):
            load_config()

    def test_float_price_in_yaml_rejected(
        self, clean_env: pytest.MonkeyPatch, tmp_path: Path, config_dir: Path
    ) -> None:
        for name in ("models.yaml", "pricing.yaml", "policy.yaml"):
            (tmp_path / name).write_bytes((config_dir / name).read_bytes())
        pricing = (tmp_path / "pricing.yaml").read_text(encoding="utf-8")
        pricing = pricing.replace(
            "l1-primary: { input_usd_per_1m: null, output_usd_per_1m: null, is_free: false, "
            "source_url: null, effective_date: null }",
            "l1-primary: { input_usd_per_1m: 0.5, output_usd_per_1m: 1.5, is_free: false, "
            'source_url: "https://example.invalid/pricing", effective_date: "2026-12-01" }',
        )
        (tmp_path / "pricing.yaml").write_text(pricing, encoding="utf-8")
        clean_env.setenv("MERIDIAN_CONFIG_DIR", str(tmp_path))
        with pytest.raises(ConfigurationError, match=r"pricing\.yaml"):
            load_config()


# --------------------------------------------------------------------------- mock store
def _attempt(attempt_id: str, run_id: str) -> AttemptRecord:
    return AttemptRecord(
        attempt_id=attempt_id,
        run_id=run_id,
        reservation_id="res-" + attempt_id,
        tier="l1",
        requested_alias="l1-primary",
        actual_model="mock",
        provider="mock",
        attempt_number=1,
        est_input_tokens=10,
        actual_input_tokens=10,
        actual_output_tokens=5,
        computed_cost_usd=Decimal("0"),
        cost_source="mock",
        latency_ms=0,
        http_status=None,
        status="success",
        reconciliation_status="mock_zero",
        ts=datetime(2026, 12, 17, tzinfo=UTC),
    )


class TestMockStore:
    def test_run_lifecycle_and_idempotency(self) -> None:
        async def scenario() -> None:
            store = MockStore()
            await store.create_run(
                run_id="r1",
                caller_id="cli",
                mode="full",
                cap_usd=Decimal("0.5"),
                task_sha256="0" * 64,
                pricing_version="v",
                retention_days=30,
            )
            first = await store.begin_idempotent(
                caller_id="cli", idempotency_key="k" * 16, request_hash="h1", run_id="r1"
            )
            assert first.outcome is IdempotencyOutcome.NEW
            again = await store.begin_idempotent(
                caller_id="cli", idempotency_key="k" * 16, request_hash="h1", run_id="r2"
            )
            assert again.outcome is IdempotencyOutcome.IN_PROGRESS
            with pytest.raises(IdempotencyConflictError):
                await store.begin_idempotent(
                    caller_id="cli", idempotency_key="k" * 16, request_hash="h2", run_id="r3"
                )
            await store.complete_run("r1", status="ok", response_json='{"ok":true}')
            await store.complete_idempotent(caller_id="cli", idempotency_key="k" * 16)
            replay = await store.begin_idempotent(
                caller_id="cli", idempotency_key="k" * 16, request_hash="h1", run_id="r4"
            )
            assert replay.outcome is IdempotencyOutcome.REPLAY
            assert replay.response_json == '{"ok":true}'
            with pytest.raises(InternalError):
                await store.complete_run("r1", status="ok", response_json="{}")

        asyncio.run(scenario())

    def test_attempts_unique_and_linked(self) -> None:
        async def scenario() -> None:
            store = MockStore()
            await store.create_run(
                run_id="r1",
                caller_id="cli",
                mode="auto",
                cap_usd=Decimal("1"),
                task_sha256="0" * 64,
                pricing_version="v",
                retention_days=30,
            )
            await store.record_attempt(_attempt("a1", "r1"))
            with pytest.raises(InternalError, match="duplicate attempt_id"):
                await store.record_attempt(_attempt("a1", "r1"))
            with pytest.raises(InternalError, match="unknown run_id"):
                await store.record_attempt(_attempt("a2", "missing"))
            assert [a.attempt_id for a in await store.list_attempts("r1")] == ["a1"]

        asyncio.run(scenario())

    def test_float_cap_refused(self) -> None:
        async def scenario() -> None:
            with pytest.raises(InternalError):
                await MockStore().create_run(
                    run_id="r1",
                    caller_id="c",
                    mode="full",
                    cap_usd=0.5,  # type: ignore[arg-type]
                    task_sha256="0" * 64,
                    pricing_version="v",
                    retention_days=1,
                )

        asyncio.run(scenario())

    def test_prune_expired_cascades(self) -> None:
        now = [datetime(2026, 12, 17, tzinfo=UTC)]
        store = MockStore(clock=lambda: now[0])

        async def scenario() -> None:
            await store.create_run(
                run_id="old",
                caller_id="c",
                mode="full",
                cap_usd=Decimal("1"),
                task_sha256="0" * 64,
                pricing_version="v",
                retention_days=1,
            )
            await store.record_node_event(
                NodeEvent(
                    event_id="e1", run_id="old", node_name="input_guard", phase="enter", ts=now[0]
                )
            )
            now[0] += timedelta(days=2)
            await store.create_run(
                run_id="new",
                caller_id="c",
                mode="full",
                cap_usd=Decimal("1"),
                task_sha256="0" * 64,
                pricing_version="v",
                retention_days=30,
            )
            assert await store.prune_expired() == 1
            assert await store.get_run("old") is None
            assert await store.list_node_events("old") == []
            assert await store.get_run("new") is not None

        asyncio.run(scenario())


# --------------------------------------------------------------------------- CLI
class TestCli:
    def test_help_runs_with_zero_keys_and_zero_sockets(
        self, clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        with pytest.raises(SystemExit) as exc_info:
            main(["--help"])
        assert exc_info.value.code == 0
        out = capsys.readouterr().out
        for command in ("run", "migrate", "reap-reservations", "eval", "check-config"):
            assert command in out

    def test_check_config_mock(
        self, clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert main(["check-config"]) == EXIT_OK
        out = capsys.readouterr().out
        assert "mode: mock" in out
        assert "unpriced_aliases: 8" in out

    def test_check_config_live_without_settings(
        self, clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        clean_env.setenv("MOCK_LLM", "false")
        assert main(["check-config"]) == EXIT_CONFIG
        assert "DATABASE_URL" in capsys.readouterr().err

    def test_run_mock_never_prints_task_secrets(
        self, clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # Gate 3: `run` executes the mock pipeline (it was a Gate 1 stub before).
        secret_task = "summarize: " + FAKE_PROVIDER_KEY
        assert main(["run", "--mode", "auto", "--task", secret_task]) == EXIT_OK
        captured = capsys.readouterr()
        assert "request valid" in captured.err
        assert FAKE_PROVIDER_KEY not in captured.out + captured.err  # task text never printed

    def test_run_rejects_bad_budget(
        self, clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert main(["run", "--task", "t", "--budget-cap", "11"]) == 5
        assert "run_budget_cap_usd" in capsys.readouterr().err

    @pytest.mark.parametrize("command", ["migrate", "reap-reservations", "eval"])
    def test_later_gate_commands_are_honest_stubs(
        self, command: str, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert main([command]) == EXIT_NOT_IMPLEMENTED
        assert "Gate" in capsys.readouterr().err
