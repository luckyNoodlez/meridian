"""``meridian`` command-line interface (stdlib argparse, zero network at import).

``run`` executes the pipeline. MOCK_LLM=true (default): MockClient, in-memory
store, $0 stand-in ledger, zero network. MOCK_LLM=false (Gate 5): the live
LiteLLM client, the Postgres run store and the Postgres budget ledger, for a
caller configured in MERIDIAN_CALLER_KEY_HASHES (``--caller-id``; optional when
exactly one caller is configured). Gate 4 adds ``migrate`` and ``reap-reservations``,
which talk to Postgres and therefore refuse to run while MOCK_LLM=true (mock
mode is zero-network). Commands whose engines arrive in later gates exit with
code 3 and say which gate provides them, instead of pretending to work.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Final
from urllib.parse import urlsplit

from pydantic import ValidationError

from meridian import __version__
from meridian.errors import ConfigurationError
from meridian.schemas.common import sha256_hex
from meridian.schemas.requests import PipelineRequest

if TYPE_CHECKING:
    from meridian.config import AppConfig
    from meridian.schemas.responses import PipelineResponse

EXIT_OK: Final = 0
EXIT_USAGE: Final = 2
EXIT_NOT_IMPLEMENTED: Final = 3
EXIT_CONFIG: Final = 4
EXIT_INVALID_REQUEST: Final = 5
EXIT_RUN_FAILED: Final = 6
EXIT_DATABASE: Final = 7
_SUCCESS_STATUSES: Final = frozenset({"ok", "ok_with_warnings", "clarification_required"})

_NOT_YET: Final = {
    "eval": "Gate 8 (strategy evaluation harness)",
}
_MIN_TTL_S: Final = 120  # == budgets.reservations.MIN_RESERVATION_TTL_S (kept import-free)


def _decimal_arg(value: str) -> Decimal:
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("must be a decimal number, e.g. 0.50") from exc
    if not parsed.is_finite():
        raise argparse.ArgumentTypeError("must be finite")
    return parsed


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return parsed


def _ttl_arg(value: str) -> int:
    parsed = _positive_int(value)
    if parsed < _MIN_TTL_S:
        # Shorter TTLs could reap an attempt whose HTTP call is still running.
        raise argparse.ArgumentTypeError(f"must be >= {_MIN_TTL_S} seconds")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="meridian",
        description=(
            "MERIDIAN v1.0 4-tier LLM pipeline (maturity: Gate 5, mock + live LiteLLM client)."
        ),
    )
    parser.add_argument("--version", action="version", version=f"meridian {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="COMMAND", required=True)

    run = sub.add_parser(
        "run", help="Run the pipeline on one task (mock by default; live with MOCK_LLM=false)."
    )
    run.add_argument("--mode", choices=("full", "auto", "clarify"), default="full")
    run.add_argument("--task", required=True, help="Task text (never logged; only its hash).")
    run.add_argument(
        "--budget-cap",
        type=_decimal_arg,
        default=Decimal("0.50"),
        help="Per-run budget cap in USD (0 < cap <= 10.00). Default: 0.50",
    )
    run.add_argument("--category", default="unspecified", help="Caller task category.")
    run.add_argument(
        "--caller-id",
        default=None,
        help="Caller whose daily cap applies (live mode; must be configured).",
    )

    migrate = sub.add_parser(
        "migrate", help="Apply pending Postgres migrations (needs MOCK_LLM=false, DATABASE_URL)."
    )
    migrate.add_argument(
        "--dry-run", action="store_true", help="List pending migrations without applying them."
    )
    reap = sub.add_parser(
        "reap-reservations",
        help="Resolve stale budget reservations: reserved -> released, executing -> uncertain.",
    )
    reap.add_argument(
        "--ttl-seconds",
        type=_ttl_arg,
        default=_MIN_TTL_S,
        help=f"Reservations idle longer than this are stale (>= {_MIN_TTL_S}). Default: 120",
    )
    reap.add_argument(
        "--limit", type=_positive_int, default=500, help="Max reservations per pass. Default: 500"
    )
    reap.add_argument(
        "--dry-run", action="store_true", help="Count stale reservations without changing them."
    )
    sub.add_parser("eval", help="Run the strategy evaluation harness (Gate 8).")
    sub.add_parser(
        "check-config",
        help="Validate environment + config/*.yaml and print a secret-free summary.",
    )
    return parser


def _cmd_check_config() -> int:
    # Imported lazily so `--help` never touches settings or config files.
    from meridian.config import load_config  # noqa: PLC0415 - keep --help free of config IO

    try:
        cfg = load_config()
    except ConfigurationError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    mode = "mock" if cfg.settings.mock_llm else "live"
    print(f"mode: {mode}")
    print(f"guardrails_enabled: {str(cfg.settings.guardrails_enabled).lower()}")
    print(f"config_dir: {cfg.settings.config_dir}")
    print(f"tiers: {', '.join(cfg.models.tiers)}")
    print(f"aliases: {len(cfg.models.aliases)}")
    unpriced = sorted(a for a, p in cfg.pricing.aliases.items() if not p.is_priced)
    print(f"pricing_version: {cfg.pricing.pricing_version} (sha256 {cfg.pricing_sha256[:12]}...)")
    print(f"unpriced_aliases: {len(unpriced)}")
    print(f"auto_skip_allowlist: {', '.join(cfg.policy.auto_skip.allowlist) or '(empty)'}")
    print(f"callers_configured: {len(cfg.caller_keys)}")
    return EXIT_OK


def _resolve_caller(cfg: AppConfig, requested: str | None) -> str:
    """Caller id for this run. Live mode: must be a configured caller."""
    from meridian.pipeline.runner import DEFAULT_CALLER_ID  # noqa: PLC0415

    if cfg.settings.mock_llm:
        return requested or DEFAULT_CALLER_ID
    configured = [entry.caller_id for entry in cfg.caller_keys]
    if requested is None:
        if len(configured) != 1:
            raise ConfigurationError(
                "live mode needs --caller-id naming one MERIDIAN_CALLER_KEY_HASHES caller"
            )
        return configured[0]
    if requested not in configured:
        raise ConfigurationError("--caller-id is not a caller in MERIDIAN_CALLER_KEY_HASHES")
    return requested


def _cmd_run(args: argparse.Namespace) -> int:
    # Imported lazily so `--help` never touches settings, config files or asyncio.
    import asyncio  # noqa: PLC0415

    from meridian.config import load_config  # noqa: PLC0415
    from meridian.errors import MeridianError  # noqa: PLC0415
    from meridian.persistence.postgres_store import run_async  # noqa: PLC0415
    from meridian.pipeline.factory import open_pipeline_runner  # noqa: PLC0415

    try:
        request = PipelineRequest(
            task=args.task,
            mode=args.mode,
            caller_task_category=args.category,
            run_budget_cap_usd=args.budget_cap,
        )
    except ValidationError as exc:
        # hide_input_in_errors=True: messages never echo the task text.
        fields = sorted({".".join(str(p) for p in e["loc"]) or "<request>" for e in exc.errors()})
        print(f"invalid request: {', '.join(fields)}", file=sys.stderr)
        return EXIT_INVALID_REQUEST
    try:
        cfg = load_config()
        caller_id = _resolve_caller(cfg, args.caller_id)
    except ConfigurationError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    print(
        f"request valid: mode={request.mode} task_chars={len(request.task)} "
        f"task_sha256={sha256_hex(request.task)[:12]}...",
        file=sys.stderr,
    )

    async def _go() -> PipelineResponse:
        async with open_pipeline_runner(cfg) as runner:
            return await runner.run(request, caller_id=caller_id)

    try:
        # Live mode talks to Postgres: psycopg needs run_async's selector loop on Windows.
        response = asyncio.run(_go()) if cfg.settings.mock_llm else run_async(_go())
    except ConfigurationError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    except MeridianError as exc:  # e.g. Postgres unreachable before any model call
        print(f"database error: {exc.safe_message}", file=sys.stderr)
        return EXIT_DATABASE
    print(response.model_dump_json(indent=2))
    return EXIT_OK if response.status in _SUCCESS_STATUSES else EXIT_RUN_FAILED


def _database_url(command: str) -> str | None:
    """DATABASE_URL for a Postgres command, or None after printing why not."""
    from meridian.config import Settings  # noqa: PLC0415 - keep --help free of config IO

    try:
        settings = Settings()
    except ValidationError as exc:
        fields = sorted({".".join(str(p) for p in e["loc"]) for e in exc.errors()})
        print(f"config error: invalid environment settings: {', '.join(fields)}", file=sys.stderr)
        return None
    if settings.mock_llm:
        print(
            f"config error: `meridian {command}` connects to Postgres; MOCK_LLM=true is "
            "zero-network. Set MOCK_LLM=false and DATABASE_URL.",
            file=sys.stderr,
        )
        return None
    if settings.database_url is None:
        print(f"config error: `meridian {command}` requires DATABASE_URL", file=sys.stderr)
        return None
    url = settings.database_url.get_secret_value()
    if urlsplit(url).scheme not in {"postgresql", "postgres"}:
        print("config error: DATABASE_URL must be a postgresql:// URL", file=sys.stderr)
        return None
    return url


def _cmd_migrate(args: argparse.Namespace) -> int:
    dsn = _database_url("migrate")
    if dsn is None:
        return EXIT_CONFIG
    from meridian.errors import MeridianError  # noqa: PLC0415
    from meridian.persistence.migrate import migrate  # noqa: PLC0415
    from meridian.persistence.postgres_store import PostgresDatabase, run_async  # noqa: PLC0415

    async def _go() -> int:
        async with await PostgresDatabase.open(dsn, min_size=1, max_size=1) as db:
            report = await migrate(db, dry_run=args.dry_run)
        if args.dry_run:
            print(f"pending: {', '.join(report.pending) or '(none)'}")
            print(f"already_applied: {', '.join(report.already_applied) or '(none)'}")
        elif report.applied:
            print(f"applied: {', '.join(report.applied)}")
        else:
            print(f"up to date ({len(report.already_applied)} migration(s) applied)")
        return EXIT_OK

    try:
        return run_async(_go())
    except MeridianError as exc:
        print(f"database error: {exc.safe_message}", file=sys.stderr)
        return EXIT_DATABASE


def _cmd_reap(args: argparse.Namespace) -> int:
    dsn = _database_url("reap-reservations")
    if dsn is None:
        return EXIT_CONFIG
    from meridian.errors import MeridianError  # noqa: PLC0415
    from meridian.persistence.postgres_store import (  # noqa: PLC0415
        PostgresDatabase,
        count_stale_reservations,
        reap_stale_reservations,
        run_async,
    )

    async def _go() -> int:
        async with await PostgresDatabase.open(dsn, min_size=1, max_size=1) as db:
            if args.dry_run:
                counts = await count_stale_reservations(db, ttl_s=args.ttl_seconds)
                print(
                    f"stale (ttl={args.ttl_seconds}s): reserved={counts['reserved']} "
                    f"executing={counts['executing']}; nothing changed (dry run)"
                )
                return EXIT_OK
            result = await reap_stale_reservations(db, ttl_s=args.ttl_seconds, limit=args.limit)
        print(
            f"reaped (ttl={args.ttl_seconds}s): released_unexecuted={result.released_unexecuted} "
            f"uncertain={result.uncertain} skipped={result.skipped}"
        )
        if result.uncertain:
            print(
                f"note: {result.uncertain} executing reservation(s) are now uncertain. Their "
                "estimates stay booked (never refunded) until an operator reconciles them "
                "against the provider invoice.",
                file=sys.stderr,
            )
        return EXIT_OK

    try:
        return run_async(_go())
    except MeridianError as exc:
        print(f"database error: {exc.safe_message}", file=sys.stderr)
        return EXIT_DATABASE


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command: str = args.command
    if command == "check-config":
        return _cmd_check_config()
    if command == "run":
        return _cmd_run(args)
    if command == "migrate":
        return _cmd_migrate(args)
    if command == "reap-reservations":
        return _cmd_reap(args)
    print(
        f"`meridian {command}` is not implemented yet: arrives in {_NOT_YET[command]}.",
        file=sys.stderr,
    )
    return EXIT_NOT_IMPLEMENTED


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
