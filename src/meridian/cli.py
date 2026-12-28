"""``meridian`` command-line interface (stdlib argparse, zero network at import).

``run`` executes the pipeline. MOCK_LLM=true (default): MockClient, in-memory
store, $0 stand-in ledger, zero network. MOCK_LLM=false (Gate 5): the live
LiteLLM client, the Postgres run store and the Postgres budget ledger, for a
caller configured in MERIDIAN_CALLER_KEY_HASHES (``--caller-id``; optional when
exactly one caller is configured). Gate 4 adds ``migrate`` and ``reap-reservations``,
which talk to Postgres and therefore refuse to run while MOCK_LLM=true (mock
mode is zero-network).
"""

from __future__ import annotations

import argparse
import re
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
EXIT_CONFIG: Final = 4
EXIT_INVALID_REQUEST: Final = 5
EXIT_RUN_FAILED: Final = 6
EXIT_DATABASE: Final = 7
_SUCCESS_STATUSES: Final = frozenset({"ok", "ok_with_warnings", "clarification_required"})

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


_RESERVATION_ID: Final = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_PLAIN_USD: Final = re.compile(r"^[0-9]{1,4}(\.[0-9]{1,8})?$")


def _reservation_id_arg(value: str) -> str:
    if not _RESERVATION_ID.fullmatch(value):
        raise argparse.ArgumentTypeError("must be 1-64 letters, digits, '_' or '-'")
    return value


def _usd_arg(value: str) -> Decimal:
    if not _PLAIN_USD.fullmatch(value):
        raise argparse.ArgumentTypeError("must be a plain decimal like 0.01234 (<= 8 places)")
    return Decimal(value)


def _reason_arg(value: str) -> str:
    text = value.strip()
    if not 3 <= len(text) <= 200 or not text.isprintable():  # noqa: PLR2004
        raise argparse.ArgumentTypeError("must be 3-200 printable characters")
    return text


def build_parser() -> argparse.ArgumentParser:  # noqa: PLR0915
    parser = argparse.ArgumentParser(
        prog="meridian",
        description=(
            "MERIDIAN v1.0 4-tier LLM pipeline (Gates 1-8: mock/live runtime, "
            "Postgres ledger, HTTP API, Docker stack, deterministic eval harness)."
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
    settle = sub.add_parser(
        "settle-uncertain",
        help=(
            "Operator: list uncertain reservations, or settle one (uncertain -> reconciled) "
            "after checking the provider invoice/usage."
        ),
        description=(
            "Uncertain reservations keep their estimate booked against every cap until an "
            "operator records the real cost from the provider invoice or usage console. "
            "Settling moves the estimate out of uncertain_usd and adds --actual-usd to "
            "settled_usd (daily, caller and run rows) with an append-only journal entry. "
            "It cannot be undone. Needs MOCK_LLM=false and DATABASE_URL."
        ),
    )
    action = settle.add_mutually_exclusive_group(required=True)
    action.add_argument("--list", action="store_true", help="List uncertain reservations.")
    action.add_argument("--reservation-id", type=_reservation_id_arg, help="Reservation to settle.")
    settle.add_argument(
        "--actual-usd",
        type=_usd_arg,
        help="Invoice-verified cost in USD (plain decimal, <= 8 places, e.g. 0.01234).",
    )
    settle.add_argument(
        "--reason",
        type=_reason_arg,
        help="Audit note, e.g. the invoice or usage-console reference (3-200 chars).",
    )
    settle.add_argument(
        "--limit", type=_positive_int, default=100, help="Rows for --list. Default: 100"
    )
    settle.add_argument(
        "--dry-run", action="store_true", help="Show the change without writing it."
    )
    evaluation = sub.add_parser("eval", help="Run the offline strategy evaluation harness.")
    evaluation.add_argument("--dataset", default="eval/seed_dataset.jsonl")
    evaluation.add_argument(
        "--format",
        choices=("markdown", "json"),
        default="markdown",
        help="Report output format. Default: markdown",
    )
    sub.add_parser(
        "check-config",
        help="Validate environment + config/*.yaml and print a secret-free summary.",
    )
    verify = sub.add_parser(
        "verify",
        help="Offline-verify a RunReceipt JSON file (tamper-evidence hash check, no DB/API keys).",
    )
    verify.add_argument("receipt", help="Path to the RunReceipt JSON file to verify.")
    verify.add_argument("--json", action="store_true", help="Emit machine-readable JSON output.")
    demo = sub.add_parser("demo", help="Run offline deterministic demonstrations.")
    demo_sub = demo.add_subparsers(dest="demo_command", metavar="SCENARIO", required=True)
    chaos = demo_sub.add_parser(
        "chaos",
        help="Simulate cap denial, overcharge halt, lost reply, and stale-epoch refusal offline.",
    )
    chaos.add_argument("--run-id", default="demo-chaos-001", help="Run ID for the demo receipt.")
    chaos.add_argument("--output", help="Optional path to write the signed RunReceipt JSON file.")
    chaos.add_argument("--json", action="store_true", help="Print the full RunReceipt JSON.")
    wrap = sub.add_parser(
        "wrap",
        help="Run a command and emit a signed, offline-verifiable RunReceipt.",
    )
    wrap.add_argument("--run-id", default="wrap-run-001", help="Run ID for the receipt.")
    wrap.add_argument("--manifest-revision", default="wrap-rev-1", help="Manifest revision label.")
    wrap.add_argument("--stage-id", default="wrap", help="Stage ID for the recorded operation.")
    wrap.add_argument("--receipt", help="Optional path to write the signed RunReceipt JSON file.")
    wrap.add_argument("--json", action="store_true", help="Print the full RunReceipt JSON.")
    wrap.add_argument(
        "--egress",
        choices=("off", "block"),
        default="off",
        help="Outbound egress mode for proxy-aware clients (off or block).",
    )
    wrap.add_argument(
        "wrapped_command",
        nargs="+",
        metavar="COMMAND",
        help="Command and arguments to execute (prefix with --).",
    )
    receipt = sub.add_parser("receipt", help="Inspect and render RunReceipt artifacts.")
    receipt_sub = receipt.add_subparsers(dest="receipt_command", metavar="ACTION", required=True)
    receipt_md = receipt_sub.add_parser(
        "markdown",
        help="Render a RunReceipt JSON file as a Markdown summary or PR comment.",
    )
    receipt_md.add_argument("path", help="Path to a RunReceipt JSON file.")
    receipt_md.add_argument(
        "--github-comment",
        action="store_true",
        help="Include hidden HTML marker and full SHA-256 footer for PR comments.",
    )
    cost_diff = sub.add_parser(
        "cost-diff",
        help="Offline-compare actual and reserved USD cost between two RunReceipt JSON files.",
    )
    cost_diff.add_argument("base", help="Path to the baseline RunReceipt JSON file.")
    cost_diff.add_argument("head", help="Path to the candidate/head RunReceipt JSON file.")
    cost_diff.add_argument(
        "--format",
        choices=("markdown", "json"),
        default="markdown",
        help="Output format (default: markdown).",
    )
    cost_diff.add_argument(
        "--fail-over-usd",
        default=None,
        help="Exit 1 if delta_actual_usd exceeds this Decimal USD threshold.",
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
            f"reaped (ttl={args.ttl_seconds}s): released={result.released_unexecuted} "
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


def _cmd_settle_uncertain(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    if not args.list and (args.actual_usd is None or args.reason is None):
        parser.error("settle-uncertain --reservation-id needs --actual-usd and --reason")
    if args.list and (args.actual_usd is not None or args.reason is not None or args.dry_run):
        parser.error("settle-uncertain --list takes only --limit")
    dsn = _database_url("settle-uncertain")
    if dsn is None:
        return EXIT_CONFIG
    from meridian.errors import MeridianError  # noqa: PLC0415
    from meridian.persistence.postgres_store import (  # noqa: PLC0415
        PostgresDatabase,
        fetch_reservation,
        list_uncertain_reservations,
        resolve_uncertain_reservation,
        run_async,
    )

    async def _list(db: PostgresDatabase) -> int:
        rows = await list_uncertain_reservations(db, limit=args.limit)
        print(f"uncertain reservations: {len(rows)} (oldest first, limit {args.limit})")
        for r in rows:
            print(
                f"{r.reservation_id} run={r.run_id} caller={r.caller_id} date={r.budget_date} "
                f"tier={r.tier} alias={r.alias} estimate_usd={r.estimate_usd} "
                f"reason={r.reason or '-'} since={r.updated_at.isoformat()}"
            )
        return EXIT_OK

    async def _settle(db: PostgresDatabase) -> int:
        record = await fetch_reservation(db, args.reservation_id)
        if record is None:
            print("error: no such reservation", file=sys.stderr)
            return EXIT_INVALID_REQUEST
        if record.status != "uncertain":
            print(
                f"error: reservation is {record.status}, not uncertain; nothing changed",
                file=sys.stderr,
            )
            return EXIT_INVALID_REQUEST
        change = (
            f"{record.reservation_id}: uncertain -> reconciled;"
            f" uncertain_usd -{record.estimate_usd}, settled_usd +{args.actual_usd}"
            f" (daily {record.budget_date}, caller {record.caller_id}, run {record.run_id})"
        )
        if args.dry_run:
            print(f"dry run: {change}; nothing changed")
            return EXIT_OK
        settled = await resolve_uncertain_reservation(
            db, args.reservation_id, actual_usd=args.actual_usd, reason=args.reason
        )
        print(f"settled: {change}; status={settled.status} actual_usd={settled.actual_usd}")
        if args.actual_usd > record.estimate_usd:
            print(
                "note: actual cost exceeds the reserved estimate; budget_overrun is recorded "
                "if a cap is now exceeded.",
                file=sys.stderr,
            )
        return EXIT_OK

    async def _go() -> int:
        async with await PostgresDatabase.open(dsn, min_size=1, max_size=1) as db:
            return await (_list(db) if args.list else _settle(db))

    try:
        return run_async(_go())
    except MeridianError as exc:
        print(f"database error: {exc.safe_message}", file=sys.stderr)
        return EXIT_DATABASE


def _cmd_verify(args: argparse.Namespace) -> int:
    import hmac  # noqa: PLC0415
    import json  # noqa: PLC0415
    from pathlib import Path  # noqa: PLC0415

    from pydantic import ValidationError  # noqa: PLC0415

    from meridian.schemas.v4 import RunReceipt  # noqa: PLC0415

    path = Path(args.receipt)
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        print(f"verify failed: cannot read {path}: {exc}", file=sys.stderr)
        return EXIT_CONFIG

    try:
        receipt = RunReceipt.model_validate_json(raw)
    except (ValidationError, ValueError) as exc:
        print(f"verify failed: invalid RunReceipt JSON: {exc}", file=sys.stderr)
        return EXIT_CONFIG

    expected = receipt.compute_receipt_hash()
    provided = receipt.receipt_hash
    valid = provided is not None and bool(provided) and hmac.compare_digest(provided, expected)

    payload = {
        "valid": valid,
        "run_id": receipt.run_id,
        "manifest_revision": receipt.manifest_revision,
        "base_commit": receipt.base_commit,
        "expected_hash": expected,
        "receipt_hash": provided,
        "counts": {
            "operations": len(receipt.operations),
            "events": len(receipt.events),
            "verdicts": len(receipt.verdicts),
            "refused_publications": len(receipt.refused_publications),
            "quarantine_records": len(receipt.quarantine_records),
            "reaper_log": len(receipt.reaper_log),
            "overcommitted_scopes": len(receipt.overcommitted_scopes),
            "adapter_incidents": len(receipt.adapter_incidents),
        },
    }
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    elif valid:
        print(
            f"VALID: {receipt.run_id} ({receipt.manifest_revision}) "
            f"sha256={expected[:16]}... "
            f"[ops={len(receipt.operations)} events={len(receipt.events)} "
            f"verdicts={len(receipt.verdicts)} refused={len(receipt.refused_publications)}]"
        )
    else:
        print(
            f"INVALID: receipt_hash mismatch for {receipt.run_id} "
            f"(expected={expected}, got={provided!r})",
            file=sys.stderr,
        )
    return EXIT_OK if valid else 1


def _cmd_demo_chaos(args: argparse.Namespace) -> int:
    from pathlib import Path  # noqa: PLC0415

    from meridian.demo.chaos import build_chaos_receipt, format_chaos_summary  # noqa: PLC0415

    receipt = build_chaos_receipt(run_id=args.run_id)
    raw_json = receipt.model_dump_json(indent=2)
    if args.output:
        out_path = Path(args.output)
        try:
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(raw_json, encoding="utf-8")
        except OSError as exc:
            print(f"demo chaos failed: cannot write {out_path}: {exc}", file=sys.stderr)
            return EXIT_CONFIG

    if args.json:
        print(raw_json)
    else:
        print(format_chaos_summary(receipt))
        if args.output:
            print(f"  wrote:               {args.output}")
    return EXIT_OK


def _cmd_wrap(args: argparse.Namespace) -> int:
    from pathlib import Path  # noqa: PLC0415

    from meridian.wrap import run_wrapped  # noqa: PLC0415

    cmd = list(args.wrapped_command)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        print("wrap failed: missing command after --", file=sys.stderr)
        return EXIT_CONFIG

    receipt_path = Path(args.receipt) if args.receipt else None
    try:
        result = run_wrapped(
            cmd,
            run_id=args.run_id,
            manifest_revision=args.manifest_revision,
            stage_id=args.stage_id,
            egress_mode=args.egress,
            receipt_path=receipt_path,
        )
    except OSError as exc:
        print(f"wrap failed: {exc}", file=sys.stderr)
        return EXIT_CONFIG

    if args.json:
        print(result.receipt.model_dump_json(indent=2))
    else:
        digest = result.receipt.receipt_hash or ""
        print(f"WRAP: {result.receipt.run_id} exit={result.returncode} sha256={digest[:16]}...")
        if receipt_path is not None:
            print(f"  wrote: {receipt_path}")
    return result.returncode


def _cmd_cost_diff(args: argparse.Namespace) -> int:
    from decimal import Decimal, InvalidOperation  # noqa: PLC0415
    from pathlib import Path  # noqa: PLC0415

    from pydantic import ValidationError  # noqa: PLC0415

    from meridian.cost_diff import (  # noqa: PLC0415
        compute_cost_diff,
        format_cost_diff_json,
        format_cost_diff_markdown,
    )
    from meridian.schemas.v4 import RunReceipt  # noqa: PLC0415

    threshold: Decimal | None = None
    if args.fail_over_usd is not None:
        try:
            threshold = Decimal(args.fail_over_usd)
        except InvalidOperation:
            print(
                f"cost-diff failed: invalid --fail-over-usd value: {args.fail_over_usd!r}",
                file=sys.stderr,
            )
            return EXIT_CONFIG

    receipts: list[RunReceipt] = []
    for label, raw_path in (("base", args.base), ("head", args.head)):
        path = Path(raw_path)
        try:
            raw = path.read_text(encoding="utf-8")
        except OSError as exc:
            print(f"cost-diff failed: cannot read {label} receipt {path}: {exc}", file=sys.stderr)
            return EXIT_CONFIG
        try:
            receipts.append(RunReceipt.model_validate_json(raw))
        except (ValidationError, ValueError) as exc:
            print(f"cost-diff failed: invalid {label} RunReceipt JSON: {exc}", file=sys.stderr)
            return EXIT_CONFIG

    report = compute_cost_diff(receipts[0], receipts[1])
    if args.format == "json":
        print(format_cost_diff_json(report))
    else:
        print(format_cost_diff_markdown(report))

    if threshold is not None and report.delta_actual_usd > threshold:
        return 1
    return EXIT_OK


def _cmd_receipt_markdown(args: argparse.Namespace) -> int:
    from pathlib import Path  # noqa: PLC0415

    from pydantic import ValidationError  # noqa: PLC0415

    from meridian.receipt_render import render_receipt_markdown  # noqa: PLC0415
    from meridian.schemas.v4 import RunReceipt  # noqa: PLC0415

    path = Path(args.path)
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        print(f"receipt markdown failed: cannot read {path}: {exc}", file=sys.stderr)
        return EXIT_CONFIG

    try:
        receipt = RunReceipt.model_validate_json(raw)
    except ValidationError as exc:
        print(f"receipt markdown failed: invalid RunReceipt in {path}: {exc}", file=sys.stderr)
        return EXIT_CONFIG

    print(render_receipt_markdown(receipt, github_comment=args.github_comment))
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:  # noqa: PLR0911
    parser = build_parser()
    args = parser.parse_args(argv)
    command: str = args.command
    if command == "eval":
        from pathlib import Path  # noqa: PLC0415

        from meridian.eval.runner import run  # noqa: PLC0415

        try:
            print(run(Path(args.dataset), output_format=args.format), end="")
        except (OSError, ValueError, RuntimeError) as exc:
            print(f"evaluation failed: {exc}", file=sys.stderr)
            return EXIT_CONFIG
        return EXIT_OK
    if command == "cost-diff":
        return _cmd_cost_diff(args)
    if command == "check-config":
        return _cmd_check_config()
    if command == "run":
        return _cmd_run(args)
    if command == "migrate":
        return _cmd_migrate(args)
    if command == "reap-reservations":
        return _cmd_reap(args)
    if command == "settle-uncertain":
        return _cmd_settle_uncertain(args, parser)
    if command == "verify":
        return _cmd_verify(args)
    if command == "demo" and args.demo_command == "chaos":
        return _cmd_demo_chaos(args)
    if command == "wrap":
        return _cmd_wrap(args)
    if command == "receipt" and args.receipt_command == "markdown":
        return _cmd_receipt_markdown(args)
    raise ValueError(f"unknown command: {command}")


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
