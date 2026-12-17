"""``meridian`` command-line interface (stdlib argparse, zero network at import).

Gate 3 scope: ``run`` executes the pipeline in mock mode (MOCK_LLM=true, zero
network, MockClient); live mode exits with a config error until the gateway
client lands in Gate 5. Commands whose engines arrive in later gates exit with
code 3 and say which gate provides them, instead of pretending to work.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from decimal import Decimal, InvalidOperation
from typing import Final

from pydantic import ValidationError

from meridian import __version__
from meridian.errors import ConfigurationError
from meridian.schemas.common import sha256_hex
from meridian.schemas.requests import PipelineRequest

EXIT_OK: Final = 0
EXIT_USAGE: Final = 2
EXIT_NOT_IMPLEMENTED: Final = 3
EXIT_CONFIG: Final = 4
EXIT_INVALID_REQUEST: Final = 5
EXIT_RUN_FAILED: Final = 6
_SUCCESS_STATUSES: Final = frozenset({"ok", "ok_with_warnings", "clarification_required"})

_NOT_YET: Final = {
    "migrate": "Gate 4 (Postgres migrations)",
    "reap-reservations": "Gate 4 (budget ledger reaper)",
    "eval": "Gate 8 (strategy evaluation harness)",
}


def _decimal_arg(value: str) -> Decimal:
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("must be a decimal number, e.g. 0.50") from exc
    if not parsed.is_finite():
        raise argparse.ArgumentTypeError("must be finite")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="meridian",
        description="MERIDIAN v1.0 4-tier LLM pipeline (maturity: Gate 3 local mock).",
    )
    parser.add_argument("--version", action="version", version=f"meridian {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="COMMAND", required=True)

    run = sub.add_parser("run", help="Run the pipeline on one task (mock mode until Gate 5).")
    run.add_argument("--mode", choices=("full", "auto", "clarify"), default="full")
    run.add_argument("--task", required=True, help="Task text (never logged; only its hash).")
    run.add_argument(
        "--budget-cap",
        type=_decimal_arg,
        default=Decimal("0.50"),
        help="Per-run budget cap in USD (0 < cap <= 10.00). Default: 0.50",
    )
    run.add_argument("--category", default="unspecified", help="Caller task category.")

    sub.add_parser("migrate", help="Apply SQL migrations (Gate 4).")
    sub.add_parser("reap-reservations", help="Resolve stale budget reservations (Gate 4).")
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


def _cmd_run(args: argparse.Namespace) -> int:
    # Imported lazily so `--help` never touches settings, config files or asyncio.
    import asyncio  # noqa: PLC0415

    from meridian.config import load_config  # noqa: PLC0415
    from meridian.execution.client import build_gateway_client  # noqa: PLC0415
    from meridian.pipeline.runner import PipelineRunner  # noqa: PLC0415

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
        runner = PipelineRunner(cfg, client=build_gateway_client(cfg.settings))
    except ConfigurationError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    print(
        f"request valid: mode={request.mode} task_chars={len(request.task)} "
        f"task_sha256={sha256_hex(request.task)[:12]}...",
        file=sys.stderr,
    )
    response = asyncio.run(runner.run(request))
    print(response.model_dump_json(indent=2))
    return EXIT_OK if response.status in _SUCCESS_STATUSES else EXIT_RUN_FAILED


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command: str = args.command
    if command == "check-config":
        return _cmd_check_config()
    if command == "run":
        return _cmd_run(args)
    print(
        f"`meridian {command}` is not implemented yet: arrives in {_NOT_YET[command]}.",
        file=sys.stderr,
    )
    return EXIT_NOT_IMPLEMENTED


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
