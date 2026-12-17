"""Gate 6 HTTP smoke checks against a running Meridian api container.

Stdlib only (runs on the host, Windows or Linux):

    python scripts/smoke/api_checks.py --mode mock --base-url http://127.0.0.1:8000
    python scripts/smoke/api_checks.py --mode live --base-url http://127.0.0.1:8000

The caller's bearer token is read from MERIDIAN_SMOKE_TOKEN (never printed).
Checks: /health/live 200; /health/ready 401 without auth and 200 with it
(live: database + gateway ok); 401 without a bearer token; 413 for a body over
256 KiB; 422 for forbidden metadata; a run (200), its replay
(Idempotency-Replayed: true, identical body) and a 409 conflict; live only: 402
budget_exceeded for a run cap below one attempt's estimate; finally a burst
until the per-caller token bucket answers 429 (run last: it drains the bucket).
Exits 1 if any check fails.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
import uuid
from typing import Any

PASS, FAIL = "PASS", "FAIL"


def _call(
    base: str,
    method: str,
    path: str,
    *,
    token: str | None = None,
    body: bytes | None = None,
    key: str | None = None,
) -> tuple[int, dict[str, str], Any]:
    req = urllib.request.Request(base + path, data=body, method=method)  # noqa: S310
    if body is not None:
        req.add_header("Content-Type", "application/json")
    if token is not None:
        req.add_header("Authorization", f"Bearer {token}")
    if key is not None:
        req.add_header("Idempotency-Key", key)
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:  # noqa: S310
            status, headers, raw = resp.status, dict(resp.headers.items()), resp.read()
    except urllib.error.HTTPError as exc:
        status, headers, raw = exc.code, dict(exc.headers.items()), exc.read()
    headers = {k.lower(): v for k, v in headers.items()}
    try:
        return status, headers, json.loads(raw) if raw else None
    except json.JSONDecodeError:
        return status, headers, raw.decode("utf-8", "replace")[:200]


def _run_body(task: str = "Rewrite formally: hey team, meeting moved to 3.", **extra: Any) -> bytes:
    payload = {"task": task, "mode": "full", "caller_task_category": "text_rewrite"}
    payload["run_budget_cap_usd"] = "1.00"
    payload.update(extra)
    return json.dumps(payload).encode()


def _code(body: Any) -> str | None:
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        code = body["error"].get("code")
        return str(code) if code is not None else None
    return None


def main() -> int:  # noqa: PLR0915 - one linear checklist, read top to bottom
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--mode", choices=("mock", "live"), required=True)
    args = parser.parse_args()
    token = os.environ.get("MERIDIAN_SMOKE_TOKEN")
    if not token:
        print("set MERIDIAN_SMOKE_TOKEN to a configured caller's bearer token", file=sys.stderr)
        return 2
    base = args.base_url.rstrip("/")
    results: list[tuple[str, str, str]] = []

    def record(check_id: str, ok: bool, detail: str) -> None:
        results.append((check_id, PASS if ok else FAIL, detail))

    status, headers, body = _call(base, "GET", "/health/live")
    record("LIVE", status == 200 and body == {"status": "ok"}, f"/health/live -> {status}")

    status, _, body = _call(base, "GET", "/health/ready")
    record("READY-401", status == 401, f"/health/ready without auth -> {status}")
    status, _, body = _call(base, "GET", "/health/ready", token=token)
    checks = body.get("checks") if isinstance(body, dict) else None
    want = (
        {"accepting_runs": "yes", "database": "ok", "gateway": "ok"}
        if args.mode == "live"
        else {"accepting_runs": "yes", "database": "skipped_mock", "gateway": "mock"}
    )
    record("READY", status == 200 and checks == want, f"/health/ready -> {status} {checks}")

    key = f"smoke-{uuid.uuid4().hex}"
    status, headers, body = _call(base, "POST", "/v1/runs", body=_run_body(), key=key)
    record(
        "AUTH-401",
        status == 401 and _code(body) == "unauthorized" and "www-authenticate" in headers,
        f"no bearer -> {status} {_code(body)}",
    )

    big = _run_body(task="x" * 300_000)
    status, _, body = _call(base, "POST", "/v1/runs", token=token, body=big, key=key)
    record(
        "BODY-413",
        status == 413 and _code(body) == "body_too_large",
        f"{len(big)} B -> {status} {_code(body)}",
    )

    meta = _run_body(metadata={"allow_categories": "text_rewrite"})
    status, _, body = _call(base, "POST", "/v1/runs", token=token, body=meta, key=key)
    record(
        "META-422",
        status == 422 and _code(body) == "invalid_request",
        f"allow_categories -> {status}",
    )

    status, headers, first = _call(base, "POST", "/v1/runs", token=token, body=_run_body(), key=key)
    run_status = first.get("status") if isinstance(first, dict) else None
    cost = first.get("cost") if isinstance(first, dict) else None
    record(
        "RUN-200",
        status == 200 and run_status == "ok",
        f"run -> {status} status={run_status} cost={json.dumps(cost)}",
    )

    status, headers, again = _call(base, "POST", "/v1/runs", token=token, body=_run_body(), key=key)
    record(
        "REPLAY",
        status == 200 and headers.get("idempotency-replayed") == "true" and again == first,
        f"replay -> {status} Idempotency-Replayed={headers.get('idempotency-replayed')}",
    )

    other = _run_body(task="A different task under the same key.")
    status, _, body = _call(base, "POST", "/v1/runs", token=token, body=other, key=key)
    record(
        "CONFLICT-409",
        status == 409 and _code(body) == "idempotency_conflict",
        f"same key, new body -> {status} {_code(body)}",
    )

    if args.mode == "live":
        tiny = _run_body(run_budget_cap_usd="0.00000001")
        status, _, body = _call(
            base, "POST", "/v1/runs", token=token, body=tiny, key=f"smoke-{uuid.uuid4().hex}"
        )
        record(
            "BUDGET-402",
            status == 402 and _code(body) == "budget_exceeded",
            f"run cap 0.00000001 -> {status} {_code(body)}",
        )

        # U32: the provider omits usage, LiteLLM answers with fabricated zero usage.
        # The app must NOT settle that at $0: cost stays uncertain.
        no_usage = _run_body(task="Rewrite formally: SMOKE_NO_USAGE meeting moved to 3.")
        status, _, body = _call(
            base, "POST", "/v1/runs", token=token, body=no_usage, key=f"smoke-{uuid.uuid4().hex}"
        )
        miss_cost = body.get("cost") if isinstance(body, dict) else None
        record(
            "USAGE-MISS",
            isinstance(miss_cost, dict)
            and miss_cost.get("reconciliation_status") == "uncertain"
            and miss_cost.get("actual_reported_usd") in (None, "0.00000000")
            and float(miss_cost.get("uncertain_usd") or 0) > 0,
            f"no upstream usage -> {status} cost={json.dumps(miss_cost)}",
        )

    limited = None
    for n in range(1, 40):
        status, headers, body = _call(
            base, "POST", "/v1/runs", token=token, body=b"{}", key="smoke-burst-0000000001"
        )
        if status == 429:
            limited = (n, headers.get("retry-after"), _code(body))
            break
    record(
        "RATE-429",
        limited is not None and limited[2] == "rate_limited",
        f"burst -> 429 after {limited and limited[0]} requests,"
        f" Retry-After={limited and limited[1]}",
    )

    for check_id, outcome, detail in results:
        print(f"[{outcome}] {check_id:12} {detail}")
    return 1 if any(outcome == FAIL for _, outcome, _ in results) else 0


if __name__ == "__main__":
    sys.exit(main())
