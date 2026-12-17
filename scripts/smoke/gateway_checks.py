"""Gate 6 gateway smoke checks against the REAL pinned LiteLLM image.

Runs inside the smoke stack (``smoke-runner`` in docker/compose.smoke.yaml),
which can reach ``litellm:4000`` (backend_internal) and the stub provider
(provider_egress). Every check calls the proxy exactly as Meridian does
(``POST /chat/completions`` with the master key and a logical alias) and then
asks the stub how many upstream requests that produced.

Checks (spec 10.2):
  U01        ``model: os.environ/L1_PRIMARY_MODEL`` is interpolated: the stub
             receives the env value (minus the ``openai/`` route prefix).
  U02        ``api_key: os.environ/L1_PRIMARY_API_KEY`` reaches the provider.
  U05        caching disabled: two identical calls -> two upstream requests.
  RETRY-500  num_retries: 0: one proxy call answered 500 upstream -> exactly
             one upstream request, no backup alias called.
  RETRY-429  same for an upstream 429.
  U32-usage  usage fields (incl. reasoning / cached details) as returned.
  U32-miss   upstream omits usage: what the proxy returns (must not be a
             fabricated count for Meridian to trust; recorded as OBSERVED).
  HEADERS    x-litellm-* headers Meridian relies on (attempted retries,
             model group, response cost).
  ALIAS      unknown alias -> 4xx with zero upstream requests.
  ROUTES     allowed_routes: an admin route is refused.

Prints one line per check and a JSON report; exits 1 if any check FAILs.
Never prints keys or prompt text.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from typing import Any

LITELLM = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
STUB = os.environ.get("STUB_URL", "http://stub-provider:8080").rstrip("/")
MASTER_KEY = os.environ["LITELLM_MASTER_KEY"]
L1_MODEL = os.environ["L1_PRIMARY_MODEL"]
L1_KEY = os.environ["L1_PRIMARY_API_KEY"]


@dataclass
class Check:
    check_id: str
    status: str  # PASS | FAIL | OBSERVED
    detail: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class Reply:
    status: int
    headers: dict[str, str]
    body: Any


def _http(
    method: str, url: str, payload: Any = None, headers: dict[str, str] | None = None
) -> Reply:
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, method=method)  # noqa: S310 - fixed internal URLs
    req.add_header("Content-Type", "application/json")
    for name, value in (headers or {}).items():
        req.add_header(name, value)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:  # noqa: S310
            raw = resp.read()
            status, hdrs = resp.status, {k.lower(): v for k, v in resp.headers.items()}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        status, hdrs = exc.code, {k.lower(): v for k, v in exc.headers.items()}
    try:
        body: Any = json.loads(raw) if raw else None
    except json.JSONDecodeError:
        body = raw.decode("utf-8", "replace")[:200]
    return Reply(status, hdrs, body)


def proxy(alias: str, text: str) -> Reply:
    payload = {
        "model": alias,
        "messages": [{"role": "user", "content": text}],
        "max_tokens": 64,
        "stream": False,
    }
    return _http(
        "POST",
        f"{LITELLM}/chat/completions",
        payload,
        {"Authorization": f"Bearer {MASTER_KEY}"},
    )


def stub_reset() -> None:
    _http("POST", f"{STUB}/stats/reset", {})


def stub_stats() -> dict[str, Any]:
    stats: dict[str, Any] = _http("GET", f"{STUB}/stats").body
    return stats


def _litellm_headers(reply: Reply) -> dict[str, str]:
    return {k: v for k, v in reply.headers.items() if k.startswith("x-litellm")}


def wait_ready(timeout_s: float = 120.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if _http("GET", f"{LITELLM}/health/liveliness").status == 200:
                return
        except OSError:
            pass
        time.sleep(2)
    raise SystemExit("litellm did not become live")


def check_u01_u02() -> list[Check]:
    stub_reset()
    reply = proxy("l1-primary", "hello from the smoke run")
    stats = stub_stats()
    expected_model = L1_MODEL.split("/", 1)[1] if "/" in L1_MODEL else L1_MODEL
    seen = [r["model"] for r in stats["requests"]]
    key_hash = hashlib.sha256(f"Bearer {L1_KEY}".encode()).hexdigest()[:16]
    auth_seen = [r["auth_sha256_16"] for r in stats["requests"]]
    u01 = reply.status == 200 and seen == [expected_model]
    u02 = reply.status == 200 and auth_seen == [key_hash]
    user_forwarded = any(r["has_user_field"] for r in stats["requests"])
    return [
        Check(
            "U01",
            "PASS" if u01 else "FAIL",
            f"proxy {reply.status}; upstream model(s) {seen}; expected [{expected_model!r}]",
            {"proxy_status": reply.status, "upstream_models": seen},
        ),
        Check(
            "U02",
            "PASS" if u02 else "FAIL",
            "upstream Authorization matched L1_PRIMARY_API_KEY"
            if u02
            else "upstream Authorization did not match L1_PRIMARY_API_KEY",
        ),
        Check(
            "USER-FIELD",
            "FAIL" if user_forwarded else "PASS",
            "no 'user' field forwarded upstream" if not user_forwarded else "'user' forwarded",
            {"upstream_body_keys": stats["requests"][0]["keys"] if stats["requests"] else []},
        ),
    ]


def check_u05() -> Check:
    stub_reset()
    first = proxy("l1-primary", "identical request for the cache check")
    second = proxy("l1-primary", "identical request for the cache check")
    total = stub_stats()["total"]
    ok = first.status == second.status == 200 and total == 2
    cache_headers = {
        k: v for k, v in second.headers.items() if "cache" in k and k.startswith("x-litellm")
    }
    return Check(
        "U05",
        "PASS" if ok else "FAIL",
        f"2 identical proxy calls -> {total} upstream request(s) (2 = no cache)",
        {"upstream_total": total, "second_cache_headers": cache_headers},
    )


def check_no_retry(marker: str, check_id: str) -> Check:
    stub_reset()
    reply = proxy("l1-primary", f"please fail {marker}")
    stats = stub_stats()
    ok = 400 <= reply.status < 600 and stats["total"] == 1
    return Check(
        check_id,
        "PASS" if ok else "FAIL",
        f"proxy {reply.status}; upstream requests {stats['total']} {stats['by_model']} "
        "(must be exactly 1, primary only)",
        {
            "proxy_status": reply.status,
            "upstream_by_model": stats["by_model"],
            "litellm_headers": _litellm_headers(reply),
        },
    )


def check_usage() -> list[Check]:
    stub_reset()
    rich = proxy("l1-primary", "usage please SMOKE_RICH_USAGE")
    usage = rich.body.get("usage") if isinstance(rich.body, dict) else None
    ok = (
        rich.status == 200
        and isinstance(usage, dict)
        and usage.get("prompt_tokens") == 1234
        and usage.get("completion_tokens") == 321
    )
    missing = proxy("l1-primary", "no usage please SMOKE_NO_USAGE")
    missing_usage = missing.body.get("usage") if isinstance(missing.body, dict) else None
    return [
        Check(
            "U32-usage",
            "PASS" if ok else "FAIL",
            "prompt/completion tokens passed through unchanged" if ok else "usage changed",
            {"usage": usage, "litellm_headers": _litellm_headers(rich)},
        ),
        Check(
            "U32-miss",
            "OBSERVED",
            f"upstream sent no usage; proxy {missing.status} returned usage={missing_usage!r}",
            {"usage": missing_usage, "litellm_headers": _litellm_headers(missing)},
        ),
    ]


def check_headers() -> Check:
    stub_reset()
    reply = proxy("l2-primary", "header check")
    hdrs = _litellm_headers(reply)
    group = hdrs.get("x-litellm-model-group")
    retries = hdrs.get("x-litellm-attempted-retries")
    fallbacks = hdrs.get("x-litellm-attempted-fallbacks")
    ok = reply.status == 200 and group == "l2-primary" and retries in (None, "0")
    ok = ok and fallbacks in (None, "0")
    return Check(
        "HEADERS",
        "PASS" if ok else "FAIL",
        f"model-group={group!r} attempted-retries={retries!r} attempted-fallbacks={fallbacks!r} "
        f"response-cost={hdrs.get('x-litellm-response-cost')!r}",
        {"litellm_headers": hdrs},
    )


def check_unknown_alias() -> Check:
    stub_reset()
    reply = proxy("l9-nonexistent", "unknown alias")
    total = stub_stats()["total"]
    ok = 400 <= reply.status < 500 and total == 0
    return Check(
        "ALIAS",
        "PASS" if ok else "FAIL",
        f"unknown alias -> proxy {reply.status}, upstream requests {total}",
    )


def check_routes() -> Check:
    reply = _http(
        "POST",
        f"{LITELLM}/key/generate",
        {},
        {"Authorization": f"Bearer {MASTER_KEY}"},
    )
    models = _http("GET", f"{LITELLM}/models", None, {"Authorization": f"Bearer {MASTER_KEY}"})
    ok = reply.status >= 400
    return Check(
        "ROUTES",
        "PASS" if ok else "FAIL",
        f"POST /key/generate -> {reply.status} (must be refused); GET /models -> {models.status}",
    )


def main() -> int:
    wait_ready()
    checks: list[Check] = []
    checks += check_u01_u02()
    checks.append(check_u05())
    checks.append(check_no_retry("SMOKE_FAIL_500", "RETRY-500"))
    checks.append(check_no_retry("SMOKE_FAIL_429", "RETRY-429"))
    checks += check_usage()
    checks.append(check_headers())
    checks.append(check_unknown_alias())
    checks.append(check_routes())
    for c in checks:
        print(f"[{c.status:8}] {c.check_id:10} {c.detail}")
    print("REPORT " + json.dumps([asdict(c) for c in checks], sort_keys=True))
    return 1 if any(c.status == "FAIL" for c in checks) else 0


if __name__ == "__main__":
    sys.exit(main())
