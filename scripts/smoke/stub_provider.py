"""Stub OpenAI-compatible provider for the Gate 6 LiteLLM smoke run (NOT a model).

Runs inside the smoke compose stack (``docker/compose.smoke.yaml``) on the
``provider_egress`` network, where the real pinned LiteLLM image sends its
upstream calls (``api_base`` in ``scripts/smoke/litellm.smoke.config.yaml``).
It counts every request it receives, so the smoke checks can prove how many
upstream calls one proxy call caused (zero hidden retries / fallbacks).

Behaviour, chosen by a marker in the last user message:

=====================  ========================================================
marker                 answer
=====================  ========================================================
SMOKE_FAIL_500         HTTP 500
SMOKE_FAIL_429         HTTP 429 (Retry-After: 1)
SMOKE_NO_USAGE         200 without a ``usage`` object
SMOKE_RICH_USAGE       200 with reasoning/cached token details
(Meridian prompt)      200 with the deterministic MockClient output for the tier
(anything else)        200 with ``stub-ok``
=====================  ========================================================

Endpoints: ``POST /v1/chat/completions``, ``GET /stats``, ``POST /stats/reset``,
``GET /health``. Request text is never logged or stored; only model names,
body keys and a SHA-256 prefix of the Authorization header are kept.
"""

from __future__ import annotations

import hashlib
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from meridian.context.prompts import ChatMessage, parse_prompt
from meridian.execution.client import GatewayRequest, default_mock_response
from meridian.schemas.common import TierName

_LOCK = threading.Lock()
_STATS: dict[str, Any] = {"total": 0, "by_model": {}, "requests": []}
_TIERS: dict[str, TierName] = {"l1": "l1", "l2": "l2", "l3": "l3", "l4": "l4"}


def _record(model: str, body: dict[str, Any], auth: str | None, marker: str) -> None:
    with _LOCK:
        _STATS["total"] += 1
        _STATS["by_model"][model] = _STATS["by_model"].get(model, 0) + 1
        _STATS["requests"].append(
            {
                "model": model,
                "keys": sorted(body),
                "has_user_field": "user" in body,
                "auth_sha256_16": hashlib.sha256((auth or "").encode()).hexdigest()[:16],
                "marker": marker,
            }
        )


def _marker(messages: list[dict[str, Any]]) -> str:
    users = [m for m in messages if m.get("role") == "user"]
    text = str(users[-1].get("content", "")) if users else ""
    for marker in ("SMOKE_FAIL_500", "SMOKE_FAIL_429", "SMOKE_NO_USAGE", "SMOKE_RICH_USAGE"):
        if marker in text:
            return marker
    return "none"


def _content(model: str, messages: list[dict[str, Any]], max_tokens: int) -> str:
    """MockClient output for a Meridian prompt (tier from 'stub-l2-primary'), else 'stub-ok'."""
    tier = _TIERS.get(model.removeprefix("stub-")[:2])
    if tier is None:
        return "stub-ok"
    chat = tuple(ChatMessage(str(m["role"]), str(m["content"])) for m in messages)  # type: ignore[arg-type]
    try:
        prompt = parse_prompt(chat)
    except (ValueError, KeyError, StopIteration, json.JSONDecodeError):
        return "stub-ok"
    request = GatewayRequest(
        attempt_id="stub",
        tier=tier,
        alias=model,
        messages=chat,
        max_output_tokens=max_tokens,
        timeout_s=1.0,
    )
    return default_mock_response(request, prompt)


class Handler(BaseHTTPRequestHandler):
    server_version = "meridian-stub-provider"

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - stdlib signature
        return  # never log request lines

    def _send(self, status: int, payload: Any, headers: dict[str, str] | None = None) -> None:
        raw = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        if self.path == "/stats":
            with _LOCK:
                self._send(200, _STATS)
        elif self.path == "/health":
            self._send(200, {"status": "ok"})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b""
        if self.path == "/stats/reset":
            with _LOCK:
                _STATS.update(total=0, by_model={}, requests=[])
            self._send(200, {"reset": True})
            return
        if self.path not in ("/v1/chat/completions", "/chat/completions"):
            self._send(404, {"error": "not found"})
            return
        body = json.loads(raw or b"{}")
        model = str(body.get("model", ""))
        messages = list(body.get("messages", []))
        marker = _marker(messages)
        _record(model, body, self.headers.get("Authorization"), marker)
        if marker == "SMOKE_FAIL_500":
            self._send(500, {"error": {"message": "stub failure", "type": "server_error"}})
            return
        if marker == "SMOKE_FAIL_429":
            self._send(
                429,
                {"error": {"message": "stub rate limit", "type": "rate_limit"}},
                {"Retry-After": "1"},
            )
            return
        content = _content(model, messages, int(body.get("max_tokens") or 256))
        payload: dict[str, Any] = {
            "id": "chatcmpl-stub",
            "object": "chat.completion",
            "created": 1_766_000_000,
            "model": f"{model}-2026-12-01",
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": content},
                    "finish_reason": "stop",
                }
            ],
        }
        if marker == "SMOKE_RICH_USAGE":
            payload["usage"] = {
                "prompt_tokens": 1234,
                "completion_tokens": 321,
                "total_tokens": 1555,
                "prompt_tokens_details": {"cached_tokens": 1000},
                "completion_tokens_details": {"reasoning_tokens": 200},
            }
        elif marker != "SMOKE_NO_USAGE":
            payload["usage"] = {"prompt_tokens": 500, "completion_tokens": 100, "total_tokens": 600}
        self._send(200, payload)


def main() -> int:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8080
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)  # noqa: S104 - container-internal
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
