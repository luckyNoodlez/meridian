"""Live single-attempt gateway client for the stateless LiteLLM proxy (Gate 5).

``LiteLLMClient.complete()`` sends exactly ONE ``POST {LITELLM_BASE_URL}/chat/completions``
(OpenAI-compatible, non-streaming) and either returns a ``GatewayResponse`` or
raises a classified ``GatewayError``. It never retries, never sleeps and never
picks another alias: ``execution/attempts.py`` is the single retry owner
(spec 1.4 / 5.2), and the proxy runs with ``num_retries: 0`` and no fallbacks.

Rules enforced here:

* Timeout: the attempt layer passes ``GatewayRequest.timeout_s``, already
  clamped by ``RunDeadline.attempt_timeout`` to
  ``min(tier_timeout, remaining - 2 s)``. The client enforces it twice: as the
  httpx per-phase timeout AND as a total wall-clock bound (``asyncio.timeout``),
  so a slow-drip body cannot outlive the attempt. It is also capped at
  ``MAX_ATTEMPT_TIMEOUT_S`` (below the 120 s reservation-reaper TTL).
* No hidden retries: httpx transport ``retries=0``, redirects not followed,
  ``trust_env=False`` (no proxy / netrc from the environment).
* Secrets: the master key is a ``SecretStr`` read only to build the
  ``Authorization`` header of each request; it is never stored on the httpx
  client, never in ``repr`` and never in an error. Errors are fixed strings
  built OUTSIDE any ``except`` block, so they carry no ``__cause__`` /
  ``__context__`` (httpx exceptions hold the request, including its headers).
  Non-2xx bodies (provider error payloads) are never read. Logs carry IDs,
  status, latency and reason codes only: no prompt, no model output, no key.
* Never forwarded: ``user`` or any caller-supplied field, base URL or model ID
  (spec 7). The ``model`` sent is always the logical alias (``l1-primary`` ...).

Classification (consumed by ``GatewayError.retryable`` / ``alias_specific``):

=====================  ==========  =========  ==============  =======================
outcome                kind        retryable  alias-specific  fail-closed code
=====================  ==========  =========  ==============  =======================
timeout (any phase)    timeout     yes        no              tier_exhausted
connect/reset/proto.   transport   yes        no              tier_exhausted
HTTP 408 / 429 / 5xx   http        yes        no              tier_exhausted
HTTP 401 / 403 / 404   http        no         yes             tier_exhausted
other HTTP 4xx / 3xx   http        no         no              tier_exhausted
2xx unusable envelope  malformed   no         no              schema_validation_failed
=====================  ==========  =========  ==============  =======================

``Retry-After`` (delta-seconds or HTTP-date) is parsed on every non-2xx answer.

Usage and cost extraction (verify per provider before live spend [U32]):
``usage.prompt_tokens`` / ``usage.completion_tokens`` become input/output
tokens (missing or invalid => ``None`` => the attempt settles uncertain unless
the alias is ``is_free``); the ``x-litellm-response-cost`` header becomes
``reported_cost_usd``. ``x-litellm-attempted-retries``,
``x-litellm-attempted-fallbacks`` and ``x-litellm-model-group`` are checked
against the no-hidden-retry contract; a violation is reported as
``gateway_anomaly`` (cost then settles uncertain). Header names follow the
LiteLLM proxy "Response Headers" docs (retrieved 2026-12-17).

[V Gate 6] Observed on the pinned image (LiteLLM v1.108.32, smoke run against a
stub provider): success responses carry ``x-litellm-attempted-retries: 0``,
``x-litellm-attempted-fallbacks: 0`` and ``x-litellm-model-group: <alias>``;
usage fields (incl. reasoning / cached details) pass through unchanged; when
the provider omits usage the proxy returns a FABRICATED all-zero usage object.
So zero prompt tokens (or zero completion tokens with non-empty content) are
treated as missing usage, and the cost header (derived from that usage) is only
trusted together with real counts: such attempts settle ``uncertain``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from typing import ClassVar, Final
from urllib.parse import urlsplit

import httpx
from pydantic import SecretStr

from meridian.budgets.estimates import MAX_LEDGER_USD, quantize_usd
from meridian.errors import ConfigurationError
from meridian.execution.client import (
    ALIAS_SPECIFIC_STATUSES,
    AsyncGatewayClient,
    GatewayError,
    GatewayRequest,
    GatewayResponse,
)

logger = logging.getLogger("meridian.gateway")

CHAT_COMPLETIONS_PATH: Final = "/chat/completions"
MAX_ATTEMPT_TIMEOUT_S: Final = 110.0  # < reaper TTL (120 s): a live call is never reaped
MAX_RESPONSE_BYTES: Final = 4 * 1024 * 1024  # largest tier output is 4096 tokens
MAX_RETRY_AFTER_S: Final = 86_400.0
MAX_TOKEN_COUNT: Final = 1_000_000_000
DEFAULT_MAX_CONNECTIONS: Final = 32
LIVELINESS_PATH: Final = "/health/liveliness"
HTTP_OK: Final = 200

HEADER_RETRY_AFTER: Final = "retry-after"
HEADER_RESPONSE_COST: Final = "x-litellm-response-cost"
HEADER_ATTEMPTED_RETRIES: Final = "x-litellm-attempted-retries"
HEADER_ATTEMPTED_FALLBACKS: Final = "x-litellm-attempted-fallbacks"
HEADER_MODEL_GROUP: Final = "x-litellm-model-group"
HEADER_MODEL_API_BASE: Final = "x-litellm-model-api-base"

_HTTP_STATUS_MIN: Final = 100
_HTTP_STATUS_MAX: Final = 599
_HTTP_OK_MIN: Final = 200
_HTTP_OK_MAX: Final = 299
_MODEL_ID: Final = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,199}$")
_HOSTNAME: Final = re.compile(r"^[a-z0-9][a-z0-9.-]{0,63}$")
_COUNT: Final = re.compile(r"^[0-9]{1,9}$")
_DELTA_SECONDS: Final = re.compile(r"^[0-9]{1,9}(?:\.[0-9]{1,6})?$")
_ABSENT_HEADER_VALUES: Final = frozenset({"", "none", "null"})


# --------------------------------------------------------------------------- parsing
def parse_retry_after(value: str | None, *, now: datetime) -> float | None:
    """Seconds to wait from a ``Retry-After`` value, or ``None`` if unusable.

    Accepts delta-seconds (``"2"``, also ``"1.5"``) and HTTP-dates (RFC 9110);
    dates in the past mean 0. The result is clamped to ``[0, MAX_RETRY_AFTER_S]``.
    Whether it is honoured is the attempt layer's decision (spec 5.2).
    """
    if value is None:
        return None
    text = value.strip()
    if not text:
        return None
    if _DELTA_SECONDS.match(text):
        seconds = float(text)
    else:
        try:
            when = parsedate_to_datetime(text)
        except (TypeError, ValueError, IndexError, OverflowError):
            return None
        if when.tzinfo is None:  # "-0000" zone: HTTP-dates are always GMT
            when = when.replace(tzinfo=UTC)
        seconds = (when - now).total_seconds()
    if not math.isfinite(seconds):
        return None
    return min(max(0.0, seconds), MAX_RETRY_AFTER_S)


def parse_cost_header(value: str | None) -> Decimal | None:
    """Non-negative Decimal USD (rounded UP to 8 dp) or ``None``. Never float."""
    if value is None or value.strip().lower() in _ABSENT_HEADER_VALUES:
        return None
    try:
        cost = Decimal(value.strip())
    except InvalidOperation:
        return None
    if not cost.is_finite() or cost < 0 or cost > MAX_LEDGER_USD:
        return None
    return quantize_usd(cost)


def _token_count(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 0 <= value <= MAX_TOKEN_COUNT else None


def _safe_model(value: object) -> str:
    return value if isinstance(value, str) and _MODEL_ID.match(value) else "unknown"


def _provider_host(value: str | None) -> str:
    """Hostname of the deployment's API base (never path, query or userinfo)."""
    if not value:
        return "unknown"
    try:
        host = urlsplit(value.strip()).hostname
    except ValueError:
        return "unknown"
    return host if host is not None and _HOSTNAME.match(host) else "unknown"


def _gateway_anomaly(headers: Mapping[str, str], alias: str) -> str | None:
    """Reason code when the proxy did more than one call for us, else ``None``."""
    for name, code in (
        (HEADER_ATTEMPTED_RETRIES, "gateway_hidden_retry"),
        (HEADER_ATTEMPTED_FALLBACKS, "gateway_hidden_fallback"),
    ):
        raw = headers.get(name)
        if raw is None or raw.strip().lower() in _ABSENT_HEADER_VALUES:
            continue
        text = raw.strip()
        if not _COUNT.match(text) or int(text) != 0:
            return code  # unparsable counts are treated as a violation (fail safe)
    group = headers.get(HEADER_MODEL_GROUP)
    if group is not None and group.strip() and group.strip() != alias:
        return "gateway_model_group_mismatch"
    return None


@dataclass(frozen=True, slots=True)
class _Envelope:
    content: str
    actual_model: str
    input_tokens: int | None
    output_tokens: int | None


def _parse_envelope(raw: bytes) -> _Envelope | None:
    """The OpenAI-compatible fields MERIDIAN needs, or ``None`` if unusable."""
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):  # JSONDecodeError and UnicodeDecodeError
        return None
    if not isinstance(data, dict):
        return None
    choices = data.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        return None
    message = choices[0].get("message")
    if not isinstance(message, dict):
        return None
    content = message.get("content")
    if not isinstance(content, str):  # null (refusal / tool call) or content parts
        return None
    usage = data.get("usage")
    usage_map = usage if isinstance(usage, dict) else {}
    input_tokens = _token_count(usage_map.get("prompt_tokens"))
    output_tokens = _token_count(usage_map.get("completion_tokens"))
    if not input_tokens or (output_tokens == 0 and content):
        # [V Gate 6, LiteLLM v1.108.32] When the provider omits usage, the proxy
        # returns a FABRICATED {"prompt_tokens": 0, "completion_tokens": 0}.
        # A real call always has >= 1 prompt token, and non-empty content has
        # >= 1 completion token: zero counts mean "unknown", never "$0".
        input_tokens = output_tokens = None
    return _Envelope(
        content=content,
        actual_model=_safe_model(data.get("model")),
        input_tokens=input_tokens,
        output_tokens=output_tokens,
    )


def _validated_endpoint(base_url: str) -> str:
    try:
        parts = urlsplit(base_url.strip())
        _ = parts.port  # raises ValueError on a malformed port
    except ValueError:
        raise ConfigurationError("LITELLM_BASE_URL is not a valid URL") from None
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        raise ConfigurationError("LITELLM_BASE_URL must be an http(s) URL with a host")
    if parts.username or parts.password or parts.query or parts.fragment:
        raise ConfigurationError("LITELLM_BASE_URL must not contain credentials, query or fragment")
    return f"{parts.scheme}://{parts.netloc}{parts.path.rstrip('/')}{CHAT_COMPLETIONS_PATH}"


# --------------------------------------------------------------------------- client
class LiteLLMClient(AsyncGatewayClient):
    """One HTTP call per ``complete()`` to the stateless LiteLLM proxy."""

    is_mock: ClassVar[bool] = False

    def __init__(
        self,
        *,
        base_url: str,
        api_key: SecretStr,
        transport: httpx.AsyncBaseTransport | None = None,
        max_connections: int = DEFAULT_MAX_CONNECTIONS,
        max_timeout_s: float = MAX_ATTEMPT_TIMEOUT_S,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._endpoint = _validated_endpoint(base_url)
        key = api_key.get_secret_value()
        if not key.strip() or any(ch in key for ch in "\r\n\x00"):
            raise ConfigurationError("LITELLM_MASTER_KEY is empty or malformed")
        if not (0 < max_timeout_s <= MAX_ATTEMPT_TIMEOUT_S):
            raise ConfigurationError("max_timeout_s must be within (0, MAX_ATTEMPT_TIMEOUT_S]")
        if max_connections < 1:
            raise ConfigurationError("max_connections must be >= 1")
        self._api_key = api_key
        self._max_timeout_s = max_timeout_s
        self._now = now
        self._monotonic = monotonic
        self._http = httpx.AsyncClient(
            transport=transport
            or httpx.AsyncHTTPTransport(
                retries=0,  # the application is the single retry owner
                limits=httpx.Limits(
                    max_connections=max_connections,
                    max_keepalive_connections=max_connections,
                ),
            ),
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(max_timeout_s),
        )

    def __repr__(self) -> str:  # endpoint only: never the key
        return f"LiteLLMClient(endpoint={self._endpoint!r})"

    async def check_health(self, *, timeout_s: float) -> bool:
        """GET ``/health/liveliness`` on the proxy: process liveness only.

        Never ``/health``, which probes every configured (paid) model. No auth
        header is sent (the liveliness route needs none [V U10]). Never raises.
        """
        url = self._endpoint.removesuffix(CHAT_COMPLETIONS_PATH) + LIVELINESS_PATH
        try:
            async with asyncio.timeout(timeout_s):
                response = await self._http.get(url, timeout=timeout_s)
        except (TimeoutError, httpx.HTTPError):
            return False
        return response.status_code == HTTP_OK

    @property
    def endpoint(self) -> str:
        return self._endpoint

    async def aclose(self) -> None:
        await self._http.aclose()

    def _clamp_timeout(self, timeout_s: float) -> float:
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            # The attempt layer never asks for this; refuse instead of hanging.
            raise GatewayError("timeout")
        return min(timeout_s, self._max_timeout_s)

    async def complete(self, request: GatewayRequest) -> GatewayResponse:
        timeout_s = self._clamp_timeout(request.timeout_s)
        payload = {
            "model": request.alias,
            "messages": [{"role": m.role, "content": m.content} for m in request.messages],
            "max_tokens": request.max_output_tokens,
            "stream": False,
        }
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        started = self._monotonic()
        outcome: GatewayResponse | GatewayError
        try:
            async with asyncio.timeout(timeout_s):
                outcome = await self._send(request, body, timeout_s)
        except (TimeoutError, httpx.TimeoutException):
            outcome = GatewayError("timeout")
        except httpx.HTTPError:  # connect/read/write/protocol errors, decoding errors
            outcome = GatewayError("transport")
        # Raised here, outside the except blocks: no httpx exception (which holds
        # the request and its Authorization header) is ever chained to it.
        self._log(request, outcome, started)
        if isinstance(outcome, GatewayError):
            raise outcome
        return outcome

    async def _send(
        self, request: GatewayRequest, body: bytes, timeout_s: float
    ) -> GatewayResponse | GatewayError:
        headers = {
            "Authorization": f"Bearer {self._api_key.get_secret_value()}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        async with self._http.stream(
            "POST",
            self._endpoint,
            content=body,
            headers=headers,
            timeout=httpx.Timeout(timeout_s),
        ) as response:
            status = response.status_code
            if not (_HTTP_STATUS_MIN <= status <= _HTTP_STATUS_MAX):
                return GatewayError("transport")  # not HTTP as we know it
            if not (_HTTP_OK_MIN <= status <= _HTTP_OK_MAX):
                # The body (provider error payload) is deliberately never read.
                return GatewayError(
                    "http",
                    http_status=status,
                    retry_after_s=parse_retry_after(
                        response.headers.get(HEADER_RETRY_AFTER), now=self._now()
                    ),
                    alias_specific=status in ALIAS_SPECIFIC_STATUSES,
                )
            raw = await _read_capped(response)
            envelope = _parse_envelope(raw) if raw is not None else None
            if envelope is None:
                return GatewayError("malformed", http_status=status)
            return GatewayResponse(
                content=envelope.content,
                actual_model=envelope.actual_model,
                provider=_provider_host(response.headers.get(HEADER_MODEL_API_BASE)),
                http_status=status,
                input_tokens=envelope.input_tokens,
                output_tokens=envelope.output_tokens,
                # The proxy computes this header from the usage it returns, so it
                # is only trusted alongside real (non-zero) usage counts.
                reported_cost_usd=(
                    parse_cost_header(response.headers.get(HEADER_RESPONSE_COST))
                    if envelope.input_tokens is not None
                    else None
                ),
                gateway_anomaly=_gateway_anomaly(response.headers, request.alias),
            )

    def _log(
        self, request: GatewayRequest, outcome: GatewayResponse | GatewayError, started: float
    ) -> None:
        fields: dict[str, object] = {
            "attempt_id": request.attempt_id,
            "tier": request.tier,
            "alias": request.alias,
            "latency_ms": max(0, round((self._monotonic() - started) * 1000)),
        }
        if isinstance(outcome, GatewayError):
            fields.update(outcome=outcome.reason, http_status=outcome.http_status)
            logger.info("gateway_call_failed", extra=fields)
            return
        fields.update(
            outcome="ok",
            http_status=outcome.http_status,
            input_tokens=outcome.input_tokens,
            output_tokens=outcome.output_tokens,
        )
        logger.info("gateway_call", extra=fields)
        if outcome.gateway_anomaly is not None:
            logger.warning(
                "gateway_contract_violation", extra={**fields, "anomaly": outcome.gateway_anomaly}
            )


async def _read_capped(response: httpx.Response) -> bytes | None:
    """The (decoded) body, or ``None`` once it exceeds ``MAX_RESPONSE_BYTES``."""
    declared = response.headers.get("content-length")
    text = declared.strip() if declared is not None else ""
    if _COUNT.match(text) is None and text.isascii() and text.isdigit():
        return None  # more than 9 digits: certainly above the cap
    if _COUNT.match(text) and int(text) > MAX_RESPONSE_BYTES:
        return None
    chunks: list[bytes] = []
    size = 0
    async for chunk in response.aiter_bytes():
        size += len(chunk)
        if size > MAX_RESPONSE_BYTES:
            return None
        chunks.append(chunk)
    return b"".join(chunks)
