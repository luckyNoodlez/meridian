"""Bearer-token authentication and coarse process-local admission control.

* ``CallerAuthenticator``: ``Authorization: Bearer <token>`` is hashed with
  SHA-256 and compared with ``hmac.compare_digest`` against EVERY configured
  ``MERIDIAN_CALLER_KEY_HASHES`` entry (no early exit, so timing does not
  reveal which entry matched). Only hashes are held; raw tokens are never
  stored, logged or echoed. The caller identity and daily cap come from the
  server-side entry, never from the request (spec 7).
* ``TokenBucketLimiter``: per-caller token bucket (``policy.concurrency``
  ``per_caller_tokens_per_minute`` / ``per_caller_burst``). Buckets exist only
  for authenticated callers, so memory is bounded by the configured callers.
* ``InflightLimiter``: non-blocking cap on concurrent runs
  (``policy.concurrency.max_inflight_runs``). A full server answers 429 at
  once instead of queueing work behind the run deadline.

All three are process-local by design (no Redis in v1.0): with N workers the
effective limits are N times larger. [D]
"""

from __future__ import annotations

import hashlib
import hmac
import math
import re
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Final

from meridian.config import CallerKeyEntry
from meridian.errors import ConfigurationError, RateLimitedError, UnauthorizedError
from meridian.schemas.requests import CallerIdentity

# RFC 6750 b64token alphabet, bounded length. Anything else is rejected
# before hashing so odd bytes never reach logs or comparisons.
_TOKEN: Final = re.compile(r"^[A-Za-z0-9\-._~+/]{16,512}=*$")
_BEARER_PREFIX: Final = "bearer "


def hash_token(token: str) -> str:
    """SHA-256 hex of a bearer token: the form stored in MERIDIAN_CALLER_KEY_HASHES."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


class CallerAuthenticator:
    def __init__(self, entries: Sequence[CallerKeyEntry]) -> None:
        if not entries:
            raise ConfigurationError(
                "the HTTP API requires MERIDIAN_CALLER_KEY_HASHES (at least one caller)"
            )
        self._entries = tuple(entries)
        self._digests = tuple(bytes.fromhex(e.key_sha256) for e in self._entries)

    def __repr__(self) -> str:  # caller ids only, never hashes
        return f"CallerAuthenticator(callers={[e.caller_id for e in self._entries]!r})"

    def authenticate(self, authorization: str | None) -> CallerIdentity:
        """Resolve the caller or raise ``UnauthorizedError`` (401). Never echoes input."""
        if authorization is None or not authorization[: len(_BEARER_PREFIX)].lower() == (
            _BEARER_PREFIX
        ):
            raise UnauthorizedError()
        token = authorization[len(_BEARER_PREFIX) :].strip()
        if not _TOKEN.fullmatch(token):
            raise UnauthorizedError()
        presented = hashlib.sha256(token.encode("ascii")).digest()
        matched: CallerKeyEntry | None = None
        for entry, digest in zip(self._entries, self._digests, strict=True):
            if hmac.compare_digest(presented, digest) and matched is None:
                matched = entry
        if matched is None:
            raise UnauthorizedError()
        return CallerIdentity(caller_id=matched.caller_id, daily_cap_usd=matched.daily_cap_usd)


@dataclass(slots=True)
class _Bucket:
    tokens: float
    updated: float


class TokenBucketLimiter:
    """Per-caller token bucket. ``check`` spends one token or raises 429."""

    def __init__(
        self,
        *,
        tokens_per_minute: int,
        burst: int,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if tokens_per_minute < 1 or burst < 1:
            raise ConfigurationError("rate limits must be >= 1")
        self._rate_per_s = tokens_per_minute / 60.0
        self._burst = float(burst)
        self._monotonic = monotonic
        self._buckets: dict[str, _Bucket] = {}

    def check(self, caller_id: str) -> None:
        now = self._monotonic()
        bucket = self._buckets.get(caller_id)
        if bucket is None:
            bucket = self._buckets[caller_id] = _Bucket(tokens=self._burst, updated=now)
        elapsed = max(0.0, now - bucket.updated)
        bucket.tokens = min(self._burst, bucket.tokens + elapsed * self._rate_per_s)
        bucket.updated = now
        if bucket.tokens >= 1.0:
            bucket.tokens -= 1.0
            return
        wait_s = (1.0 - bucket.tokens) / self._rate_per_s
        raise RateLimitedError(retry_after_s=max(1, math.ceil(wait_s)))


class InflightLimiter:
    """Non-blocking concurrency cap (asyncio is single-threaded: a counter suffices)."""

    def __init__(self, *, max_inflight: int, retry_after_s: int) -> None:
        if max_inflight < 1:
            raise ConfigurationError("max_inflight_runs must be >= 1")
        self._max = max_inflight
        self._retry_after_s = retry_after_s
        self._inflight = 0

    @property
    def inflight(self) -> int:
        return self._inflight

    @contextmanager
    def slot(self) -> Iterator[None]:
        if self._inflight >= self._max:
            raise RateLimitedError(
                "The server is at capacity; retry later.", retry_after_s=self._retry_after_s
            )
        self._inflight += 1
        try:
            yield
        finally:
            self._inflight -= 1


__all__ = [
    "CallerAuthenticator",
    "InflightLimiter",
    "TokenBucketLimiter",
    "hash_token",
]
