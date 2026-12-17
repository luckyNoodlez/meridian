"""Idempotency-Key protocol helpers (spec 6.4).

* Keys are 16-128 chars of ``[A-Za-z0-9._-]`` (required in live API mode,
  optional for the CLI mock).
* ``request_hash`` = SHA-256 of the canonical JSON of the validated request:
  sorted keys, compact separators, UTF-8, money as fixed-point strings.
* The atomic claim / replay / conflict logic lives in the stores
  (``MockStore.start_run`` and ``PostgresRunStore.start_run``), which share
  ``IdempotencyClaim`` and the outcome types below.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any, Final

from meridian.errors import InvalidRequestError
from meridian.schemas.requests import PipelineRequest

IDEMPOTENCY_KEY_PATTERN: Final = re.compile(r"^[A-Za-z0-9._-]{16,128}$")
# [A] Lease on an in-progress key. Longer than the longest run deadline (360 s)
# so a live run never loses its key; an expired lease means the worker died.
DEFAULT_IDEMPOTENCY_LEASE_S: Final = 420.0
IN_PROGRESS_RETRY_AFTER_S: Final = 5


def validate_idempotency_key(key: str) -> str:
    if not isinstance(key, str) or not IDEMPOTENCY_KEY_PATTERN.fullmatch(key):
        raise InvalidRequestError(
            "Idempotency-Key must be 16-128 characters of letters, digits, '.', '_' or '-'."
        )
    return key


def canonical_json(value: Any) -> str:
    """Deterministic JSON: sorted keys, no whitespace, non-ASCII kept as UTF-8."""
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def request_hash(request: PipelineRequest) -> str:
    payload = request.model_dump(mode="json")
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class IdempotencyClaim:
    """What a caller presents: its key plus the hash of the request body."""

    idempotency_key: str
    request_hash: str

    def __post_init__(self) -> None:
        validate_idempotency_key(self.idempotency_key)
        if not re.fullmatch(r"[a-f0-9]{64}", self.request_hash):
            raise InvalidRequestError("request_hash must be a SHA-256 hex digest.")
