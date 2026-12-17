"""Typed MeridianError hierarchy and the canonical error-code -> HTTP mapping.

Every error carries a *safe* client-facing message. Raise sites must never pass
raw prompts, model output, secrets, headers or exception text from third-party
libraries into these messages.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import ClassVar, Final, get_args

from meridian.schemas.responses import ErrorCode, ErrorEnvelope


@dataclass(frozen=True, slots=True)
class ErrorSpec:
    http_status: int
    retryable: bool
    default_message: str


# [D] Mapping decisions. 402 for budget caps, 429 for rate limits (spec 6.2).
_ERROR_SPECS: Final = MappingProxyType(
    {
        "invalid_request": ErrorSpec(422, False, "The request failed validation."),
        "unauthorized": ErrorSpec(401, False, "Missing or invalid credentials."),
        "rate_limited": ErrorSpec(429, True, "Rate limit exceeded; retry later."),
        "body_too_large": ErrorSpec(413, False, "Request body exceeds the size limit."),
        "idempotency_conflict": ErrorSpec(
            409, False, "Idempotency-Key was already used with a different request."
        ),
        "idempotency_key_in_progress": ErrorSpec(
            409, True, "A request with this Idempotency-Key is still in progress."
        ),
        "input_guard_rejected": ErrorSpec(422, False, "The input was rejected by policy."),
        "context_budget_exceeded": ErrorSpec(
            422, False, "Mandatory context exceeds the model context budget."
        ),
        "budget_exceeded": ErrorSpec(402, False, "The budget cap would be exceeded."),
        "deadline_exceeded": ErrorSpec(504, True, "The run exceeded its deadline."),
        "tier_exhausted": ErrorSpec(502, True, "All attempts for a pipeline tier failed."),
        "output_guard_failed": ErrorSpec(
            502, False, "The output failed mandatory checks after bounded repair."
        ),
        "dependency_unavailable": ErrorSpec(503, True, "A required dependency is unavailable."),
        "persistence_failed": ErrorSpec(503, False, "The run result could not be persisted."),
        "schema_validation_failed": ErrorSpec(
            502, False, "A model response failed schema validation."
        ),
        "internal_error": ErrorSpec(500, False, "Internal error."),
    }
)

# Fail at import time if the mapping and the ErrorEnvelope Literal ever drift.
_missing = set(get_args(ErrorCode)) ^ set(_ERROR_SPECS)
if _missing:  # pragma: no cover - guarded by tests
    raise RuntimeError("error code mapping out of sync with ErrorEnvelope.code")


def error_spec(code: ErrorCode) -> ErrorSpec:
    return _ERROR_SPECS[code]


def http_status_for(code: ErrorCode) -> int:
    return _ERROR_SPECS[code].http_status


class ConfigurationError(Exception):
    """Startup configuration is invalid. Message is safe (names settings, never values)."""


class MeridianError(Exception):
    """Base for all errors that map to a client-facing ErrorEnvelope."""

    code: ClassVar[ErrorCode] = "internal_error"

    def __init__(
        self,
        message: str | None = None,
        *,
        failed_layer: str | None = None,
        violation_categories: tuple[str, ...] = (),
        retry_after_s: int | None = None,
    ) -> None:
        spec = _ERROR_SPECS[self.code]
        self.safe_message: str = message or spec.default_message
        self.failed_layer = failed_layer
        self.violation_categories = violation_categories
        self.retry_after_s = retry_after_s
        super().__init__(self.safe_message)

    @property
    def http_status(self) -> int:
        return _ERROR_SPECS[self.code].http_status

    @property
    def retryable(self) -> bool:
        return _ERROR_SPECS[self.code].retryable

    def to_envelope(self) -> ErrorEnvelope:
        return ErrorEnvelope(
            code=self.code,
            message=self.safe_message,
            failed_layer=self.failed_layer,
            violation_categories=list(self.violation_categories),
            retryable=self.retryable,
        )


class InvalidRequestError(MeridianError):
    code = "invalid_request"


class UnauthorizedError(MeridianError):
    code = "unauthorized"


class RateLimitedError(MeridianError):
    code = "rate_limited"


class BodyTooLargeError(MeridianError):
    code = "body_too_large"


class IdempotencyConflictError(MeridianError):
    code = "idempotency_conflict"


class IdempotencyInProgressError(MeridianError):
    code = "idempotency_key_in_progress"

    def __init__(self, message: str | None = None, *, retry_after_s: int = 5) -> None:
        super().__init__(message, retry_after_s=retry_after_s)


class InputGuardRejectedError(MeridianError):
    code = "input_guard_rejected"


class ContextBudgetExceededError(MeridianError):
    code = "context_budget_exceeded"


class BudgetExceededError(MeridianError):
    code = "budget_exceeded"


class DeadlineExceededError(MeridianError):
    code = "deadline_exceeded"


class TierExhaustedError(MeridianError):
    code = "tier_exhausted"


class OutputGuardFailedError(MeridianError):
    code = "output_guard_failed"


class DependencyUnavailableError(MeridianError):
    code = "dependency_unavailable"


class PersistenceFailedError(MeridianError):
    code = "persistence_failed"


class SchemaValidationFailedError(MeridianError):
    code = "schema_validation_failed"


class InternalError(MeridianError):
    code = "internal_error"


ERROR_CLASSES: Final[tuple[type[MeridianError], ...]] = (
    InvalidRequestError,
    UnauthorizedError,
    RateLimitedError,
    BodyTooLargeError,
    IdempotencyConflictError,
    IdempotencyInProgressError,
    InputGuardRejectedError,
    ContextBudgetExceededError,
    BudgetExceededError,
    DeadlineExceededError,
    TierExhaustedError,
    OutputGuardFailedError,
    DependencyUnavailableError,
    PersistenceFailedError,
    SchemaValidationFailedError,
    InternalError,
)
