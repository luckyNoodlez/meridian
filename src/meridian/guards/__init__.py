"""Deterministic input/output guards (Gate 2).

Importing this package never imports the optional ``guardrails`` extra.
"""

from meridian.guards.detectors import SafeValidationError, safe_validation_errors, scrub_secrets
from meridian.guards.findings import GuardFinding, Severity
from meridian.guards.input_guard import GuardedSource, InputGuard, InputGuardResult
from meridian.guards.optional_guardrails import OptionalGuardrails, OptionalGuardrailsResult
from meridian.guards.output_guard import OutputGuard, OutputGuardReport, OutputLimits
from meridian.guards.unicode_sanitize import (
    SanitizationEvent,
    SanitizationResult,
    sanitize_text,
)

__all__ = [
    "GuardFinding",
    "GuardedSource",
    "InputGuard",
    "InputGuardResult",
    "OptionalGuardrails",
    "OptionalGuardrailsResult",
    "OutputGuard",
    "OutputGuardReport",
    "OutputLimits",
    "SafeValidationError",
    "SanitizationEvent",
    "SanitizationResult",
    "Severity",
    "safe_validation_errors",
    "sanitize_text",
    "scrub_secrets",
]
