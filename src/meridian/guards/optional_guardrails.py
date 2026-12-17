"""Optional Guardrails AI stage (disabled by default everywhere).

* ``GUARDRAILS_ENABLED=false`` (default): ``check`` returns ``disabled``
  immediately. The ``guardrails`` package is never imported, so there is zero
  import and zero network overhead. Importing this module imports nothing from
  the extra either.
* ``GUARDRAILS_ENABLED=true``: the package is imported lazily on first use and a
  validator is built by an operator-supplied ``validator_factory``.
  If the package is missing, fails to import, has no validator configured, or the
  validator raises: policy ``guardrails.required: false`` degrades to the local
  deterministic guards plus a ``guardrails_unavailable`` warning;
  ``required: true`` fails closed with ``DependencyUnavailableError`` (spec 5.1).

[U18-U20] The guardrails-ai 0.11.0 API is deliberately NOT called here: this
module does not assume any Guard/validator syntax. The operator's factory owns
that code once versions are pinned and verified. Findings from the optional
stage are warnings only; every mandatory v1.0 check lives in the local guards.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from types import ModuleType
from typing import Final, Literal

from meridian.config import AppConfig
from meridian.errors import DependencyUnavailableError
from meridian.guards.findings import GuardFinding

GUARDRAILS_MODULE: Final = "guardrails"

# Returns the names of failed validators (empty sequence = pass).
GuardrailsValidator = Callable[[str], Sequence[str]]
ValidatorFactory = Callable[[ModuleType], GuardrailsValidator]

OptionalStatus = Literal["disabled", "passed", "flagged", "degraded"]


@dataclass(frozen=True, slots=True)
class OptionalGuardrailsResult:
    status: OptionalStatus
    findings: tuple[GuardFinding, ...] = ()


class OptionalGuardrails:
    def __init__(
        self,
        *,
        enabled: bool,
        required: bool = False,
        validator_factory: ValidatorFactory | None = None,
    ) -> None:
        # No import here: construction must stay free even when enabled.
        self._enabled = enabled
        self._required = required
        self._factory = validator_factory
        self._validator: GuardrailsValidator | None = None
        self._load_failed = False

    @classmethod
    def from_config(
        cls, config: AppConfig, *, validator_factory: ValidatorFactory | None = None
    ) -> OptionalGuardrails:
        return cls(
            enabled=config.settings.guardrails_enabled,
            required=config.policy.guardrails.required,
            validator_factory=validator_factory,
        )

    @property
    def enabled(self) -> bool:
        return self._enabled

    def check(self, text: str, *, location: str) -> OptionalGuardrailsResult:
        if not self._enabled:
            return OptionalGuardrailsResult(status="disabled")
        validator = self._load()
        if validator is None:
            return self._degraded("not_available", location)
        try:
            failed = list(validator(text))
        except Exception:  # noqa: BLE001 - third-party failure must not leak or crash
            return self._degraded("validator_error", location)
        if not failed:
            return OptionalGuardrailsResult(status="passed")
        findings = tuple(
            GuardFinding(
                category="guardrails_flagged",
                rule=_safe_rule(name),
                location=location,
                severity="warning",
            )
            for name in sorted(set(failed))
        )
        return OptionalGuardrailsResult(status="flagged", findings=findings)

    # ------------------------------------------------------------------ internals
    def _load(self) -> GuardrailsValidator | None:
        if self._validator is not None or self._load_failed:
            return self._validator
        try:
            module = importlib.import_module(GUARDRAILS_MODULE)
            if self._factory is None:
                raise LookupError("no validator factory configured")  # noqa: TRY301
            self._validator = self._factory(module)
        except Exception:  # noqa: BLE001 - ImportError or any import-time failure
            self._load_failed = True
        return self._validator

    def _degraded(self, rule: str, location: str) -> OptionalGuardrailsResult:
        if self._required:
            raise DependencyUnavailableError(
                "Guardrails is required by policy but unavailable.",
                failed_layer="optional_guardrails",
            )
        return OptionalGuardrailsResult(
            status="degraded",
            findings=(
                GuardFinding(
                    category="guardrails_unavailable",
                    rule=rule,
                    location=location,
                    severity="warning",
                ),
            ),
        )


def _safe_rule(name: str) -> str:
    cleaned = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in name)
    return cleaned[:64] or "unnamed"
