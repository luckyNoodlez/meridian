"""Input Guard: deterministic checks before any model sees the request.

Blocking (raise ``InputGuardRejectedError``, HTTP 422, zero model calls):
* size limits from policy.yaml (task chars/bytes, source count/bytes, metadata);
* untrusted metadata trying to carry policy (``allow_categories``, ``bypass_guard``,
  ``skip_layers``, ``override_route``, ``user`` and any extra policy.yaml key),
  including case, separator, zero-width and homoglyph variants. Metadata keys
  must be plain ASCII ``[A-Za-z0-9][A-Za-z0-9._-]{0,63}`` [D];
* a credential inside metadata (metadata is persisted, so it cannot be redacted
  silently);
* a task that is empty after sanitization;
* a credential in the task/sources when ``on_credential="reject"``.

Non-blocking (warnings; they make the run ineligible for auto-skip):
* ``injection_signal_detected``: "ignore previous instructions" and similar,
  role-tag spoofing, routing-field names, env/credential extraction phrasing,
  base64-encoded instructions, hidden Unicode controls. Security research
  prompts are legitimate, so a signal NEVER rejects by itself; enforcement comes
  from privilege separation (no tools, no model-controlled routing).
* ``secret_redacted`` (default ``on_credential="redact"``): credentials are
  replaced with ``[REDACTED:<rule>]`` before any provider can see them, and the
  redaction is recorded in the sanitization log.
* ``possible_secret``, ``pii_detected``, ``homoglyph_suspected``,
  ``invisible_format_char``, ``unicode_sanitized``.

Nothing here reads metadata values for policy decisions, ever.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Final, Literal

from meridian.config import LimitsPolicy, PolicyConfig
from meridian.errors import InputGuardRejectedError
from meridian.guards.detectors import (
    find_injection_signals,
    find_possible_secrets,
    find_secrets,
    pii_values,
    scrub_secrets,
)
from meridian.guards.findings import GuardFinding
from meridian.guards.unicode_sanitize import (
    SanitizationEvent,
    SanitizationResult,
    sanitize_text,
    with_extra_transform,
)
from meridian.schemas.common import SourceRef, sha256_hex
from meridian.schemas.requests import (
    FORBIDDEN_METADATA_KEYS,
    MAX_METADATA_ENTRIES,
    MAX_METADATA_KEY_CHARS,
    MAX_METADATA_VALUE_CHARS,
    MAX_SOURCES,
    MAX_SOURCES_TOTAL_BYTES,
    MAX_TASK_BYTES,
    MAX_TASK_CHARS,
    PipelineRequest,
)

CredentialAction = Literal["redact", "reject"]

_METADATA_KEY: Final = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_KEY_SEPARATORS: Final = re.compile(r"[._-]")


def normalize_policy_key(key: str) -> str:
    """Fold case and separators: ``Allow-Categories`` -> ``allowcategories``."""
    return _KEY_SEPARATORS.sub("", key.strip().casefold())


@dataclass(frozen=True, slots=True)
class GuardedSource:
    source: SourceRef  # sanitized content, re-hashed
    sanitization: SanitizationResult


@dataclass(frozen=True, slots=True)
class InputGuardResult:
    """Outcome of a passing Input Guard run (a failing run raises instead)."""

    task: str
    raw_task_sha256: str
    original_task_sha256: str
    sanitization_log: tuple[SanitizationEvent, ...]
    sources: tuple[GuardedSource, ...]
    warnings: tuple[GuardFinding, ...]

    @property
    def injection_signal_detected(self) -> bool:
        return any(w.category == "injection_signal_detected" for w in self.warnings)

    @property
    def has_warnings(self) -> bool:
        """True blocks auto-skip (spec 4.2: zero Input Guard warnings/injection flags)."""
        return bool(self.warnings)

    @property
    def sanitized_sources(self) -> tuple[SourceRef, ...]:
        return tuple(g.source for g in self.sources)

    def warning_texts(self) -> list[str]:
        return [w.as_warning_text() for w in self.warnings]


@dataclass(frozen=True, slots=True)
class _Limits:
    max_task_chars: int
    max_task_bytes: int
    max_sources: int
    max_sources_total_bytes: int
    max_metadata_entries: int
    max_metadata_key_chars: int
    max_metadata_value_chars: int


_SCHEMA_LIMITS: Final = _Limits(
    max_task_chars=MAX_TASK_CHARS,
    max_task_bytes=MAX_TASK_BYTES,
    max_sources=MAX_SOURCES,
    max_sources_total_bytes=MAX_SOURCES_TOTAL_BYTES,
    max_metadata_entries=MAX_METADATA_ENTRIES,
    max_metadata_key_chars=MAX_METADATA_KEY_CHARS,
    max_metadata_value_chars=MAX_METADATA_VALUE_CHARS,
)


class InputGuard:
    def __init__(
        self,
        *,
        limits: LimitsPolicy | None = None,
        forbidden_metadata_keys: Iterable[str] = (),
        on_credential: CredentialAction = "redact",
    ) -> None:
        self._limits = (
            _SCHEMA_LIMITS
            if limits is None
            else _Limits(
                max_task_chars=limits.max_task_chars,
                max_task_bytes=limits.max_task_bytes,
                max_sources=limits.max_sources,
                max_sources_total_bytes=limits.max_sources_total_bytes,
                max_metadata_entries=limits.max_metadata_entries,
                max_metadata_key_chars=limits.max_metadata_key_chars,
                max_metadata_value_chars=limits.max_metadata_value_chars,
            )
        )
        # The schema's hard set is always enforced; policy.yaml may only add keys.
        self._forbidden = frozenset(
            normalize_policy_key(k) for k in (*FORBIDDEN_METADATA_KEYS, *forbidden_metadata_keys)
        )
        self._on_credential: CredentialAction = on_credential

    @classmethod
    def from_policy(
        cls, policy: PolicyConfig, *, on_credential: CredentialAction = "redact"
    ) -> InputGuard:
        return cls(
            limits=policy.limits,
            forbidden_metadata_keys=policy.forbidden_metadata_keys,
            on_credential=on_credential,
        )

    # ------------------------------------------------------------------ public
    def check(self, request: PipelineRequest) -> InputGuardResult:
        """Validate and sanitize ``request``. Raises ``InputGuardRejectedError``."""
        blocking: list[str] = []
        blocking += self._check_metadata(request.metadata)
        blocking += self._check_sizes(request)
        if blocking:
            raise _reject(blocking)

        warnings: list[GuardFinding] = []
        task = self._guard_text(request.task, "task", warnings, blocking)
        if not task.text.strip():
            blocking.append("empty_task_after_sanitization")
        sources: list[GuardedSource] = []
        for source in request.raw_sources:
            location = f"source:{source.source_id}"
            content = self._guard_text(source.content, location, warnings, blocking)
            if not content.text.strip():
                blocking.append("empty_source_after_sanitization")
                continue
            rebuilt = SourceRef(
                source_id=source.source_id,
                label=source.label,
                content=content.text,
                trust_level=source.trust_level,
                content_sha256=sha256_hex(content.text),
            )
            sources.append(GuardedSource(source=rebuilt, sanitization=content))
        for value in request.metadata.values():
            for rule, n in find_injection_signals(value).items():
                warnings.append(_warn("injection_signal_detected", rule, "metadata", n))
        if blocking:
            raise _reject(blocking)
        return InputGuardResult(
            task=task.text,
            raw_task_sha256=task.raw_task_sha256,
            original_task_sha256=task.original_task_sha256,
            sanitization_log=task.sanitization_log,
            sources=tuple(sources),
            warnings=tuple(warnings),
        )

    # ------------------------------------------------------------------ checks
    def _check_metadata(self, metadata: dict[str, str]) -> list[str]:
        problems: list[str] = []
        limits = self._limits
        if len(metadata) > limits.max_metadata_entries:
            problems.append("metadata_too_many_entries")
        for key, value in metadata.items():
            if not _METADATA_KEY.fullmatch(key) or len(key) > limits.max_metadata_key_chars:
                problems.append("metadata_key_invalid")
                continue
            if normalize_policy_key(key) in self._forbidden:
                problems.append("forbidden_metadata_key")
            if len(value) > limits.max_metadata_value_chars:
                problems.append("metadata_value_too_long")
            if find_secrets(value):
                problems.append("secret_in_metadata")
        return problems

    def _check_sizes(self, request: PipelineRequest) -> list[str]:
        problems: list[str] = []
        limits = self._limits
        if len(request.task) > limits.max_task_chars:
            problems.append("task_too_many_chars")
        if len(request.task.encode("utf-8")) > limits.max_task_bytes:
            problems.append("task_too_many_bytes")
        if len(request.raw_sources) > limits.max_sources:
            problems.append("too_many_sources")
        total = sum(len(s.content.encode("utf-8")) for s in request.raw_sources)
        if total > limits.max_sources_total_bytes:
            problems.append("sources_too_many_bytes")
        return problems

    def _guard_text(
        self,
        raw: str,
        location: str,
        warnings: list[GuardFinding],
        blocking: list[str],
    ) -> SanitizationResult:
        result = sanitize_text(raw)
        if result.modified:
            warnings.append(_warn("unicode_sanitized", "nfc_or_controls", location))
        if result.hidden_controls_removed:
            warnings.append(_warn("injection_signal_detected", "hidden_unicode_controls", location))
        if result.homoglyph_warning:
            warnings.append(_warn("homoglyph_suspected", "mixed_script_or_lookalike", location))
        if "invisible_format_char_warning" in result.kinds():
            warnings.append(_warn("invisible_format_char", "unicode_cf", location))

        secrets = find_secrets(result.text)
        if secrets and self._on_credential == "reject":
            blocking.append("secret_detected")
        elif secrets:
            scrubbed, counts = scrub_secrets(result.text, include_possible=False)
            event = SanitizationEvent(
                kind="secret_redacted",
                count=sum(counts.values()),
                detail=",".join(sorted(counts)),
            )
            result = with_extra_transform(result, scrubbed, event)
            for rule, n in sorted(counts.items()):
                warnings.append(_warn("secret_redacted", rule, location, n))

        for rule, n in find_possible_secrets(result.text).items():
            warnings.append(_warn("possible_secret", rule, location, n))
        for kind, hits in pii_values(result.text).items():
            warnings.append(_warn("pii_detected", kind, location, len(hits)))
        for rule, n in find_injection_signals(result.text).items():
            warnings.append(_warn("injection_signal_detected", rule, location, n))
        return result


def _warn(category: str, rule: str, location: str, count: int = 1) -> GuardFinding:
    return GuardFinding(
        category=category, rule=rule, location=location, severity="warning", count=count
    )


def _reject(categories: list[str]) -> InputGuardRejectedError:
    unique = tuple(sorted(set(categories)))
    # The message names rules only: no key names, values or task text.
    return InputGuardRejectedError(
        "The input was rejected by policy: " + ", ".join(unique),
        failed_layer="input_guard",
        violation_categories=unique,
    )
