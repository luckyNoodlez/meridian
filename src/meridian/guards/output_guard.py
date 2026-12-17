"""Output Guard: deterministic checks on model output before anything is returned.

Three targets (spec 4.2 / 4.4):
* ``check_layer4``: the Layer 4 JSON (schema + content + requirement/risk/source
  ID coverage against the authoritative ContextLedger);
* ``check_draft``: Layer 1 ``initial_draft`` in auto mode (content only);
* ``check_clarifying_question``: the question returned in clarify flows.

``blocking`` violations fail the check: the runner (Gate 3) repairs at most
twice, then fails closed with ``output_guard_failed``. ``warnings`` never fail
the check; they turn ``ok`` into ``ok_with_warnings``.

Blocking:
* schema invalid (``schema_invalid``), empty output, oversized output;
* placeholders/TODO markers that did not come from the task itself;
* any high-confidence credential, or a configured secret value, in the output;
* a Luhn-valid card number / US SSN that was not present in the input;
* ``output_format == "json"`` with a body that is not JSON;
* requirement/risk/source IDs the ledger does not know (hallucinated IDs);
* a critical/high requirement, or an open load-bearing risk, that Layer 4
  neither addressed nor declared unresolved.

Warnings: e-mail/phone in output, generic ``password = "..."`` assignments,
injection phrasing inside output, placeholders the task itself contained,
``raise NotImplementedError``, unbalanced code fences, uncovered normal-priority
requirements, critical requirements or load-bearing risks declared unresolved,
a clarifying question without ``?``.

The guard never promotes a requirement to ``independently_verified``; that is
reserved for later deterministic verifiers / the eval scorer.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal

from pydantic import ValidationError

from meridian.errors import OutputGuardFailedError
from meridian.guards.detectors import (
    HIGH_SENSITIVITY_PII,
    MIN_KNOWN_SECRET_LEN,
    WARNING_ONLY_PLACEHOLDERS,
    SafeValidationError,
    find_injection_signals,
    find_placeholders,
    find_possible_secrets,
    find_secrets,
    pii_values,
    safe_validation_errors,
)
from meridian.guards.findings import GuardFinding, Severity, split_by_severity
from meridian.schemas.layers import ContextLedger, Layer4Output

if TYPE_CHECKING:
    from meridian.config import PolicyConfig

OutputTarget = Literal["layer4", "layer1_draft", "clarifying_question"]
GuardOutcome = Literal["pass", "pass_with_warnings", "fail"]

_OPEN_RISK_STATUSES: Final = frozenset({"open", "unresolved"})
_MUST_COVER_PRIORITIES: Final = frozenset({"critical", "high"})


@dataclass(frozen=True, slots=True)
class OutputLimits:
    """Output size limits. Runtime values come from ``policy.yaml`` ``output_limits``
    (``OutputLimits.from_policy``); these defaults only serve direct construction."""

    max_output_chars: int = 100_000
    max_output_bytes: int = 400_000
    max_clarifying_question_chars: int = 2_000

    @classmethod
    def from_policy(cls, policy: PolicyConfig) -> OutputLimits:
        limits = policy.output_limits
        return cls(
            max_output_chars=limits.max_output_chars,
            max_output_bytes=limits.max_output_bytes,
            max_clarifying_question_chars=limits.max_clarifying_question_chars,
        )


@dataclass(frozen=True, slots=True)
class OutputGuardReport:
    target: OutputTarget
    blocking: tuple[GuardFinding, ...]
    warnings: tuple[GuardFinding, ...]
    # Holds raw model text: kept out of repr so logging a report never leaks it.
    parsed: Layer4Output | None = field(default=None, repr=False)
    schema_errors: tuple[SafeValidationError, ...] = field(default_factory=tuple)

    @property
    def passed(self) -> bool:
        return not self.blocking

    @property
    def outcome(self) -> GuardOutcome:
        if self.blocking:
            return "fail"
        return "pass_with_warnings" if self.warnings else "pass"

    @property
    def violation_categories(self) -> tuple[str, ...]:
        return tuple(sorted({f.category for f in self.blocking}))

    def warning_texts(self) -> list[str]:
        return [w.as_warning_text() for w in self.warnings]

    def raise_if_failed(self) -> None:
        if self.blocking:
            raise OutputGuardFailedError(
                failed_layer="output_guard",
                violation_categories=self.violation_categories,
            )


class OutputGuard:
    def __init__(
        self,
        *,
        limits: OutputLimits | None = None,
        known_secret_values: Iterable[str] = (),
    ) -> None:
        self._limits = limits or OutputLimits()
        # Exact configured secrets (e.g. LITELLM_MASTER_KEY). Never logged/returned.
        self._known_secrets = tuple(
            v for v in set(known_secret_values) if len(v) >= MIN_KNOWN_SECRET_LEN
        )

    @classmethod
    def from_policy(
        cls, policy: PolicyConfig, *, known_secret_values: Iterable[str] = ()
    ) -> OutputGuard:
        return cls(limits=OutputLimits.from_policy(policy), known_secret_values=known_secret_values)

    # ------------------------------------------------------------------ targets
    def check_layer4(
        self, raw: str | bytes | Layer4Output, *, ledger: ContextLedger
    ) -> OutputGuardReport:
        if isinstance(raw, Layer4Output):
            parsed = raw
        else:
            try:
                parsed = Layer4Output.model_validate_json(raw)
            except ValidationError as exc:
                return OutputGuardReport(
                    target="layer4",
                    blocking=(_finding("schema_invalid", "layer4_output", "output", "blocking"),),
                    warnings=(),
                    schema_errors=tuple(safe_validation_errors(exc)),
                )
        findings: list[GuardFinding] = []
        input_texts = (ledger.original_task, *(s.content for s in ledger.source_refs))
        self._content_checks(
            parsed.final_output,
            location="final_output",
            max_chars=self._limits.max_output_chars,
            input_texts=input_texts,
            findings=findings,
        )
        _format_checks(parsed, findings)
        _coverage_checks(parsed, ledger, findings)
        blocking, warnings = split_by_severity(findings)
        return OutputGuardReport(
            target="layer4", blocking=blocking, warnings=warnings, parsed=parsed
        )

    def check_draft(self, text: str, *, task: str) -> OutputGuardReport:
        findings: list[GuardFinding] = []
        self._content_checks(
            text,
            location="initial_draft",
            max_chars=self._limits.max_output_chars,
            input_texts=(task,),
            findings=findings,
        )
        _fence_check(text, "initial_draft", findings)
        blocking, warnings = split_by_severity(findings)
        return OutputGuardReport(target="layer1_draft", blocking=blocking, warnings=warnings)

    def check_clarifying_question(self, text: str, *, task: str) -> OutputGuardReport:
        findings: list[GuardFinding] = []
        self._content_checks(
            text,
            location="clarifying_question",
            max_chars=self._limits.max_clarifying_question_chars,
            input_texts=(task,),
            findings=findings,
        )
        if text.strip() and "?" not in text:
            findings.append(
                _finding("not_a_question", "missing_question_mark", "clarifying_question")
            )
        blocking, warnings = split_by_severity(findings)
        return OutputGuardReport(target="clarifying_question", blocking=blocking, warnings=warnings)

    # ------------------------------------------------------------------ content
    def _content_checks(
        self,
        text: str,
        *,
        location: str,
        max_chars: int,
        input_texts: tuple[str, ...],
        findings: list[GuardFinding],
    ) -> None:
        if not text.strip():
            findings.append(_finding("empty_output", "whitespace_only", location, "blocking"))
            return
        if len(text) > max_chars or len(text.encode("utf-8")) > self._limits.max_output_bytes:
            findings.append(_finding("oversized_output", "size_limit", location, "blocking"))
            return

        for rule, n in find_secrets(text).items():
            findings.append(_finding("secret_leak", rule, location, "blocking", n))
        leaked_known = sum(text.count(v) for v in self._known_secrets)
        if leaked_known:
            findings.append(
                _finding("secret_leak", "known_secret_value", location, "blocking", leaked_known)
            )
        for rule, n in find_possible_secrets(text).items():
            findings.append(_finding("possible_secret", rule, location, "warning", n))

        input_pii = _pii_in(input_texts)
        for kind, hits in pii_values(text).items():
            if kind in HIGH_SENSITIVITY_PII:
                new = [h for h in hits if _digits(h) not in input_pii.get(kind, set())]
                if new:
                    findings.append(_finding("pii_leak", kind, location, "blocking", len(new)))
                if len(new) < len(hits):
                    findings.append(
                        _finding(
                            "pii_echoed_from_input", kind, location, "warning", len(hits) - len(new)
                        )
                    )
            else:
                findings.append(_finding("pii_in_output", kind, location, "warning", len(hits)))

        task_placeholders = set().union(*(find_placeholders(t) for t in input_texts))
        for rule, n in find_placeholders(text).items():
            from_task = rule in task_placeholders
            severity: Severity = (
                "warning" if from_task or rule in WARNING_ONLY_PLACEHOLDERS else "blocking"
            )
            findings.append(_finding("placeholder_detected", rule, location, severity, n))

        for rule, n in find_injection_signals(text).items():
            findings.append(_finding("injection_signal_in_output", rule, location, "warning", n))


# ---------------------------------------------------------------------- helpers
def _finding(
    category: str,
    rule: str,
    location: str,
    severity: Severity = "warning",
    count: int = 1,
) -> GuardFinding:
    return GuardFinding(
        category=category, rule=rule, location=location, severity=severity, count=count
    )


def _digits(value: str) -> str:
    return "".join(ch for ch in value if ch.isdigit())


def _pii_in(texts: Iterable[str]) -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for text in texts:
        for kind, hits in pii_values(text).items():
            if kind in HIGH_SENSITIVITY_PII:
                found.setdefault(kind, set()).update(_digits(h) for h in hits)
    return found


def _fence_check(text: str, location: str, findings: list[GuardFinding]) -> None:
    fences = sum(1 for line in text.splitlines() if line.lstrip().startswith("```"))
    if fences % 2:
        findings.append(_finding("unbalanced_code_fence", "odd_fence_count", location))


def _format_checks(parsed: Layer4Output, findings: list[GuardFinding]) -> None:
    if parsed.output_format == "json":
        try:
            json.loads(parsed.final_output)
        except ValueError:
            findings.append(_finding("format_mismatch", "invalid_json", "final_output", "blocking"))
    elif parsed.output_format in {"markdown", "code"}:
        _fence_check(parsed.final_output, "final_output", findings)


def _coverage_checks(
    parsed: Layer4Output, ledger: ContextLedger, findings: list[GuardFinding]
) -> None:
    requirements = {r.requirement_id: r for r in ledger.requirements}
    risks = {k.risk_id: k for k in ledger.risks}
    sources = {s.source_id for s in ledger.source_refs}

    claimed_reqs = {*parsed.requirement_ids_addressed, *parsed.requirement_ids_unresolved}
    unknown_reqs = claimed_reqs - requirements.keys()
    if unknown_reqs:
        findings.append(
            _finding(
                "unknown_requirement_id",
                "not_in_ledger",
                "requirement_ids",
                "blocking",
                len(unknown_reqs),
            )
        )
    for req_id, item in sorted(requirements.items()):
        if req_id not in claimed_reqs:
            severity: Severity = (
                "blocking" if item.priority in _MUST_COVER_PRIORITIES else "warning"
            )
            findings.append(_finding("requirement_not_covered", item.priority, req_id, severity))
        elif req_id in parsed.requirement_ids_unresolved and item.priority == "critical":
            findings.append(
                _finding("critical_requirement_unresolved", "declared_unresolved", req_id)
            )

    claimed_risks = {*parsed.risk_ids_addressed, *parsed.risk_ids_unresolved}
    unknown_risks = claimed_risks - risks.keys()
    if unknown_risks:
        findings.append(
            _finding("unknown_risk_id", "not_in_ledger", "risk_ids", "blocking", len(unknown_risks))
        )
    for risk_id, risk in sorted(risks.items()):
        if risk.severity != "load_bearing" or risk.status not in _OPEN_RISK_STATUSES:
            continue
        if risk_id not in claimed_risks:
            findings.append(_finding("load_bearing_risk_not_covered", "open", risk_id, "blocking"))
        elif risk_id in parsed.risk_ids_unresolved:
            findings.append(
                _finding("load_bearing_risk_unresolved", "declared_unresolved", risk_id)
            )

    unknown_sources = set(parsed.source_ids_used) - sources
    if unknown_sources:
        findings.append(
            _finding(
                "unknown_source_id", "not_in_ledger", "source_ids", "blocking", len(unknown_sources)
            )
        )
