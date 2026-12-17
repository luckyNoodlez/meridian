"""Authoritative, tamper-checked ContextLedger registry (one per run).

Invariants (spec 3.1, defect D39):

* Requirement and risk IDs are assigned by Python, never by a model.
* ``original_text`` (requirements), ``description`` (risks) and the original
  task are stored in Unicode NFC form. Their SHA-256 fingerprints are taken
  over the NFC text when the item is registered and kept in a read-only map.
* Model output can only change *status* and *evidence*, merged by ID. A model
  can never delete an item, add a requirement, rewrite text, or mark anything
  ``independently_verified`` (that literal is absent from the update schema).
* Every merge produces a freshly validated ContextLedger and re-verifies the
  whole ledger against the fingerprints before it replaces the old one.
* Callers only ever receive deep copies, so mutating a returned ledger cannot
  change the authoritative one.

A model that references an ID the ledger does not know fails closed with
``schema_validation_failed``. A fingerprint mismatch means code tried to
rewrite protected text: that is a bug, raised as ``LedgerIntegrityError``
(``internal_error``).
"""

from __future__ import annotations

import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import Any, Final

from pydantic import ValidationError

from meridian.errors import InternalError, SchemaValidationFailedError
from meridian.schemas.common import (
    ContradictionItem,
    DiscardedFinding,
    RequirementItem,
    RiskItem,
    SourceRef,
    sha256_hex,
)
from meridian.schemas.layers import (
    ContextLedger,
    Layer1Output,
    Layer2Output,
    Layer3Output,
    Layer4Output,
)

# [D] Priority given to every Layer 1 requirement. "high" makes the Output
# Guard block a final answer that neither addresses nor declares it unresolved.
L1_REQUIREMENT_PRIORITY: Final = "high"
# [A] Layer 1 reports contradictions as plain strings with no cause; "evidence"
# is recorded until Layer 2/3 classify them.
L1_CONTRADICTION_CAUSE: Final = "evidence"
_MAX_ID_NUMBER: Final = 9999


class LedgerIntegrityError(InternalError):
    """Protected ledger text or IDs changed. Always a code bug, never client input."""


def nfc(text: str) -> str:
    return unicodedata.normalize("NFC", text)


def nfc_fingerprint(text: str) -> str:
    """SHA-256 over the NFC form of ``text`` (the ledger's tamper fingerprint)."""
    return sha256_hex(nfc(text))


def _next_id(prefix: str, existing: Iterable[str]) -> str:
    numbers = [int(i[1:]) for i in existing]
    n = max(numbers, default=0) + 1
    if n > _MAX_ID_NUMBER:
        raise SchemaValidationFailedError("Too many ledger items.")
    return f"{prefix}{n:02d}"


def _schema_failure(layer: str) -> SchemaValidationFailedError:
    return SchemaValidationFailedError(
        "A model response could not be merged into the context ledger.", failed_layer=layer
    )


class LedgerRegistry:
    """Owns the authoritative ContextLedger for exactly one run."""

    __slots__ = ("_ledger", "_requirement_fp", "_risk_fp", "_task_fp")

    def __init__(self, ledger: ContextLedger) -> None:
        _require_nfc(ledger)
        self._task_fp = nfc_fingerprint(ledger.original_task)
        self._requirement_fp: Mapping[str, str] = MappingProxyType(
            {r.requirement_id: nfc_fingerprint(r.original_text) for r in ledger.requirements}
        )
        self._risk_fp: Mapping[str, str] = MappingProxyType(
            {k.risk_id: nfc_fingerprint(k.description) for k in ledger.risks}
        )
        self._ledger = ledger.model_copy(deep=True)
        self.verify()

    # ------------------------------------------------------------ construction
    @classmethod
    def from_layer1(
        cls, *, task: str, l1: Layer1Output, sources: Sequence[SourceRef]
    ) -> LedgerRegistry:
        """Register the Layer 1 extraction. IDs are assigned here, in order."""
        task_nfc = nfc(task)
        try:
            requirements = [
                _requirement(f"R{i:02d}", text) for i, text in enumerate(l1.requirements, start=1)
            ]
            risk_texts = [
                *((t, "load_bearing") for t in l1.load_bearing_risks),
                # [D] runtime caveats must be addressed or declared unresolved.
                *((t, "load_bearing") for t in l1.runtime_caveats),
                *((t, "polish") for t in l1.polish_notes),
            ]
            risks = [
                _risk(f"K{i:02d}", text, severity, "l1")
                for i, (text, severity) in enumerate(risk_texts, start=1)
            ]
            contradictions = [
                ContradictionItem(
                    id=f"C{i:02d}", cause=L1_CONTRADICTION_CAUSE, summary=nfc(t), status="open"
                )
                for i, t in enumerate(l1.contradictions, start=1)
            ]
            ledger = ContextLedger(
                original_task=task_nfc,
                original_task_sha256=sha256_hex(task_nfc),
                requirements=requirements,
                risks=risks,
                contradictions=contradictions,
                key_findings=[],
                discarded_findings=[],
                assumptions=[nfc(a) for a in l1.assumptions],
                source_refs=list(sources),
            )
        except ValidationError:
            raise _schema_failure("l1") from None
        return cls(ledger)

    # ------------------------------------------------------------------ access
    @property
    def ledger(self) -> ContextLedger:
        """A deep copy: mutating it never changes the authoritative ledger."""
        return self._ledger.model_copy(deep=True)

    @property
    def requirement_fingerprints(self) -> Mapping[str, str]:
        return self._requirement_fp

    @property
    def risk_fingerprints(self) -> Mapping[str, str]:
        return self._risk_fp

    def verify(self, ledger: ContextLedger | None = None) -> None:
        """Re-check ``ledger`` (default: the authoritative one) against the fingerprints."""
        self._verify(self._ledger if ledger is None else ledger, self._risk_fp)

    def _verify(self, target: ContextLedger, risk_fp: Mapping[str, str]) -> None:
        _require_nfc(target)
        if nfc_fingerprint(target.original_task) != self._task_fp or (
            target.original_task_sha256 != self._task_fp
        ):
            raise LedgerIntegrityError("ledger original_task changed")
        found_reqs = {r.requirement_id: r for r in target.requirements}
        if found_reqs.keys() != self._requirement_fp.keys():
            raise LedgerIntegrityError("ledger requirement IDs changed")
        for rid, item in found_reqs.items():
            expected = self._requirement_fp[rid]
            if item.text_sha256 != expected or nfc_fingerprint(item.original_text) != expected:
                raise LedgerIntegrityError("ledger requirement text changed")
        found_risks = {k.risk_id: k for k in target.risks}
        if found_risks.keys() != risk_fp.keys():
            raise LedgerIntegrityError("ledger risk IDs changed")
        for kid, risk in found_risks.items():
            if nfc_fingerprint(risk.description) != risk_fp[kid]:
                raise LedgerIntegrityError("ledger risk text changed")

    # ------------------------------------------------------------------ merges
    def apply_layer2(self, out: Layer2Output) -> None:
        data = self._dump()
        _apply_requirement_updates(data, out.requirement_updates, "l2")
        _apply_risk_updates(data, out.risk_updates, "l2")
        new_risks: list[tuple[str, str]] = []
        for new in out.new_risks:
            kid = _next_id("K", [r["risk_id"] for r in data["risks"]])
            data["risks"].append(_risk(kid, new.description, new.severity, "l2").model_dump())
            new_risks.append((kid, nfc_fingerprint(new.description)))
        for contradiction in out.contradictions:
            cid = _next_id("C", [c["id"] for c in data["contradictions"]])
            data["contradictions"].append(
                {
                    "id": cid,
                    "cause": contradiction.cause,
                    "summary": nfc(contradiction.summary),
                    "status": "open",
                }
            )
        data["key_findings"].extend(nfc(f) for f in out.key_findings)
        self._commit(data, "l2", new_risks)

    def apply_layer3(self, out: Layer3Output) -> None:
        data = self._dump()
        _apply_requirement_updates(data, out.resolved_requirement_updates, "l3")
        _apply_risk_updates(data, out.risk_updates, "l3")
        by_id = {c["id"]: c for c in data["contradictions"]}
        for resolution in out.contradiction_resolutions:
            target = by_id.get(resolution.contradiction_id)
            if target is None:
                raise _schema_failure("l3")
            target["status"] = resolution.status
        data["discarded_findings"].extend(
            {"finding": nfc(d.finding), "reason": nfc(d.reason)}
            for d in out.discarded_findings_with_reason
        )
        known = set(data["assumptions"])
        for assumption in (nfc(a) for a in out.assumptions_verified):
            if assumption not in known:
                data["assumptions"].append(assumption)
                known.add(assumption)
        self._commit(data, "l3", [])

    def apply_layer4(self, out: Layer4Output, *, producer_layer: str = "l4") -> None:
        """Merge the accepted Layer 4 claims (``addressed`` only, never ``verified``)."""
        data = self._dump()
        reqs = {r["requirement_id"]: r for r in data["requirements"]}
        risks = {k["risk_id"]: k for k in data["risks"]}
        updates = [(rid, "addressed") for rid in out.requirement_ids_addressed] + [
            (rid, "unresolved") for rid in out.requirement_ids_unresolved
        ]
        for rid, status in updates:
            if rid not in reqs:
                raise _schema_failure(producer_layer)
            reqs[rid]["status"] = status
            reqs[rid]["updated_by_layer"] = "l4"
            reqs[rid]["resolution_evidence"] = f"declared {status} by layer 4 final output"
        risk_updates = [(kid, "mitigated") for kid in out.risk_ids_addressed] + [
            (kid, "unresolved") for kid in out.risk_ids_unresolved
        ]
        for kid, status in risk_updates:
            if kid not in risks:
                raise _schema_failure(producer_layer)
            risks[kid]["status"] = status
            risks[kid]["mitigation_evidence"] = f"declared {status} by layer 4 final output"
        self._commit(data, producer_layer, [])

    def record_discarded(self, findings: Iterable[DiscardedFinding]) -> None:
        data = self._dump()
        data["discarded_findings"].extend(f.model_dump() for f in findings)
        self._commit(data, "projection", [])

    # ---------------------------------------------------------------- internal
    def _dump(self) -> dict[str, Any]:
        return self._ledger.model_dump()

    def _commit(self, data: dict[str, Any], layer: str, new_risks: list[tuple[str, str]]) -> None:
        try:
            candidate = ContextLedger.model_validate(data)
        except ValidationError:
            raise _schema_failure(layer) from None
        risk_fp: Mapping[str, str] = MappingProxyType({**self._risk_fp, **dict(new_risks)})
        self._verify(candidate, risk_fp)
        self._ledger = candidate
        self._risk_fp = risk_fp


def _requirement(rid: str, text: str) -> RequirementItem:
    normalized = nfc(text)
    if not normalized.strip():
        raise _schema_failure("l1")
    return RequirementItem(
        requirement_id=rid,
        original_text=normalized,
        text_sha256=sha256_hex(normalized),
        priority=L1_REQUIREMENT_PRIORITY,
        status="acknowledged",
        updated_by_layer="l1",
    )


def _risk(kid: str, text: str, severity: Any, layer: Any) -> RiskItem:
    normalized = nfc(text)
    if not normalized.strip():
        raise _schema_failure(str(layer))
    return RiskItem(
        risk_id=kid, description=normalized, severity=severity, status="open", source_layer=layer
    )


def _apply_requirement_updates(data: dict[str, Any], updates: Iterable[Any], layer: str) -> None:
    by_id = {r["requirement_id"]: r for r in data["requirements"]}
    for update in updates:
        target = by_id.get(update.requirement_id)
        if target is None:
            raise _schema_failure(layer)
        target["status"] = update.status
        target["resolution_evidence"] = nfc(update.evidence)
        target["updated_by_layer"] = layer


def _apply_risk_updates(data: dict[str, Any], updates: Iterable[Any], layer: str) -> None:
    by_id = {k["risk_id"]: k for k in data["risks"]}
    for update in updates:
        target = by_id.get(update.risk_id)
        if target is None:
            raise _schema_failure(layer)
        target["status"] = update.status
        target["mitigation_evidence"] = nfc(update.evidence)


def _require_nfc(ledger: ContextLedger) -> None:
    texts = [
        ledger.original_task,
        *(r.original_text for r in ledger.requirements),
        *(k.description for k in ledger.risks),
    ]
    if any(nfc(t) != t for t in texts):
        raise LedgerIntegrityError("ledger text must be stored in NFC form")
