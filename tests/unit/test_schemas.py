"""Gate 1 schema contract tests (strict mode, JSON vs Python input, invariants)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, get_args

import pytest
from pydantic import ValidationError

from meridian.errors import ERROR_CLASSES, http_status_for
from meridian.schemas import (
    AttemptRecord,
    ContextLedger,
    CostSummary,
    ErrorCode,
    ErrorEnvelope,
    Layer1Output,
    Layer2Output,
    Layer4Output,
    Lineage,
    NodeEvent,
    PipelineRequest,
    PipelineResponse,
    RequirementItem,
    RiskItem,
    SourceRef,
    sha256_hex,
)

SECRET = "sk-THIS-IS-A-FAKE-SECRET-0123456789"


# --------------------------------------------------------------------------- helpers
def make_requirement(rid: str = "R01", text: str = "Do the thing", **kw: Any) -> RequirementItem:
    data: dict[str, Any] = {
        "requirement_id": rid,
        "original_text": text,
        "text_sha256": sha256_hex(text),
        "priority": "normal",
        "status": "acknowledged",
    }
    data.update(kw)
    return RequirementItem(**data)


def make_source(sid: str = "S01", content: str = "external text") -> SourceRef:
    return SourceRef(
        source_id=sid, label="doc", content=content, content_sha256=sha256_hex(content)
    )


def l1_ok(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "status": "ok",
        "complexity": "simple",
        "ambiguity_detected": False,
        "clarifying_question": "",
        "requirements": ["Summarize the text"],
        "load_bearing_risks": [],
        "polish_notes": [],
        "contradictions": [],
        "runtime_caveats": [],
        "assumptions": [],
        "initial_draft": "A short summary.",
        "suggested_next_hop": "auto_exit",
        "confidence": "high",
        "confidence_rationale": "clear task",
    }
    data.update(overrides)
    return data


def l1_clarify(**overrides: Any) -> dict[str, Any]:
    data = l1_ok(
        status="clarify",
        clarifying_question="Which audience?",
        initial_draft="",
        suggested_next_hop="stop_for_user",
    )
    data.update(overrides)
    return data


def lineage(**kw: Any) -> Lineage:
    data: dict[str, Any] = {
        "layers_executed": ["l1", "l2", "l3", "l4"],
        "final_producer": "layer4",
        "repair_count": 0,
        "routing_reason": "full mode",
    }
    data.update(kw)
    return Lineage(**data)


def response(**kw: Any) -> PipelineResponse:
    data: dict[str, Any] = {
        "run_id": "run-1",
        "mode": "full",
        "status": "ok",
        "final_output": "done",
        "lineage": lineage(),
        "cost": CostSummary.zero("mock_zero"),
    }
    data.update(kw)
    return PipelineResponse(**data)


# --------------------------------------------------------------------------- strictness
class TestStrictBase:
    def test_extra_fields_forbidden(self) -> None:
        with pytest.raises(ValidationError, match=r"extra_forbidden|Extra inputs"):
            PipelineRequest(task="x", run_budget_cap_usd=Decimal("1"), surprise="x")  # type: ignore[call-arg]

    def test_no_lax_coercion_in_python_mode(self) -> None:
        with pytest.raises(ValidationError):
            Lineage.model_validate(
                {
                    "layers_executed": [],
                    "final_producer": "none",
                    "repair_count": "0",  # str -> int coercion must be refused
                    "routing_reason": "x",
                }
            )

    def test_validation_error_never_echoes_input(self) -> None:
        # Values are hidden. (Pydantic still names unknown *field names* in the
        # error location, so secrets must never be sent as JSON keys.)
        payload = {
            "task": SECRET * 1000,  # too long
            "run_budget_cap_usd": "not-a-decimal-" + SECRET,
            "metadata": {"note": SECRET * 20},
            "unexpected_field": SECRET,
        }
        with pytest.raises(ValidationError) as exc_info:
            PipelineRequest.model_validate_json(json.dumps(payload))
        rendered = str(exc_info.value) + repr(exc_info.value)
        assert SECRET not in rendered

    def test_forbidden_metadata_error_does_not_echo_key(self) -> None:
        with pytest.raises(ValidationError) as exc_info:
            PipelineRequest(
                task="t", run_budget_cap_usd=Decimal("1"), metadata={"Allow_Categories": "x"}
            )
        assert "Allow_Categories" not in str(exc_info.value)


# --------------------------------------------------------------------------- money & time
class TestDecimalAndDatetimeCoercion:
    def test_json_decimal_string_accepted(self) -> None:
        req = PipelineRequest.model_validate_json('{"task":"t","run_budget_cap_usd":"0.25"}')
        assert req.run_budget_cap_usd == Decimal("0.25")
        assert isinstance(req.run_budget_cap_usd, Decimal)

    def test_json_integer_accepted(self) -> None:
        req = PipelineRequest.model_validate_json('{"task":"t","run_budget_cap_usd":2}')
        assert req.run_budget_cap_usd == Decimal("2")

    def test_json_float_rejected(self) -> None:
        with pytest.raises(ValidationError, match="never float"):
            PipelineRequest.model_validate_json('{"task":"t","run_budget_cap_usd":0.25}')

    def test_python_float_rejected(self) -> None:
        with pytest.raises(ValidationError):
            PipelineRequest(task="t", run_budget_cap_usd=0.25)  # type: ignore[arg-type]

    def test_python_str_rejected_in_strict_mode(self) -> None:
        with pytest.raises(ValidationError):
            PipelineRequest.model_validate({"task": "t", "run_budget_cap_usd": "0.25"})

    @pytest.mark.parametrize(
        "raw", ['"NaN"', '"Infinity"', '"-1"', '"0"', '"10.01"', '"1e-2"', '" 1"', '"1_0"', "true"]
    )
    def test_invalid_caps_rejected(self, raw: str) -> None:
        with pytest.raises(ValidationError):
            PipelineRequest.model_validate_json(f'{{"task":"t","run_budget_cap_usd":{raw}}}')

    def test_more_than_8_decimal_places_rejected(self) -> None:
        with pytest.raises(ValidationError):
            PipelineRequest.model_validate_json('{"task":"t","run_budget_cap_usd":"0.000000001"}')

    def test_cap_upper_bound_inclusive(self) -> None:
        req = PipelineRequest(task="t", run_budget_cap_usd=Decimal("10.00"))
        assert req.run_budget_cap_usd == Decimal("10.00")

    def test_decimal_json_round_trip_is_exact(self) -> None:
        cost = CostSummary(
            reserved_usd=Decimal("0.00000001"),
            actual_reported_usd=Decimal("1234.12345678"),
            estimated_usd=Decimal("0"),
            uncertain_usd=Decimal("0.1"),
            cost_by_layer={"l1": Decimal("0.3")},
            cost_by_attempt={},
            reconciliation_status="reconciled",
        )
        dumped = cost.model_dump_json()
        assert '"0.3"' in dumped  # serialized as string, not float
        assert '"0.00000001"' in dumped  # fixed-point, never scientific notation
        assert CostSummary.model_validate_json(dumped) == cost

    def test_aware_datetime_from_json_string(self) -> None:
        event = NodeEvent.model_validate_json(
            '{"event_id":"e1","run_id":"r1","node_name":"input_guard",'
            '"phase":"enter","ts":"2026-12-17T02:47:43Z"}'
        )
        assert event.ts.tzinfo is not None

    def test_naive_datetime_rejected(self) -> None:
        with pytest.raises(ValidationError):
            NodeEvent.model_validate_json(
                '{"event_id":"e1","run_id":"r1","node_name":"n","phase":"enter",'
                '"ts":"2026-12-17T02:47:43"}'
            )

    def test_datetime_string_rejected_in_python_mode(self) -> None:
        with pytest.raises(ValidationError):
            NodeEvent.model_validate(
                {
                    "event_id": "e1",
                    "run_id": "r1",
                    "node_name": "n",
                    "phase": "enter",
                    "ts": "2026-12-17T02:47:43Z",
                }
            )


# --------------------------------------------------------------------------- request limits
class TestPipelineRequest:
    def test_defaults(self) -> None:
        req = PipelineRequest(task="hello", run_budget_cap_usd=Decimal("0.5"))
        assert req.mode == "full"
        assert req.raw_sources == []
        assert req.metadata == {}
        assert req.caller_task_category == "unspecified"

    def test_invalid_mode_rejected(self) -> None:
        with pytest.raises(ValidationError):
            PipelineRequest.model_validate_json(
                '{"task":"t","mode":"single_pass","run_budget_cap_usd":"1"}'
            )

    @pytest.mark.parametrize(
        "key",
        [
            "allow_categories",
            "ALLOW_CATEGORIES",
            "bypass_guard",
            "skip_layers",
            "override_route",
            "user",
            "User",
            " user ",
        ],
    )
    def test_forbidden_metadata_keys(self, key: str) -> None:
        with pytest.raises(ValidationError, match="forbidden metadata key"):
            PipelineRequest(task="t", run_budget_cap_usd=Decimal("1"), metadata={key: "x"})

    def test_metadata_entry_count_limit(self) -> None:
        meta = {f"k{i}": "v" for i in range(17)}
        with pytest.raises(ValidationError):
            PipelineRequest(task="t", run_budget_cap_usd=Decimal("1"), metadata=meta)

    def test_metadata_value_length_limit(self) -> None:
        with pytest.raises(ValidationError, match="length exceeded"):
            PipelineRequest(task="t", run_budget_cap_usd=Decimal("1"), metadata={"k": "v" * 257})

    def test_task_char_limit(self) -> None:
        with pytest.raises(ValidationError):
            PipelineRequest(task="a" * 16001, run_budget_cap_usd=Decimal("1"))

    def test_task_byte_limit_with_multibyte_text(self) -> None:
        # 16000 chars (within the char cap) x 4 bytes = 64000 bytes > 48000.
        with pytest.raises(ValidationError, match="UTF-8 bytes"):
            PipelineRequest(task="\U0001f600" * 16000, run_budget_cap_usd=Decimal("1"))

    def test_sources_combined_byte_limit(self) -> None:
        sources = [make_source(f"S{i:02d}", "x" * 20000) for i in range(6)]
        with pytest.raises(ValidationError, match="raw_sources exceed"):
            PipelineRequest(task="t", run_budget_cap_usd=Decimal("1"), raw_sources=sources)

    def test_source_count_limit(self) -> None:
        sources = [make_source(f"S{i:02d}") for i in range(11)]
        with pytest.raises(ValidationError):
            PipelineRequest(task="t", run_budget_cap_usd=Decimal("1"), raw_sources=sources)

    def test_duplicate_source_ids_rejected(self) -> None:
        with pytest.raises(ValidationError, match="duplicate source_id"):
            PipelineRequest(
                task="t",
                run_budget_cap_usd=Decimal("1"),
                raw_sources=[make_source("S01"), make_source("S01", "other")],
            )


# --------------------------------------------------------------------------- ledger items
class TestLedgerItems:
    def test_requirement_hash_must_match_text(self) -> None:
        with pytest.raises(ValidationError, match="text_sha256"):
            make_requirement(text_sha256=sha256_hex("something else"))

    def test_requirement_id_pattern(self) -> None:
        with pytest.raises(ValidationError):
            make_requirement(rid="REQ-1")

    def test_only_guard_may_independently_verify(self) -> None:
        with pytest.raises(ValidationError, match="independently_verified"):
            make_requirement(status="independently_verified", updated_by_layer="l4")
        ok = make_requirement(status="independently_verified", updated_by_layer="guard")
        assert ok.status == "independently_verified"

    def test_source_hash_must_match_content(self) -> None:
        with pytest.raises(ValidationError, match="content_sha256"):
            SourceRef(source_id="S01", label="d", content="abc", content_sha256=sha256_hex("x"))

    def _ledger(self, **kw: Any) -> ContextLedger:
        task = "Write a summary"
        data: dict[str, Any] = {
            "original_task": task,
            "original_task_sha256": sha256_hex(task),
            "requirements": [make_requirement()],
            "risks": [],
            "contradictions": [],
            "key_findings": [],
            "discarded_findings": [],
            "assumptions": [],
            "source_refs": [],
        }
        data.update(kw)
        return ContextLedger(**data)

    def test_ledger_valid(self) -> None:
        assert self._ledger().projection_version == "v1"

    def test_ledger_duplicate_requirement_ids(self) -> None:
        with pytest.raises(ValidationError, match="duplicate requirement_id"):
            self._ledger(requirements=[make_requirement("R01"), make_requirement("R01", "B")])

    def test_ledger_duplicate_risk_ids(self) -> None:
        risk = RiskItem(
            risk_id="K01", description="d", severity="polish", status="open", source_layer="l1"
        )
        with pytest.raises(ValidationError, match="duplicate risk_id"):
            self._ledger(risks=[risk, risk])

    def test_ledger_task_hash_mismatch(self) -> None:
        with pytest.raises(ValidationError, match="original_task_sha256"):
            self._ledger(original_task_sha256=sha256_hex("tampered"))

    def test_ledger_contradiction_shape_is_typed(self) -> None:
        with pytest.raises(ValidationError):
            self._ledger(
                contradictions=[{"id": "C01", "cause": "vibes", "summary": "s", "status": "open"}]
            )


# --------------------------------------------------------------------------- layer outputs
class TestLayer1Output:
    def test_valid_ok(self) -> None:
        assert Layer1Output.model_validate_json(json.dumps(l1_ok())).status == "ok"

    def test_valid_clarify(self) -> None:
        assert Layer1Output.model_validate_json(json.dumps(l1_clarify())).status == "clarify"

    @pytest.mark.parametrize("missing", list(l1_ok().keys()))
    def test_every_field_is_mandatory(self, missing: str) -> None:
        data = l1_ok()
        del data[missing]
        with pytest.raises(ValidationError):
            Layer1Output.model_validate_json(json.dumps(data))

    def test_invalid_next_hop_fails_closed(self) -> None:
        with pytest.raises(ValidationError):
            Layer1Output.model_validate_json(json.dumps(l1_ok(suggested_next_hop="l2")))

    def test_clarify_with_draft_rejected(self) -> None:
        with pytest.raises(ValidationError, match="empty initial_draft"):
            Layer1Output.model_validate_json(json.dumps(l1_clarify(initial_draft="draft")))

    def test_clarify_without_question_rejected(self) -> None:
        data = l1_clarify()
        data["clarifying_question"] = "  "
        with pytest.raises(ValidationError, match="clarifying_question"):
            Layer1Output.model_validate_json(json.dumps(data))

    def test_clarify_wrong_hop_rejected(self) -> None:
        data = l1_clarify()
        data["suggested_next_hop"] = "review_chain"
        with pytest.raises(ValidationError, match="stop_for_user"):
            Layer1Output.model_validate_json(json.dumps(data))

    def test_ok_cannot_stop_for_user(self) -> None:
        with pytest.raises(ValidationError, match="stop_for_user"):
            Layer1Output.model_validate_json(json.dumps(l1_ok(suggested_next_hop="stop_for_user")))

    def test_ok_requires_requirements(self) -> None:
        with pytest.raises(ValidationError, match="requirement"):
            Layer1Output.model_validate_json(json.dumps(l1_ok(requirements=[])))

    def test_ok_requires_draft(self) -> None:
        with pytest.raises(ValidationError, match="initial_draft"):
            Layer1Output.model_validate_json(json.dumps(l1_ok(initial_draft=" ")))

    def test_ok_with_question_rejected(self) -> None:
        with pytest.raises(ValidationError, match="clarifying_question"):
            Layer1Output.model_validate_json(json.dumps(l1_ok(clarifying_question="why?")))


class TestLayer2And4Output:
    def test_model_cannot_claim_independent_verification(self) -> None:
        data = {
            "requirement_updates": [
                {"requirement_id": "R01", "status": "independently_verified", "evidence": "e"}
            ],
            "risk_updates": [],
            "new_risks": [],
            "contradictions": [],
            "key_findings": [],
            "confidence": "high",
            "confidence_rationale": "r",
        }
        with pytest.raises(ValidationError):
            Layer2Output.model_validate_json(json.dumps(data))

    def _l4(self, **kw: Any) -> dict[str, Any]:
        data: dict[str, Any] = {
            "final_output": "result",
            "requirement_ids_addressed": ["R01"],
            "requirement_ids_unresolved": [],
            "risk_ids_addressed": [],
            "risk_ids_unresolved": [],
            "assumptions_introduced": [],
            "source_ids_used": [],
            "output_format": "markdown",
        }
        data.update(kw)
        return data

    def test_l4_valid(self) -> None:
        assert Layer4Output.model_validate_json(json.dumps(self._l4())).output_format == "markdown"

    def test_l4_addressed_and_unresolved_overlap_rejected(self) -> None:
        with pytest.raises(ValidationError, match="both addressed and unresolved"):
            Layer4Output.model_validate_json(
                json.dumps(self._l4(requirement_ids_unresolved=["R01"]))
            )

    def test_l4_malformed_id_rejected(self) -> None:
        with pytest.raises(ValidationError):
            Layer4Output.model_validate_json(json.dumps(self._l4(risk_ids_addressed=["R01"])))

    def test_l4_duplicate_ids_rejected(self) -> None:
        with pytest.raises(ValidationError, match="duplicate"):
            Layer4Output.model_validate_json(
                json.dumps(self._l4(requirement_ids_addressed=["R01", "R01"]))
            )


# --------------------------------------------------------------------------- responses
class TestResponseContracts:
    def test_ok_response_round_trip(self) -> None:
        resp = response()
        assert PipelineResponse.model_validate_json(resp.model_dump_json()) == resp

    def test_ok_requires_final_output(self) -> None:
        with pytest.raises(ValidationError, match="final_output"):
            response(final_output=None)

    def test_ok_cannot_carry_warnings(self) -> None:
        with pytest.raises(ValidationError, match="ok_with_warnings"):
            response(warnings=["w"])

    def test_ok_with_warnings_requires_warnings(self) -> None:
        with pytest.raises(ValidationError, match="at least one warning"):
            response(status="ok_with_warnings")

    def test_failed_must_not_carry_output(self) -> None:
        err = ErrorEnvelope(code="output_guard_failed", message="m")
        with pytest.raises(ValidationError, match="must not carry final_output"):
            response(status="failed", error=err, lineage=lineage(final_producer="none"))

    def test_failed_requires_error(self) -> None:
        with pytest.raises(ValidationError, match="error envelope"):
            response(status="failed", final_output=None, lineage=lineage(final_producer="none"))

    def test_failed_closed_response_valid(self) -> None:
        resp = response(
            status="failed",
            final_output=None,
            error=ErrorEnvelope(code="output_guard_failed", message="m", failed_layer="l4"),
            lineage=lineage(
                layers_executed=["l1", "l2", "l3", "l4", "repair", "repair"],
                final_producer="none",
                repair_count=2,
            ),
        )
        assert resp.final_output is None

    def test_clarification_contract(self) -> None:
        resp = response(
            status="clarification_required",
            final_output=None,
            clarifying_question="Which audience?",
            lineage=lineage(layers_executed=["l1"], final_producer="none"),
        )
        assert resp.clarifying_question == "Which audience?"
        with pytest.raises(ValidationError):
            response(
                status="clarification_required",
                final_output=None,
                lineage=lineage(layers_executed=["l1"], final_producer="none"),
            )

    def test_lineage_repair_count_consistency(self) -> None:
        with pytest.raises(ValidationError, match="repair_count"):
            lineage(final_producer="layer4_repair_1", repair_count=0)
        with pytest.raises(ValidationError, match="layers_executed"):
            lineage(final_producer="layer4_repair_1", repair_count=1)
        ok = lineage(
            layers_executed=["l1", "l2", "l3", "l4", "repair"],
            final_producer="layer4_repair_1",
            repair_count=1,
        )
        assert ok.repair_count == 1

    def test_lineage_repair_count_max_two(self) -> None:
        with pytest.raises(ValidationError):
            lineage(repair_count=3)

    def test_layer1_auto_only_l1(self) -> None:
        assert lineage(layers_executed=["l1"], final_producer="layer1_auto").final_producer
        with pytest.raises(ValidationError, match="layer1_auto"):
            lineage(layers_executed=["l1", "l2"], final_producer="layer1_auto")

    def test_mock_zero_requires_zero_amounts(self) -> None:
        with pytest.raises(ValidationError, match="mock_zero"):
            CostSummary(
                reserved_usd=Decimal("0.01"),
                actual_reported_usd=Decimal("0"),
                estimated_usd=Decimal("0"),
                uncertain_usd=Decimal("0"),
                cost_by_layer={},
                cost_by_attempt={},
                reconciliation_status="mock_zero",
            )

    def test_negative_cost_rejected(self) -> None:
        with pytest.raises(ValidationError):
            CostSummary(
                reserved_usd=Decimal("-0.01"),
                actual_reported_usd=Decimal("0"),
                estimated_usd=Decimal("0"),
                uncertain_usd=Decimal("0"),
                cost_by_layer={},
                cost_by_attempt={},
                reconciliation_status="none",
            )


class TestAttemptRecord:
    def _attempt(self, **kw: Any) -> dict[str, Any]:
        data: dict[str, Any] = {
            "attempt_id": "a1",
            "run_id": "r1",
            "reservation_id": "res1",
            "tier": "l2",
            "requested_alias": "l2-primary",
            "actual_model": "unknown",
            "provider": "litellm",
            "attempt_number": 1,
            "est_input_tokens": 100,
            "cost_source": "uncertain",
            "latency_ms": 5,
            "status": "timeout",
            "reconciliation_status": "uncertain",
            "ts": datetime(2026, 12, 17, tzinfo=UTC),
        }
        data.update(kw)
        return data

    def test_uncertain_attempt_without_cost_is_valid(self) -> None:
        rec = AttemptRecord(**self._attempt())
        assert rec.computed_cost_usd is None

    def test_priced_cost_source_requires_amount(self) -> None:
        with pytest.raises(ValidationError, match="computed_cost_usd"):
            AttemptRecord(**self._attempt(cost_source="pricing_table"))

    def test_raw_provider_model_cannot_be_requested_alias(self) -> None:
        with pytest.raises(ValidationError):
            AttemptRecord(**self._attempt(requested_alias="gpt-x"))

    def test_attempt_number_bounded_by_tier_limit(self) -> None:
        with pytest.raises(ValidationError):
            AttemptRecord(**self._attempt(attempt_number=4))

    def test_json_round_trip(self) -> None:
        rec = AttemptRecord(
            **self._attempt(
                cost_source="pricing_table",
                computed_cost_usd=Decimal("0.00012345"),
                status="success",
                reconciliation_status="reconciled",
                http_status=200,
            )
        )
        assert AttemptRecord.model_validate_json(rec.model_dump_json()) == rec


# --------------------------------------------------------------------------- error mapping
class TestErrorMapping:
    def test_every_error_code_has_http_status(self) -> None:
        for code in get_args(ErrorCode):
            assert 400 <= http_status_for(code) <= 599

    def test_every_error_code_has_exactly_one_class(self) -> None:
        assert sorted(c.code for c in ERROR_CLASSES) == sorted(get_args(ErrorCode))

    @pytest.mark.parametrize(
        ("code", "status"),
        [
            ("budget_exceeded", 402),
            ("rate_limited", 429),
            ("body_too_large", 413),
            ("unauthorized", 401),
            ("idempotency_conflict", 409),
            ("idempotency_key_in_progress", 409),
            ("dependency_unavailable", 503),
            ("persistence_failed", 503),
        ],
    )
    def test_spec_mandated_statuses(self, code: ErrorCode, status: int) -> None:
        assert http_status_for(code) == status

    def test_error_to_envelope_is_valid_and_safe(self) -> None:
        for cls in ERROR_CLASSES:
            env = cls().to_envelope()
            assert env.code == cls.code
            assert env.message
            assert ErrorEnvelope.model_validate_json(env.model_dump_json()) == env
