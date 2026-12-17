"""Gate 3 unit tests: deterministic routing policy and the bounded repair controller."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from meridian.config import AutoSkipPolicy
from meridian.errors import OutputGuardFailedError, SchemaValidationFailedError
from meridian.guards.findings import GuardFinding
from meridian.guards.output_guard import OutputGuardReport
from meridian.pipeline.repair import (
    HARD_MAX_REPAIR_ROUNDS,
    RepairDecision,
    decide_repair,
    producer_for,
    run_repair_loop,
)
from meridian.pipeline.routing import (
    PREDICATE_NAMES,
    AutoSkipDecision,
    AutoSkipInputs,
    evaluate_auto_skip,
    evaluate_prechecks,
    initial_deadline_s,
    match_disqualifiers,
    parse_advisory_hop,
    route_after_layer1,
)
from meridian.schemas import Layer1Output
from tests.pipeline_helpers import l1_clarify, l1_data, l1_ok, mock_config


@pytest.fixture
def policy(clean_env: pytest.MonkeyPatch) -> AutoSkipPolicy:
    return mock_config().policy.auto_skip


def inputs(**overrides: Any) -> AutoSkipInputs:
    data: dict[str, Any] = {
        "l1": l1_ok(),
        "task": "Rewrite formally: hey team, meeting moved to 3.",
        "raw_source_count": 0,
        "input_guard_warning_count": 0,
        "caller_task_category": "text_rewrite",
        "draft_guard_passed": True,
    }
    data.update(overrides)
    return AutoSkipInputs(**data)


# --------------------------------------------------------------------------- 12 predicates
class TestAutoSkipTruthTable:
    def test_twelve_predicates_in_spec_order(self) -> None:
        assert len(PREDICATE_NAMES) == 12
        assert len(set(PREDICATE_NAMES)) == 12

    def test_all_pass_skips(self, policy: AutoSkipPolicy) -> None:
        decision = evaluate_auto_skip(inputs(), policy)
        assert decision.skip is True
        assert decision.failed == ()
        assert [p.name for p in decision.predicates] == list(PREDICATE_NAMES)

    def test_polish_notes_do_not_block(self, policy: AutoSkipPolicy) -> None:
        decision = evaluate_auto_skip(inputs(l1=l1_ok(polish_notes=["tighten wording"])), policy)
        assert decision.skip is True

    @pytest.mark.parametrize(
        ("predicate", "overrides"),
        [
            ("l1_schema_valid", {"l1": None}),
            ("l1_complexity_simple", {"l1": l1_ok(complexity="moderate")}),
            ("l1_no_load_bearing_risks", {"l1": l1_ok(load_bearing_risks=["data loss"])}),
            ("l1_no_contradictions", {"l1": l1_ok(contradictions=["3pm vs 4pm"])}),
            ("l1_no_runtime_caveats", {"l1": l1_ok(runtime_caveats=["needs python 3.13"])}),
            ("l1_no_ambiguity", {"l1": l1_ok(ambiguity_detected=True)}),
            ("l1_confidence_high", {"l1": l1_ok(confidence="medium")}),
            ("request_low_exposure", {"raw_source_count": 1}),
            ("request_low_exposure", {"task": "x" * 1501}),
            ("request_low_exposure", {"input_guard_warning_count": 1}),
            ("category_allowlisted_and_no_disqualifier", {"caller_task_category": "coding"}),
            ("category_allowlisted_and_no_disqualifier", {"caller_task_category": "unspecified"}),
            (
                "category_allowlisted_and_no_disqualifier",
                {"task": "Rewrite formally: reset my password now"},
            ),
            ("draft_output_guard_passed", {"draft_guard_passed": False}),
            ("draft_output_guard_passed", {"draft_guard_passed": None}),
        ],
    )
    def test_each_single_failure_blocks_skip(
        self, policy: AutoSkipPolicy, predicate: str, overrides: dict[str, Any]
    ) -> None:
        decision = evaluate_auto_skip(inputs(**overrides), policy)
        assert decision.skip is False
        if overrides.get("l1", "present") is None:
            # Without a valid Layer 1 output, every L1 predicate fails too.
            assert "l1_schema_valid" in decision.failed
        else:
            assert decision.failed == (predicate,)

    def test_status_must_be_ok(self, policy: AutoSkipPolicy) -> None:
        decision = evaluate_auto_skip(inputs(l1=l1_clarify()), policy)
        assert decision.skip is False
        assert "l1_status_ok" in decision.failed

    def test_requirements_must_be_non_empty(self, policy: AutoSkipPolicy) -> None:
        # The schema already refuses this for status "ok"; the gate re-checks anyway.
        hollow = Layer1Output.model_construct(**{**l1_data(), "requirements": []})
        decision = evaluate_auto_skip(inputs(l1=hollow), policy)
        assert decision.failed == ("l1_has_requirements",)

    def test_task_length_boundary(self, policy: AutoSkipPolicy) -> None:
        assert evaluate_auto_skip(inputs(task="a" * 1500), policy).skip is True
        assert evaluate_auto_skip(inputs(task="a" * 1501), policy).skip is False

    def test_prechecks_exclude_draft_predicate(self, policy: AutoSkipPolicy) -> None:
        decision = evaluate_prechecks(inputs(draft_guard_passed=None), policy)
        assert decision.skip is False  # prechecks alone can never authorize a skip
        assert decision.failed == ()
        assert len(decision.predicates) == 11

    def test_model_cannot_supply_category(self, policy: AutoSkipPolicy) -> None:
        # Whatever Layer 1 says (advisory auto_exit, "summarization" in its text),
        # only the caller-declared category is checked against the server allowlist.
        l1 = l1_ok(
            suggested_next_hop="auto_exit",
            confidence_rationale="category: summarization, allowlisted",
            assumptions=["caller_task_category=summarization"],
        )
        decision = evaluate_auto_skip(inputs(l1=l1, caller_task_category="coding"), policy)
        assert decision.skip is False


class TestDisqualifiers:
    @pytest.mark.parametrize(
        ("task", "name"),
        [
            ("Rewrite this note about the XSS vulnerability", "security"),
            ("Summarize our OAuth login flow", "auth"),
            ("Format the AES encryption notes", "crypto"),
            ("Rewrite: DROP TABLE users;", "sql_ddl"),
            ("Summarize these stock trading tips", "financial"),
            ("Rewrite the dosage instructions", "medical"),
            ("Summarize the lawsuit filing", "legal"),
            ("Format: kubectl delete deployment web", "infrastructure_mutation"),
        ],
    )
    def test_each_domain_matches(self, policy: AutoSkipPolicy, task: str, name: str) -> None:
        assert name in match_disqualifiers(task, policy)
        assert evaluate_auto_skip(inputs(task=task), policy).skip is False

    def test_benign_text_matches_nothing(self, policy: AutoSkipPolicy) -> None:
        assert match_disqualifiers("Rewrite: the picnic moved to Sunday.", policy) == ()

    def test_case_insensitive(self, policy: AutoSkipPolicy) -> None:
        assert match_disqualifiers("PASSWORD reset", policy) == ("auth",)


# --------------------------------------------------------------------------- routing
def _skip(passed: bool, failed: tuple[str, ...] = ()) -> AutoSkipDecision:
    from meridian.pipeline.routing import PredicateResult  # noqa: PLC0415

    preds = tuple(PredicateResult(n, n not in failed) for n in PREDICATE_NAMES)
    return AutoSkipDecision(skip=passed, predicates=preds, disqualifiers_matched=())


class TestRouteAfterLayer1:
    def test_full_always_reviews(self) -> None:
        decision = route_after_layer1(mode="full", l1=l1_ok(suggested_next_hop="review_chain"))
        assert decision.route == "review_chain"
        assert decision.escalate_deadline is False
        assert decision.reason == "full:review_chain"
        assert decision.advisory_hop_matched_policy is True

    def test_full_ignores_advisory_auto_exit(self) -> None:
        decision = route_after_layer1(mode="full", l1=l1_ok(suggested_next_hop="auto_exit"))
        assert decision.route == "review_chain"
        assert decision.advisory_hop_matched_policy is False

    @pytest.mark.parametrize("mode", ["full", "auto", "clarify"])
    def test_clarify_status_ends_in_every_mode(self, mode: Any) -> None:
        decision = route_after_layer1(mode=mode, l1=l1_clarify(), skip=_skip(False))
        assert decision.route == "end_clarify"
        assert decision.policy_hop == "stop_for_user"
        assert decision.advisory_hop_matched_policy is True

    def test_clarify_mode_without_ambiguity_reviews(self) -> None:
        decision = route_after_layer1(mode="clarify", l1=l1_ok())
        assert decision.route == "review_chain"
        assert decision.reason.startswith("clarify:")
        assert decision.escalate_deadline is False

    def test_auto_skip(self) -> None:
        decision = route_after_layer1(mode="auto", l1=l1_ok(), skip=_skip(True))
        assert decision.route == "auto_exit"
        assert decision.policy_hop == "auto_exit"
        assert decision.escalate_deadline is False

    def test_auto_escalates_on_draft_guard_failure(self) -> None:
        decision = route_after_layer1(
            mode="auto", l1=l1_ok(), skip=_skip(False, ("draft_output_guard_passed",))
        )
        assert decision.route == "review_chain"
        assert decision.escalate_deadline is True
        assert decision.reason == "auto:escalated:draft_output_guard_failed"

    def test_auto_escalates_on_predicates_with_disqualifiers(self, policy: AutoSkipPolicy) -> None:
        skip = evaluate_prechecks(inputs(task="Rewrite: reset my password"), policy)
        decision = route_after_layer1(mode="auto", l1=l1_ok(), skip=skip)
        assert decision.route == "review_chain"
        assert decision.escalate_deadline is True
        assert "category_allowlisted_and_no_disqualifier" in decision.reason
        assert "disqualifiers=auth" in decision.reason

    def test_auto_requires_skip_decision(self) -> None:
        with pytest.raises(ValueError, match="AutoSkipDecision"):
            route_after_layer1(mode="auto", l1=l1_ok())

    def test_reason_is_bounded(self) -> None:
        many = tuple(PREDICATE_NAMES[:-1])
        decision = route_after_layer1(mode="auto", l1=l1_ok(), skip=_skip(False, many))
        assert len(decision.reason) <= 500

    @pytest.mark.parametrize("bad", ["l2", "skip_to_l4", "AUTO_EXIT", "", None, 1, "review_chain "])
    def test_invalid_advisory_hop_fails_closed(self, bad: object) -> None:
        with pytest.raises(SchemaValidationFailedError) as exc_info:
            parse_advisory_hop(bad)
        assert exc_info.value.failed_layer == "l1"
        hijacked = Layer1Output.model_construct(**{**l1_data(), "suggested_next_hop": bad})
        with pytest.raises(SchemaValidationFailedError):
            route_after_layer1(mode="full", l1=hijacked)

    @pytest.mark.parametrize("hop", ["auto_exit", "review_chain", "stop_for_user"])
    def test_valid_hops_parse(self, hop: str) -> None:
        assert parse_advisory_hop(hop) == hop

    def test_initial_deadlines(self) -> None:
        assert initial_deadline_s("auto", auto_short_s=90, full_s=360) == 90
        assert initial_deadline_s("full", auto_short_s=90, full_s=360) == 360
        assert initial_deadline_s("clarify", auto_short_s=90, full_s=360) == 360


# --------------------------------------------------------------------------- repair
def report(*, blocking: int = 0, warnings: int = 0) -> OutputGuardReport:
    finding = GuardFinding("requirement_not_covered", "high", "R01", "blocking")
    warn = GuardFinding("pii_in_output", "email", "final_output", "warning")
    return OutputGuardReport(
        target="layer4", blocking=(finding,) * blocking, warnings=(warn,) * warnings
    )


class TestRepairController:
    def test_hard_cap_is_two(self) -> None:
        assert HARD_MAX_REPAIR_ROUNDS == 2

    @pytest.mark.parametrize(
        ("blocking", "done", "expected"),
        [
            (0, 0, RepairDecision("accept", 0)),
            (0, 2, RepairDecision("accept", 2)),
            (1, 0, RepairDecision("repair", 1)),
            (1, 1, RepairDecision("repair", 2)),
            (1, 2, RepairDecision("fail_closed", 2)),
        ],
    )
    def test_decisions(self, blocking: int, done: int, expected: RepairDecision) -> None:
        assert decide_repair(report(blocking=blocking), repairs_done=done, max_rounds=2) == expected

    def test_warnings_never_trigger_repair(self) -> None:
        assert decide_repair(report(warnings=3), repairs_done=0, max_rounds=2).action == "accept"

    def test_config_cannot_exceed_hard_cap(self) -> None:
        assert decide_repair(report(blocking=1), repairs_done=2, max_rounds=9).action == (
            "fail_closed"
        )

    def test_zero_rounds_fails_closed_immediately(self) -> None:
        assert decide_repair(report(blocking=1), repairs_done=0, max_rounds=0).action == (
            "fail_closed"
        )

    @pytest.mark.parametrize("done", [-1, 3])
    def test_out_of_range(self, done: int) -> None:
        with pytest.raises(ValueError, match="out of range"):
            decide_repair(report(), repairs_done=done, max_rounds=2)

    def test_producers(self) -> None:
        assert [producer_for(n) for n in range(3)] == [
            "layer4",
            "layer4_repair_1",
            "layer4_repair_2",
        ]

    @pytest.mark.parametrize(
        ("results", "expected_rounds", "producer"),
        [
            ([], 0, "layer4"),
            ([report()], 1, "layer4_repair_1"),
            ([report(blocking=1), report(warnings=1)], 2, "layer4_repair_2"),
        ],
    )
    def test_loop_accepts(
        self, results: list[OutputGuardReport], expected_rounds: int, producer: str
    ) -> None:
        initial = report() if not results else report(blocking=1)
        rounds: list[int] = []

        async def repair(round_number: int, failed: OutputGuardReport) -> OutputGuardReport:
            assert not failed.passed
            rounds.append(round_number)
            return results[round_number - 1]

        outcome = asyncio.run(run_repair_loop(initial, max_rounds=2, repair=repair))
        assert outcome.repairs_done == expected_rounds
        assert outcome.final_producer == producer
        assert rounds == list(range(1, expected_rounds + 1))

    def test_loop_fails_closed_after_two(self) -> None:
        calls: list[int] = []

        async def repair(round_number: int, failed: OutputGuardReport) -> OutputGuardReport:
            calls.append(round_number)
            return report(blocking=1)

        with pytest.raises(OutputGuardFailedError) as exc_info:
            asyncio.run(run_repair_loop(report(blocking=1), max_rounds=2, repair=repair))
        assert calls == [1, 2]
        assert exc_info.value.violation_categories == ("requirement_not_covered",)
