"""Bounded Layer 4 repair controller (spec 4.4). At most 2 repairs, then fail closed.

    L4 initial -> OutputGuard
      pass                -> accept (final_producer "layer4")
      blocking violation  -> Repair 1 (one attempt) -> OutputGuard
        pass              -> accept ("layer4_repair_1")
        fail              -> Repair 2 (one attempt) -> OutputGuard
          pass            -> accept ("layer4_repair_2")
          fail            -> FAIL CLOSED: output_guard_failed, no final_output

Warnings never trigger a repair; they turn ``ok`` into ``ok_with_warnings``.
``max_rounds`` comes from models.yaml but is hard-capped at 2 here as well.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final, Literal

from meridian.errors import OutputGuardFailedError
from meridian.guards.output_guard import OutputGuardReport
from meridian.schemas.common import FinalProducer

HARD_MAX_REPAIR_ROUNDS: Final = 2
RepairAction = Literal["accept", "repair", "fail_closed"]

_PRODUCER_BY_ROUND: Final[dict[int, FinalProducer]] = {
    0: "layer4",
    1: "layer4_repair_1",
    2: "layer4_repair_2",
}


@dataclass(frozen=True, slots=True)
class RepairDecision:
    action: RepairAction
    next_round: int  # the repair round to run next (only meaningful for "repair")


def decide_repair(
    report: OutputGuardReport, *, repairs_done: int, max_rounds: int
) -> RepairDecision:
    """Pure decision after one Output Guard check."""
    if repairs_done < 0 or repairs_done > HARD_MAX_REPAIR_ROUNDS:
        raise ValueError("repairs_done out of range")
    limit = min(max_rounds, HARD_MAX_REPAIR_ROUNDS)
    if report.passed:
        return RepairDecision("accept", repairs_done)
    if repairs_done < limit:
        return RepairDecision("repair", repairs_done + 1)
    return RepairDecision("fail_closed", repairs_done)


def producer_for(repairs_done: int) -> FinalProducer:
    return _PRODUCER_BY_ROUND[repairs_done]


@dataclass(frozen=True, slots=True)
class RepairOutcome:
    report: OutputGuardReport
    repairs_done: int

    @property
    def final_producer(self) -> FinalProducer:
        return producer_for(self.repairs_done)


RepairStep = Callable[[int, OutputGuardReport], Awaitable[OutputGuardReport]]


async def run_repair_loop(
    initial: OutputGuardReport,
    *,
    max_rounds: int,
    repair: RepairStep,
) -> RepairOutcome:
    """Drive the bounded loop. ``repair(round, failed_report)`` returns the new report.

    Raises ``OutputGuardFailedError`` (fail closed) when blocking violations
    remain after the last allowed round.
    """
    report = initial
    repairs_done = 0
    while True:
        decision = decide_repair(report, repairs_done=repairs_done, max_rounds=max_rounds)
        if decision.action == "accept":
            return RepairOutcome(report=report, repairs_done=repairs_done)
        if decision.action == "fail_closed":
            raise OutputGuardFailedError(
                failed_layer="output_guard",
                violation_categories=report.violation_categories,
            )
        report = await repair(decision.next_round, report)
        repairs_done = decision.next_round
