"""Builders shared by the Gate 2 guard tests.

Credential-shaped test values are assembled at runtime so no secret-looking
literal is ever committed (keeps future gitleaks runs clean).
"""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

from meridian.schemas import (
    ContextLedger,
    PipelineRequest,
    RequirementItem,
    RiskItem,
    SourceRef,
    sha256_hex,
)

FAKE_AWS_KEY_ID = "AKIA" + "Q" * 16
FAKE_PROVIDER_KEY = "sk-" + "ant-" + "x" * 32
FAKE_GITHUB_TOKEN = "ghp_" + "a1" * 18
FAKE_SLACK_TOKEN = "xoxb-" + "1234567890-abcdef"
FAKE_GOOGLE_KEY = "AIza" + "B" * 35
FAKE_STRIPE_KEY = "sk_" + "live_" + "c" * 24
FAKE_JWT = "eyJ" + "h" * 12 + ".eyJ" + "p" * 12 + "." + "s" * 16
FAKE_PRIVATE_KEY = "-----BEGIN RSA " + "PRIVATE KEY-----\nMIIE...\n"
FAKE_AUTH_HEADER = "Authorization: Bearer " + "t" * 24
FAKE_DB_URL = "postgresql://app:" + "hunter2pw" + "@db:5432/meridian"
FAKE_AWS_SECRET = "aws_secret_access_key = " + "S" * 40
VISA_TEST_CARD = "4111 1111 1111 1111"
FAKE_SSN = "123-45-" + "6789"


def make_source(sid: str = "S01", content: str = "external text") -> SourceRef:
    return SourceRef(
        source_id=sid, label="doc", content=content, content_sha256=sha256_hex(content)
    )


def make_request(
    task: str = "Summarize the attached release notes in three bullet points.",
    *,
    sources: list[SourceRef] | None = None,
    metadata: dict[str, str] | None = None,
    mode: str = "full",
) -> PipelineRequest:
    return PipelineRequest.model_validate(
        {
            "task": task,
            "mode": mode,
            "raw_sources": sources or [],
            "metadata": metadata or {},
            "run_budget_cap_usd": Decimal("1.00"),
        }
    )


def unchecked_request(**fields: Any) -> PipelineRequest:
    """Bypass schema validation to prove the guard is independent defense in depth."""
    data: dict[str, Any] = {
        "task": "hello",
        "mode": "full",
        "raw_sources": [],
        "caller_task_category": "unspecified",
        "run_budget_cap_usd": Decimal("1.00"),
        "metadata": {},
    }
    data.update(fields)
    return PipelineRequest.model_construct(**data)


def make_requirement(
    rid: str = "R01", text: str = "Do the thing", priority: str = "normal"
) -> RequirementItem:
    return RequirementItem(
        requirement_id=rid,
        original_text=text,
        text_sha256=sha256_hex(text),
        priority=priority,  # type: ignore[arg-type]
        status="acknowledged",
    )


def make_risk(kid: str = "K01", severity: str = "load_bearing", status: str = "open") -> RiskItem:
    return RiskItem(
        risk_id=kid,
        description="A risk",
        severity=severity,  # type: ignore[arg-type]
        status=status,  # type: ignore[arg-type]
        source_layer="l2",
    )


def make_ledger(
    task: str = "Write a summary of the release notes.",
    *,
    requirements: list[RequirementItem] | None = None,
    risks: list[RiskItem] | None = None,
    sources: list[SourceRef] | None = None,
) -> ContextLedger:
    return ContextLedger(
        original_task=task,
        original_task_sha256=sha256_hex(task),
        requirements=requirements if requirements is not None else [make_requirement()],
        risks=risks or [],
        contradictions=[],
        key_findings=[],
        discarded_findings=[],
        assumptions=[],
        source_refs=sources or [],
    )


def l4_json(**overrides: Any) -> str:
    data: dict[str, Any] = {
        "final_output": "Here is the summary.",
        "requirement_ids_addressed": ["R01"],
        "requirement_ids_unresolved": [],
        "risk_ids_addressed": [],
        "risk_ids_unresolved": [],
        "assumptions_introduced": [],
        "source_ids_used": [],
        "output_format": "plain",
    }
    data.update(overrides)
    return json.dumps(data)
