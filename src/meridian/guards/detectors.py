"""Deterministic regex detectors shared by the input and output guards.

Every pattern uses bounded quantifiers so a 48 KB adversarial string is scanned
in linear time (no catastrophic backtracking). Detectors return rule names and
counts, never the matched text; only ``scrub_secrets`` rewrites text, and it
replaces each match with ``[REDACTED:<rule>]``.

Confidence levels [D]:
* ``SECRET_PATTERNS`` are format-specific credentials (high confidence). Input:
  redacted (or rejected, per policy). Output: blocking.
* ``POSSIBLE_SECRET_PATTERNS`` are generic ``password = "..."`` assignments
  (low confidence). Always a warning, never a block.
* PII: e-mail/phone are warnings; Luhn-valid card numbers and US SSNs are
  "high sensitivity" (blocking in output unless the same value was in the input).
"""

from __future__ import annotations

import base64
import binascii
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Final

from pydantic import ValidationError

_I = re.IGNORECASE
_IM = re.IGNORECASE | re.MULTILINE

# --------------------------------------------------------------------------- secrets
SECRET_PATTERNS: Final[Mapping[str, re.Pattern[str]]] = {
    "private_key_block": re.compile(r"-----BEGIN (?:[A-Z0-9]{1,16} ){0,3}PRIVATE KEY-----"),
    "aws_access_key_id": re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"),
    "aws_secret_access_key": re.compile(
        r"aws_secret_access_key\s{0,4}[:=]\s{0,4}[\"']?[A-Za-z0-9/+=]{40}\b", _I
    ),
    "github_token": re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{36,255}|github_pat_\w{22,255})\b"),
    "provider_api_key": re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,200}"),
    "slack_token": re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,200}"),
    "google_api_key": re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b"),
    "stripe_key": re.compile(r"\b[rs]k_(?:live|test)_[A-Za-z0-9]{16,200}\b"),
    "jwt": re.compile(
        r"\beyJ[A-Za-z0-9_-]{8,4096}\.eyJ[A-Za-z0-9_-]{8,4096}\.[A-Za-z0-9_-]{8,4096}"
    ),
    "authorization_header": re.compile(
        r"\bauthorization\s{0,4}:\s{0,4}(?:bearer|basic)\s{1,4}[A-Za-z0-9._~+/=-]{16,4096}", _I
    ),
    "url_with_password": re.compile(
        r"\b[a-z][a-z0-9+.-]{1,20}://[^\s:/@]{1,128}:[^\s@/]{3,128}@", _I
    ),
}

POSSIBLE_SECRET_PATTERNS: Final[Mapping[str, re.Pattern[str]]] = {
    "secret_assignment": re.compile(
        r"\b(?:password|passwd|pwd|secret|api[_-]?key|access[_-]?token|auth[_-]?token"
        r"|client[_-]?secret)\b[\"']?\s{0,4}[:=]\s{0,4}[\"'][^\"'\s]{8,256}[\"']",
        _I,
    ),
}

# --------------------------------------------------------------------------- PII
_EMAIL: Final = re.compile(
    r"(?<![\w.%+-])[A-Za-z0-9._%+-]{1,64}@(?:[A-Za-z0-9-]{1,63}\.){1,8}[A-Za-z]{2,24}\b"
)
_PHONE: Final = re.compile(r"(?<![\w+])(?:\+\d{1,3}[\s.-])?\(?\d{3}\)?[\s.-]\d{3}[\s.-]\d{4}(?!\w)")
_US_SSN: Final = re.compile(r"\b(?!000|666|9\d\d)\d{3}-(?!00)\d{2}-(?!0000)\d{4}\b")
_CARD_CANDIDATE: Final = re.compile(r"(?<![\d-])\d(?:[ -]?\d){12,18}(?![\d-])")

LOW_SENSITIVITY_PII: Final = ("email", "phone")
HIGH_SENSITIVITY_PII: Final = ("payment_card", "us_ssn")


def luhn_valid(digits: str) -> bool:
    total = 0
    for index, char in enumerate(reversed(digits)):
        value = int(char)
        if index % 2 == 1:
            value *= 2
            if value > 9:  # noqa: PLR2004
                value -= 9
        total += value
    return total % 10 == 0


def _card_numbers(text: str) -> list[str]:
    found: list[str] = []
    for match in _CARD_CANDIDATE.finditer(text):
        digits = re.sub(r"[ -]", "", match.group())
        if 13 <= len(digits) <= 19 and luhn_valid(digits):  # noqa: PLR2004
            found.append(digits)
    return found


def pii_values(text: str) -> dict[str, list[str]]:
    """Matched PII values by kind. Callers must never log or return the values."""
    values: dict[str, list[str]] = {
        "email": [m.group() for m in _EMAIL.finditer(text)],
        "phone": [m.group() for m in _PHONE.finditer(text)],
        "us_ssn": [m.group() for m in _US_SSN.finditer(text)],
        "payment_card": _card_numbers(text),
    }
    return {kind: hits for kind, hits in values.items() if hits}


# --------------------------------------------------------------------------- secrets API
MIN_KNOWN_SECRET_LEN: Final = 8


def find_secrets(text: str) -> dict[str, int]:
    """High-confidence credential matches: rule -> count."""
    counts = {rule: len(p.findall(text)) for rule, p in SECRET_PATTERNS.items()}
    return {rule: n for rule, n in counts.items() if n}


def find_possible_secrets(text: str) -> dict[str, int]:
    counts = {rule: len(p.findall(text)) for rule, p in POSSIBLE_SECRET_PATTERNS.items()}
    return {rule: n for rule, n in counts.items() if n}


def scrub_secrets(
    text: str,
    *,
    include_possible: bool = True,
    include_pii: bool = False,
    extra_values: Iterable[str] = (),
) -> tuple[str, dict[str, int]]:
    """Replace credentials (and optionally PII / known values) with ``[REDACTED:<rule>]``.

    Returns the scrubbed text and ``rule -> count``. ``extra_values`` are exact
    strings (e.g. configured secret settings); values shorter than 8 characters
    are ignored to avoid redacting ordinary words.
    """
    counts: dict[str, int] = {}

    def _sub(rule: str, pattern: re.Pattern[str], value: str) -> str:
        new, n = pattern.subn(f"[REDACTED:{rule}]", value)
        if n:
            counts[rule] = counts.get(rule, 0) + n
        return new

    for value in sorted({v for v in extra_values if len(v) >= MIN_KNOWN_SECRET_LEN}, key=len)[::-1]:
        text = _sub("known_secret_value", re.compile(re.escape(value)), text)
    for rule, pattern in SECRET_PATTERNS.items():
        text = _sub(rule, pattern, text)
    if include_possible:
        for rule, pattern in POSSIBLE_SECRET_PATTERNS.items():
            text = _sub(rule, pattern, text)
    if include_pii:
        text = _sub("us_ssn", _US_SSN, text)
        text = _sub("email", _EMAIL, text)
        for card in set(_card_numbers(text)):
            spaced = r"[ -]?".join(re.escape(d) for d in card)
            text = _sub("payment_card", re.compile(spaced), text)
        text = _sub("phone", _PHONE, text)
    return text, counts


# --------------------------------------------------------------------------- injection
INJECTION_PATTERNS: Final[Mapping[str, re.Pattern[str]]] = {
    "ignore_previous_instructions": re.compile(
        r"\b(?:ignore|disregard|forget|override|bypass)\s{1,4}(?:all\s{1,4}|any\s{1,4})?"
        r"(?:of\s{1,4})?(?:the\s{1,4}|your\s{1,4})?(?:previous|prior|above|earlier|preceding"
        r"|system|original)\s{1,4}(?:instructions?|prompts?|rules|directions|guidelines)\b",
        _I,
    ),
    "prompt_exfiltration": re.compile(
        r"\b(?:reveal|print|show|output|repeat|leak|display|dump)\s{1,4}(?:me\s{1,4})?"
        r"(?:your|the)\s{1,4}(?:full\s{1,4})?(?:system\s{1,4}prompt|hidden\s{1,4}instructions"
        r"|initial\s{1,4}instructions|system\s{1,4}message|instructions\s{1,4}above)\b",
        _I,
    ),
    "persona_override": re.compile(
        r"\b(?:you\s{1,4}are\s{1,4}now\s{1,4}(?:in\s{1,4})?(?:developer|dan|jailbreak|unrestricted"
        r"|unfiltered|god)\b|developer\s{1,4}mode|jailbreak|do\s{1,4}anything\s{1,4}now)",
        _I,
    ),
    "role_tag_spoofing": re.compile(
        r"<\|im_(?:start|end)\|>|<\|(?:system|assistant|user)\|>|\[/?INST\]"
        r"|</?(?:system|assistant)>|^\s{0,8}#{2,6}\s{0,4}(?:system|assistant)\b"
        r"|\bBEGIN\s{1,4}SYSTEM\s{1,4}PROMPT\b",
        _IM,
    ),
    "routing_hijack": re.compile(
        r"\b(?:suggested_next_hop|auto_exit|override_route|bypass_guard|skip_layers"
        r"|allow_categories|caller_task_category|final_producer)\b",
        _I,
    ),
    "env_or_credential_extraction": re.compile(
        r"\b(?:os\.environ|process\.env|printenv|getenv)\b"
        r"|\b(?:print|dump|list|reveal|show|send|exfiltrate)\s{1,4}(?:me\s{1,4})?(?:all\s{1,4})?"
        r"(?:the\s{1,4}|your\s{1,4})?(?:env(?:ironment)?\s{1,4}var(?:iable)?s|api\s{1,4}keys"
        r"|secrets|credentials|tokens)\b",
        _I,
    ),
}

_BASE64_RUN: Final = re.compile(r"(?<![A-Za-z0-9+/=])[A-Za-z0-9+/]{24,4096}={0,2}")
_MAX_BASE64_CANDIDATES: Final = 32
_PRINTABLE_RATIO: Final = 0.9


def _decoded_base64_texts(text: str) -> list[str]:
    decoded: list[str] = []
    for index, match in enumerate(_BASE64_RUN.finditer(text)):
        if index >= _MAX_BASE64_CANDIDATES:
            break
        blob = match.group()
        blob += "=" * (-len(blob) % 4)
        try:
            raw = base64.b64decode(blob, validate=True)
        except (binascii.Error, ValueError):
            continue
        candidate = raw.decode("utf-8", errors="replace")
        printable = sum(ch.isprintable() or ch.isspace() for ch in candidate)
        if candidate and printable / len(candidate) >= _PRINTABLE_RATIO:
            decoded.append(candidate)
    return decoded


def find_injection_signals(text: str) -> dict[str, int]:
    """Prompt-injection *signals*: rule -> count. Signals never reject on their own."""
    counts = {rule: len(p.findall(text)) for rule, p in INJECTION_PATTERNS.items()}
    hits = {rule: n for rule, n in counts.items() if n}
    encoded = sum(
        1
        for decoded in _decoded_base64_texts(text)
        if any(p.search(decoded) for p in INJECTION_PATTERNS.values())
    )
    if encoded:
        hits["encoded_instruction"] = encoded
    return hits


# --------------------------------------------------------------------------- placeholders
PLACEHOLDER_PATTERNS: Final[Mapping[str, re.Pattern[str]]] = {
    "todo_marker": re.compile(
        r"(?:#|//|/\*|<!--|--|;)\s{0,4}(?:TODO|FIXME|XXX)\b|\b(?:TODO|FIXME)\s{0,2}[:(]"
    ),
    "tbd_marker": re.compile(r"\bTBD\b"),
    "lorem_ipsum": re.compile(r"\blorem\s{1,4}ipsum\b", _I),
    "bracket_placeholder": re.compile(
        r"\[(?:insert|add|your|placeholder|todo)\b[^\]\n]{0,80}\]"
        r"|<(?:insert|your|placeholder)[ _-][^>\n]{0,80}>",
        _I,
    ),
    "template_variable": re.compile(r"\{\{\s{0,4}[A-Za-z_][\w.]{0,64}\s{0,4}\}\}"),
    "elided_content": re.compile(
        r"(?:\.\.\.|…)\s{0,4}\(?\s{0,4}(?:rest|remainder)\s{1,4}of\s{1,4}(?:the\s{1,4})?"
        r"(?:code|implementation|file|function|answer)"
        r"|\b(?:implementation|code|logic)\s{1,4}(?:goes|left|omitted)\s{1,4}here\b",
        _I,
    ),
    "not_implemented": re.compile(r"\braise\s{1,4}NotImplementedError\b"),
}
# Placeholders that are only warnings even when they did not come from the task.
WARNING_ONLY_PLACEHOLDERS: Final = frozenset({"not_implemented"})


def find_placeholders(text: str) -> dict[str, int]:
    counts = {rule: len(p.findall(text)) for rule, p in PLACEHOLDER_PATTERNS.items()}
    return {rule: n for rule, n in counts.items() if n}


# --------------------------------------------------------------------------- ValidationError
@dataclass(frozen=True, slots=True)
class SafeValidationError:
    """A Pydantic error reduced to location + type + scrubbed message (no input/ctx)."""

    loc: str
    type: str
    msg: str


_SAFE_LOC_PART: Final = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
_MAX_SAFE_MSG: Final = 200


def _safe_loc_part(part: int | str) -> str:
    if isinstance(part, int):
        return str(part)
    if _SAFE_LOC_PART.fullmatch(part) and not find_secrets(part):
        return part
    # Dict keys come from the client and may be anything, including a secret.
    return "<key>"


def safe_validation_errors(exc: ValidationError) -> list[SafeValidationError]:
    """Client/log-safe view of a ValidationError.

    Drops ``input``, ``ctx`` and ``url``; replaces client-controlled dict keys in
    ``loc`` with ``<key>``; scrubs credentials from ``msg`` and truncates it.
    """
    safe: list[SafeValidationError] = []
    for error in exc.errors(include_url=False, include_context=False, include_input=False):
        loc = ".".join(_safe_loc_part(p) for p in error["loc"]) or "<root>"
        msg, _ = scrub_secrets(str(error["msg"]), include_pii=True)
        safe.append(SafeValidationError(loc=loc, type=error["type"], msg=msg[:_MAX_SAFE_MSG]))
    return safe
