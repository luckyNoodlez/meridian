"""Unicode hardening for untrusted text (spec section 7, Gate 2).

What happens to a string, in order:

1. Invisible control characters are REMOVED and each removal is recorded:
   * zero-width characters U+200B..U+200F and U+FEFF (spec),
   * bidirectional embeddings/overrides/isolates U+202A..U+202E, U+2066..U+2069
     (spec; "Trojan Source" style reordering),
   * Unicode TAG characters U+E0000..U+E007F ([D]: invisible "ASCII smuggling"
     channel, removed for the same reason as zero-width characters).
2. The result is NFC-normalized; a change is recorded.
3. Nothing else is transformed. Homoglyph risks (mixed Latin + Cyrillic/Greek/...
   inside one word, full-width or mathematical look-alikes of ASCII letters) and
   other invisible format characters (Unicode category Cf, e.g. soft hyphen) only
   produce WARNING events, because folding them would change legitimate text.

Tradeoff [D]: U+200C/U+200D (ZWNJ/ZWJ) are legitimate in some scripts and in
emoji sequences. The spec range includes them, so they are removed; the log
records it, and the meaning of ordinary prose survives.

The log is safe to persist: it holds event kinds, code points, counts and
offsets, never the text itself. ``raw_sha256`` hashes the exact input, so the
pipeline never claims unmodified input when it was changed.
"""

from __future__ import annotations

import re
import unicodedata
from collections import Counter
from dataclasses import dataclass, field
from typing import Final, Literal

from meridian.schemas.common import sha256_hex

SanitizationKind = Literal[
    "zero_width_removed",
    "bidi_control_removed",
    "tag_char_removed",
    "nfc_normalized",
    "homoglyph_warning",
    "invisible_format_char_warning",
    "secret_redacted",
]

# Kinds that change the text. The rest are warnings only.
TRANSFORM_KINDS: Final = frozenset(
    {
        "zero_width_removed",
        "bidi_control_removed",
        "tag_char_removed",
        "nfc_normalized",
        "secret_redacted",
    }
)
HIDDEN_CONTROL_KINDS: Final = frozenset(
    {"zero_width_removed", "bidi_control_removed", "tag_char_removed"}
)

ZERO_WIDTH_CODEPOINTS: Final = frozenset({*range(0x200B, 0x2010), 0xFEFF})
BIDI_CONTROL_CODEPOINTS: Final = frozenset({*range(0x202A, 0x202F), *range(0x2066, 0x206A)})
TAG_CODEPOINTS: Final = frozenset(range(0xE0000, 0xE0080))

# Scripts whose letters are commonly confused with Latin letters.
_CONFUSABLE_SCRIPTS: Final = frozenset({"CYRILLIC", "GREEK", "ARMENIAN", "CHEROKEE", "COPTIC"})
_LETTER_RUN: Final = re.compile(r"[^\W\d_]+")
_MAX_LOGGED_CODEPOINTS: Final = 16
_MAX_LOGGED_POSITIONS: Final = 16


def codepoint_label(ch: str) -> str:
    return f"U+{ord(ch):04X}"


@dataclass(frozen=True, slots=True)
class SanitizationEvent:
    """One recorded transformation or warning. Contains no raw text."""

    kind: SanitizationKind
    count: int
    codepoints: tuple[str, ...] = ()
    # First few offsets: into the raw input for removals, into the sanitized text
    # for warnings.
    positions: tuple[int, ...] = ()
    detail: str = ""

    @property
    def transformed(self) -> bool:
        return self.kind in TRANSFORM_KINDS


@dataclass(frozen=True, slots=True)
class SanitizationResult:
    """Sanitized text plus hashes of the exact input and of the sanitized output.

    For a task, ``raw_task_sha256`` is the hash of the text exactly as received
    and ``original_task_sha256`` the hash of the sanitized text that becomes
    ``ContextLedger.original_task``. Sources use the same fields for content.
    """

    text: str
    raw_task_sha256: str
    original_task_sha256: str
    sanitization_log: tuple[SanitizationEvent, ...] = field(default_factory=tuple)

    @property
    def modified(self) -> bool:
        return any(e.transformed for e in self.sanitization_log)

    @property
    def hidden_controls_removed(self) -> bool:
        return any(e.kind in HIDDEN_CONTROL_KINDS for e in self.sanitization_log)

    @property
    def homoglyph_warning(self) -> bool:
        return any(e.kind == "homoglyph_warning" for e in self.sanitization_log)

    def kinds(self) -> frozenset[SanitizationKind]:
        return frozenset(e.kind for e in self.sanitization_log)


def _event_from_hits(kind: SanitizationKind, hits: list[tuple[int, str]]) -> SanitizationEvent:
    distinct = sorted({codepoint_label(ch) for _, ch in hits})
    return SanitizationEvent(
        kind=kind,
        count=len(hits),
        codepoints=tuple(distinct[:_MAX_LOGGED_CODEPOINTS]),
        positions=tuple(pos for pos, _ in hits[:_MAX_LOGGED_POSITIONS]),
    )


def _remove_hidden_controls(raw: str) -> tuple[str, list[SanitizationEvent]]:
    zero_width: list[tuple[int, str]] = []
    bidi: list[tuple[int, str]] = []
    tags: list[tuple[int, str]] = []
    kept: list[str] = []
    for pos, ch in enumerate(raw):
        cp = ord(ch)
        if cp in ZERO_WIDTH_CODEPOINTS:
            zero_width.append((pos, ch))
        elif cp in BIDI_CONTROL_CODEPOINTS:
            bidi.append((pos, ch))
        elif cp in TAG_CODEPOINTS:
            tags.append((pos, ch))
        else:
            kept.append(ch)
    groups: tuple[tuple[SanitizationKind, list[tuple[int, str]]], ...] = (
        ("zero_width_removed", zero_width),
        ("bidi_control_removed", bidi),
        ("tag_char_removed", tags),
    )
    events = [_event_from_hits(kind, hits) for kind, hits in groups if hits]
    return "".join(kept), events


def _script_of(ch: str) -> str:
    name = unicodedata.name(ch, "")
    return name.split(" ", 1)[0] if name else ""


def _is_ascii_lookalike(ch: str) -> bool:
    """Non-ASCII character whose compatibility form is an ASCII letter/digit."""
    if ch.isascii():
        return False
    folded = unicodedata.normalize("NFKC", ch)
    return len(folded) == 1 and folded.isascii() and folded.isalnum()


def detect_homoglyphs(text: str) -> SanitizationEvent | None:
    """Warn on words mixing Latin with confusable scripts, and on ASCII look-alikes."""
    suspicious: Counter[str] = Counter()
    positions: list[int] = []
    mixed_words = 0
    lookalikes = 0
    for match in _LETTER_RUN.finditer(text):
        word = match.group()
        if word.isascii():
            continue
        scripts = {_script_of(ch) for ch in word}
        if "LATIN" in scripts and scripts & _CONFUSABLE_SCRIPTS:
            mixed_words += 1
            positions.append(match.start())
            for ch in word:
                if _script_of(ch) in _CONFUSABLE_SCRIPTS:
                    suspicious[codepoint_label(ch)] += 1
    for pos, ch in enumerate(text):
        if _is_ascii_lookalike(ch):
            lookalikes += 1
            positions.append(pos)
            suspicious[codepoint_label(ch)] += 1
    if not mixed_words and not lookalikes:
        return None
    return SanitizationEvent(
        kind="homoglyph_warning",
        count=mixed_words + lookalikes,
        codepoints=tuple(sorted(suspicious)[:_MAX_LOGGED_CODEPOINTS]),
        positions=tuple(sorted(positions)[:_MAX_LOGGED_POSITIONS]),
        detail=f"mixed_script_words={mixed_words} ascii_lookalikes={lookalikes}",
    )


def detect_invisible_format_chars(text: str) -> SanitizationEvent | None:
    """Warn on remaining invisible format characters (category Cf) such as U+00AD."""
    hits = [(pos, ch) for pos, ch in enumerate(text) if unicodedata.category(ch) == "Cf"]
    if not hits:
        return None
    return _event_from_hits("invisible_format_char_warning", hits)


def sanitize_text(raw: str) -> SanitizationResult:
    """Remove hidden controls, NFC-normalize, and record every change and warning."""
    without_controls, events = _remove_hidden_controls(raw)
    normalized = unicodedata.normalize("NFC", without_controls)
    if normalized != without_controls:
        events.append(
            SanitizationEvent(
                kind="nfc_normalized",
                count=1,
                detail=f"chars {len(without_controls)}->{len(normalized)}",
            )
        )
    for warning in (detect_homoglyphs(normalized), detect_invisible_format_chars(normalized)):
        if warning is not None:
            events.append(warning)
    return SanitizationResult(
        text=normalized,
        raw_task_sha256=sha256_hex(raw),
        original_task_sha256=sha256_hex(normalized),
        sanitization_log=tuple(events),
    )


def with_extra_transform(
    result: SanitizationResult, new_text: str, event: SanitizationEvent
) -> SanitizationResult:
    """Return ``result`` with a further recorded transformation (e.g. secret redaction)."""
    return SanitizationResult(
        text=new_text,
        raw_task_sha256=result.raw_task_sha256,
        original_task_sha256=sha256_hex(new_text),
        sanitization_log=(*result.sanitization_log, event),
    )
