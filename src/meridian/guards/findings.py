"""Finding type shared by every guard.

A finding is safe to log and to return to clients: it names *what* rule fired
and *where*, never the matched text itself.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

Severity = Literal["blocking", "warning"]


@dataclass(frozen=True, slots=True)
class GuardFinding:
    """One rule hit.

    * ``category``: stable machine code (e.g. ``injection_signal_detected``).
    * ``rule``: which detector fired (e.g. ``ignore_previous_instructions``).
    * ``location``: ``task``, ``source:S01``, ``metadata``, ``final_output`` ...
    * ``severity``: ``blocking`` fails the check; ``warning`` never does.
    * ``count``: number of matches (never the matches themselves).
    """

    category: str
    rule: str
    location: str
    severity: Severity
    count: int = 1

    def as_warning_text(self) -> str:
        """Compact client-safe string, e.g. ``injection_signal_detected:task:role_tag``."""
        return f"{self.category}:{self.location}:{self.rule}"


def split_by_severity(
    findings: tuple[GuardFinding, ...] | list[GuardFinding],
) -> tuple[tuple[GuardFinding, ...], tuple[GuardFinding, ...]]:
    """Return ``(blocking, warnings)`` preserving order."""
    blocking = tuple(f for f in findings if f.severity == "blocking")
    warnings = tuple(f for f in findings if f.severity == "warning")
    return blocking, warnings
