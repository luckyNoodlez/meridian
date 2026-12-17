"""Context management (Gate 3): ledger registry, projection, prompt framing."""

from meridian.context.ledger import LedgerIntegrityError, LedgerRegistry, nfc_fingerprint
from meridian.context.projection import ContextBudget, ContextSection, Projection, project
from meridian.context.prompts import (
    PROMPT_VERSION,
    ChatMessage,
    new_nonce,
    render_messages,
    system_prompt,
)

__all__ = [
    "PROMPT_VERSION",
    "ChatMessage",
    "ContextBudget",
    "ContextSection",
    "LedgerIntegrityError",
    "LedgerRegistry",
    "Projection",
    "new_nonce",
    "nfc_fingerprint",
    "project",
    "render_messages",
    "system_prompt",
]
