"""Decimal cost estimates from pricing.yaml (spec 6.3). Never float.

* ``estimate_attempt_usd``: worst-case reservation for one attempt,
  ``(est_input_tokens * input_rate + max_output_tokens * output_rate) / 1e6``
  rounded UP (ROUND_CEILING) to 8 decimal places.
* ``cost_from_usage``: settled cost from reported token usage. Missing usage or
  a missing price is ``None`` (uncertain), never $0, unless the alias is
  explicitly ``is_free: true``.
"""

from __future__ import annotations

from decimal import ROUND_CEILING, Decimal
from typing import Final

from meridian.config import AliasPricing, PricingConfig
from meridian.errors import InternalError

USD_QUANTUM: Final = Decimal("0.00000001")
MAX_LEDGER_USD: Final = Decimal("9999.99999999")  # NUMERIC(12, 8) upper bound
_ZERO: Final = Decimal("0")
_PER_TOKENS: Final = Decimal(1_000_000)


class UnpricedAliasError(InternalError):
    """An alias has no price and is not marked free: nothing can be reserved for it."""

    def __init__(self) -> None:
        super().__init__("No price is configured for the requested model alias.")


def quantize_usd(amount: Decimal) -> Decimal:
    """Round UP to the ledger's 8 decimal places (never under-reserve)."""
    if not isinstance(amount, Decimal) or not amount.is_finite():
        raise InternalError("USD amounts must be finite Decimals")
    return amount.quantize(USD_QUANTUM, rounding=ROUND_CEILING)


def _check_tokens(*counts: int) -> None:
    for count in counts:
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise InternalError("token counts must be non-negative integers")


def pricing_for(pricing: PricingConfig, alias: str) -> AliasPricing:
    entry = pricing.aliases.get(alias)
    if entry is None or not entry.is_priced:
        raise UnpricedAliasError()
    return entry


def estimate_attempt_usd(
    pricing: AliasPricing, *, est_input_tokens: int, max_output_tokens: int
) -> Decimal:
    """Conservative reservation amount for one attempt."""
    _check_tokens(est_input_tokens, max_output_tokens)
    if pricing.is_free:
        return _ZERO
    if pricing.input_usd_per_1m is None or pricing.output_usd_per_1m is None:
        raise UnpricedAliasError()
    raw = (
        Decimal(est_input_tokens) * pricing.input_usd_per_1m
        + Decimal(max_output_tokens) * pricing.output_usd_per_1m
    ) / _PER_TOKENS
    estimate = quantize_usd(raw)
    if estimate > MAX_LEDGER_USD:
        raise InternalError("attempt estimate exceeds the ledger's NUMERIC(12, 8) range")
    return estimate


def cost_from_usage(
    pricing: AliasPricing | None, *, input_tokens: int | None, output_tokens: int | None
) -> Decimal | None:
    """Exact cost from usage, or ``None`` when it cannot be known (=> uncertain)."""
    if pricing is not None and pricing.is_free:
        return _ZERO
    if (
        pricing is None
        or input_tokens is None
        or output_tokens is None
        or pricing.input_usd_per_1m is None
        or pricing.output_usd_per_1m is None
    ):
        return None
    _check_tokens(input_tokens, output_tokens)
    raw = (
        Decimal(input_tokens) * pricing.input_usd_per_1m
        + Decimal(output_tokens) * pricing.output_usd_per_1m
    ) / _PER_TOKENS
    return quantize_usd(raw)
