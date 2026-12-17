"""Runtime settings (environment only) and validated YAML configuration.

Design rules:
* Settings come ONLY from the process environment. No ``.env`` file is read, so
  provider keys meant for the litellm container can never leak into ``api``.
* Live mode (MOCK_LLM=false) fails fast at startup if anything required is
  missing or malformed. Error messages name settings, never their values.
* Provider API key variables (L{1-4}_{PRIMARY,BACKUP}_API_KEY) are refused in
  this process in every mode.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Literal, Self, get_args
from urllib.parse import urlsplit

import yaml
from pydantic import Field, SecretStr, ValidationError, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from meridian.budgets.reservations import MIN_RESERVATION_TTL_S
from meridian.errors import ConfigurationError
from meridian.schemas.common import StrictBaseModel, TierName, UsdAmount
from meridian.schemas.requests import (
    CALLER_ID_PATTERN,
    FORBIDDEN_METADATA_KEYS,
    MAX_METADATA_ENTRIES,
    MAX_METADATA_KEY_CHARS,
    MAX_METADATA_VALUE_CHARS,
    MAX_RUN_BUDGET_CAP_USD,
    MAX_SOURCES,
    MAX_SOURCES_TOTAL_BYTES,
    MAX_TASK_BYTES,
    MAX_TASK_CHARS,
)

ALIAS_PATTERN = r"^l[1-4]-(primary|backup)$"
PROVIDER_KEY_ENV_PATTERN = re.compile(r"^L[1-4]_(PRIMARY|BACKUP)_API_KEY$", re.IGNORECASE)
_SHA256_HEX = re.compile(r"^[a-f0-9]{64}$")
_CALLER_ID = re.compile(CALLER_ID_PATTERN)

AliasName = Annotated[str, Field(pattern=ALIAS_PATTERN)]
PositiveSeconds = Annotated[float, Field(gt=0, le=3600)]


# --------------------------------------------------------------------------- #
# Environment settings
# --------------------------------------------------------------------------- #
class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=None,  # never read .env (see module docstring)
        env_prefix="",
        case_sensitive=False,
        extra="ignore",  # the process environment always contains unrelated vars
        hide_input_in_errors=True,
        frozen=True,
    )

    mock_llm: bool = Field(default=True, validation_alias="MOCK_LLM")
    guardrails_enabled: bool = Field(default=False, validation_alias="GUARDRAILS_ENABLED")
    database_url: SecretStr | None = Field(default=None, validation_alias="DATABASE_URL")
    litellm_base_url: str | None = Field(default=None, validation_alias="LITELLM_BASE_URL")
    litellm_master_key: SecretStr | None = Field(
        default=None, validation_alias="LITELLM_MASTER_KEY"
    )
    caller_key_hashes: SecretStr | None = Field(
        default=None, validation_alias="MERIDIAN_CALLER_KEY_HASHES"
    )
    config_dir: Path = Field(default=Path("config"), validation_alias="MERIDIAN_CONFIG_DIR")
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = Field(
        default="INFO", validation_alias="MERIDIAN_LOG_LEVEL"
    )

    @field_validator(
        "database_url",
        "litellm_base_url",
        "litellm_master_key",
        "caller_key_hashes",
        mode="before",
    )
    @classmethod
    def _empty_string_is_unset(cls, value: Any) -> Any:
        # Compose passes `VAR=` as an empty string; treat it as "not configured".
        if isinstance(value, str) and not value.strip():
            return None
        return value


@dataclass(frozen=True, slots=True)
class CallerKeyEntry:
    caller_id: str
    key_sha256: str
    daily_cap_usd: Decimal

    def __repr__(self) -> str:  # never print the hash
        return f"CallerKeyEntry(caller_id={self.caller_id!r}, daily_cap_usd={self.daily_cap_usd})"


def parse_caller_key_hashes(raw: str) -> tuple[CallerKeyEntry, ...]:
    """Parse ``caller_id:sha256hex:cap_usd`` entries separated by commas."""
    entries: list[CallerKeyEntry] = []
    seen_ids: set[str] = set()
    for index, chunk in enumerate(c.strip() for c in raw.split(",")):
        if not chunk:
            continue
        parts = chunk.split(":")
        if len(parts) != 3:  # noqa: PLR2004
            raise ConfigurationError(
                f"MERIDIAN_CALLER_KEY_HASHES entry #{index + 1} must be caller_id:sha256:cap_usd"
            )
        caller_id, key_hash, cap_raw = (p.strip() for p in parts)
        if not _CALLER_ID.fullmatch(caller_id):
            raise ConfigurationError(
                f"MERIDIAN_CALLER_KEY_HASHES entry #{index + 1}: bad caller_id"
            )
        if not _SHA256_HEX.fullmatch(key_hash):
            raise ConfigurationError(
                f"MERIDIAN_CALLER_KEY_HASHES entry #{index + 1}: hash must be 64 lowercase hex"
            )
        try:
            cap = Decimal(cap_raw)
        except ArithmeticError as exc:
            raise ConfigurationError(
                f"MERIDIAN_CALLER_KEY_HASHES entry #{index + 1}: cap is not a decimal"
            ) from exc
        if not cap.is_finite() or cap <= 0:
            raise ConfigurationError(
                f"MERIDIAN_CALLER_KEY_HASHES entry #{index + 1}: cap must be > 0"
            )
        if caller_id in seen_ids:
            raise ConfigurationError("MERIDIAN_CALLER_KEY_HASHES has a duplicate caller_id")
        seen_ids.add(caller_id)
        entries.append(CallerKeyEntry(caller_id, key_hash, cap))
    if not entries:
        raise ConfigurationError("MERIDIAN_CALLER_KEY_HASHES contains no entries")
    return tuple(entries)


# --------------------------------------------------------------------------- #
# YAML configuration models
# --------------------------------------------------------------------------- #
class TierConfig(StrictBaseModel):
    attempt_timeout_s: PositiveSeconds
    aliases: list[AliasName] = Field(min_length=1)
    max_attempts_per_alias: int = Field(ge=1, le=2)
    max_total_attempts: int = Field(ge=1, le=3)
    max_output_tokens: int = Field(gt=0, le=1_000_000)

    @model_validator(mode="after")
    def _attempt_bounds(self) -> Self:
        if len(set(self.aliases)) != len(self.aliases):
            raise ValueError("duplicate alias in tier")
        if self.max_total_attempts > len(self.aliases) * self.max_attempts_per_alias:
            raise ValueError("max_total_attempts exceeds aliases * max_attempts_per_alias")
        return self


class AliasConfig(StrictBaseModel):
    tier: Literal["l1", "l2", "l3", "l4"]
    context_window_tokens: int = Field(gt=0, le=10_000_000)


class DeadlineConfig(StrictBaseModel):
    auto_short_s: PositiveSeconds
    full_s: PositiveSeconds
    min_remaining_for_attempt_s: PositiveSeconds
    http_timeout_margin_s: PositiveSeconds

    @model_validator(mode="after")
    def _ordering(self) -> Self:
        if self.auto_short_s > self.full_s:
            raise ValueError("auto_short_s must be <= full_s")
        if self.http_timeout_margin_s >= self.min_remaining_for_attempt_s:
            raise ValueError("http_timeout_margin_s must be < min_remaining_for_attempt_s")
        return self


class BackoffConfig(StrictBaseModel):
    base_s: PositiveSeconds
    max_s: PositiveSeconds
    retry_after_margin_s: PositiveSeconds


class ContextConfig(StrictBaseModel):
    safety_margin_tokens: int = Field(ge=0)
    fallback_bytes_per_token: float = Field(gt=0, le=8)


class CircuitBreakerConfig(StrictBaseModel):
    failure_threshold: int = Field(ge=1)
    window_s: PositiveSeconds
    open_cooldown_s: PositiveSeconds
    half_open_probes: int = Field(ge=1)


class RepairConfig(StrictBaseModel):
    max_rounds: int = Field(ge=0, le=2)  # invariant: never more than 2 repairs


class ModelsConfig(StrictBaseModel):
    version: Literal[1]
    tiers: dict[TierName, TierConfig]
    aliases: dict[AliasName, AliasConfig]
    deadlines: DeadlineConfig
    backoff: BackoffConfig
    context: ContextConfig
    circuit_breaker: CircuitBreakerConfig
    repair: RepairConfig

    @model_validator(mode="after")
    def _no_cross_tier_aliases(self) -> Self:
        if set(self.tiers) != set(get_args(TierName)):
            raise ValueError("models.yaml must define exactly tiers l1, l2, l3, l4, repair")
        for tier_name, tier in self.tiers.items():
            # Repair rounds run on the L4 tier's aliases; every other tier may only
            # use its own aliases (zero cross-tier fallback).
            owner = "l4" if tier_name == "repair" else tier_name
            for alias in tier.aliases:
                alias_cfg = self.aliases.get(alias)
                if alias_cfg is None:
                    raise ValueError("tier references an undefined alias")
                if alias_cfg.tier != owner:
                    raise ValueError("tier references an alias owned by another tier")
        if self.tiers["repair"].max_total_attempts != 1:
            raise ValueError("repair tier must allow exactly 1 attempt per round")
        return self


class AliasPricing(StrictBaseModel):
    input_usd_per_1m: UsdAmount | None
    output_usd_per_1m: UsdAmount | None
    is_free: bool
    source_url: str | None
    effective_date: date | None

    @property
    def is_priced(self) -> bool:
        return self.is_free or (
            self.input_usd_per_1m is not None and self.output_usd_per_1m is not None
        )

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if (self.input_usd_per_1m is None) != (self.output_usd_per_1m is None):
            raise ValueError("set both input and output rates, or neither")
        if self.input_usd_per_1m is not None and (
            self.source_url is None or self.effective_date is None
        ):
            raise ValueError("priced aliases require source_url and effective_date")
        return self


class PricingConfig(StrictBaseModel):
    pricing_version: str = Field(min_length=1, max_length=64)
    currency: Literal["USD"]
    aliases: dict[AliasName, AliasPricing]


class AutoSkipPolicy(StrictBaseModel):
    allowlist: list[Annotated[str, Field(min_length=1, max_length=64)]]
    max_task_chars: int = Field(gt=0, le=MAX_TASK_CHARS)
    disqualifiers: dict[str, str] = Field(min_length=1)

    @model_validator(mode="after")
    def _regexes_compile(self) -> Self:
        for name, pattern in self.disqualifiers.items():
            try:
                re.compile(pattern, re.IGNORECASE)
            except re.error as exc:
                raise ValueError(f"disqualifier {name!r} is not a valid regex") from exc
        return self


class LimitsPolicy(StrictBaseModel):
    max_body_bytes: int = Field(gt=0, le=262_144)
    max_task_chars: int = Field(gt=0, le=MAX_TASK_CHARS)
    max_task_bytes: int = Field(gt=0, le=MAX_TASK_BYTES)
    max_sources: int = Field(ge=0, le=MAX_SOURCES)
    max_sources_total_bytes: int = Field(ge=0, le=MAX_SOURCES_TOTAL_BYTES)
    max_metadata_entries: int = Field(ge=0, le=MAX_METADATA_ENTRIES)
    max_metadata_key_chars: int = Field(gt=0, le=MAX_METADATA_KEY_CHARS)
    max_metadata_value_chars: int = Field(gt=0, le=MAX_METADATA_VALUE_CHARS)
    max_run_budget_cap_usd: Annotated[UsdAmount, Field(gt=0, le=MAX_RUN_BUDGET_CAP_USD)]


class ConcurrencyPolicy(StrictBaseModel):
    max_inflight_runs: int = Field(ge=1, le=1024)
    per_caller_tokens_per_minute: int = Field(ge=1)
    per_caller_burst: int = Field(ge=1)


class OutputLimitsPolicy(StrictBaseModel):
    """Output Guard size limits (Gate 6: moved from code constants into policy.yaml)."""

    max_output_chars: int = Field(gt=0, le=1_000_000)
    max_output_bytes: int = Field(gt=0, le=4_000_000)
    max_clarifying_question_chars: int = Field(gt=0, le=20_000)

    @model_validator(mode="after")
    def _bytes_cover_chars(self) -> Self:
        if self.max_output_bytes < self.max_output_chars:
            raise ValueError("max_output_bytes must be >= max_output_chars")
        return self


class ApiPolicy(StrictBaseModel):
    """HTTP service knobs (Gate 6). Process-local; no Redis in v1.0."""

    # Readiness probe budget for each dependency check (DB ping, gateway liveliness).
    readiness_timeout_s: Annotated[float, Field(gt=0, le=10)]
    # Retry-After (seconds) sent with 429 when every in-flight run slot is taken.
    saturated_retry_after_s: int = Field(ge=1, le=60)


class GuardrailsPolicy(StrictBaseModel):
    required: bool


class RetentionPolicy(StrictBaseModel):
    retention_days: int = Field(ge=1, le=3650)


class BudgetPolicy(StrictBaseModel):
    """Ledger caps (spec 6.2). Per-caller daily caps come from MERIDIAN_CALLER_KEY_HASHES."""

    global_daily_cap_usd: Annotated[UsdAmount, Field(gt=0)]
    idempotency_lease_s: PositiveSeconds


class PolicyConfig(StrictBaseModel):
    version: Literal[1]
    auto_skip: AutoSkipPolicy
    limits: LimitsPolicy
    output_limits: OutputLimitsPolicy
    forbidden_metadata_keys: list[str]
    concurrency: ConcurrencyPolicy
    api: ApiPolicy
    guardrails: GuardrailsPolicy
    retention: RetentionPolicy
    budgets: BudgetPolicy

    @model_validator(mode="after")
    def _schema_keys_covered(self) -> Self:
        # policy.yaml may add forbidden keys but never drop the schema's hard set.
        configured = {k.strip().lower() for k in self.forbidden_metadata_keys}
        if not configured.issuperset(FORBIDDEN_METADATA_KEYS):
            raise ValueError("forbidden_metadata_keys must include every schema-forbidden key")
        return self


@dataclass(frozen=True, slots=True)
class AppConfig:
    settings: Settings
    models: ModelsConfig
    pricing: PricingConfig
    policy: PolicyConfig
    pricing_sha256: str
    caller_keys: tuple[CallerKeyEntry, ...]


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #
def _read_yaml(path: Path) -> tuple[Any, bytes]:
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise ConfigurationError(f"cannot read config file {path.name}") from exc
    try:
        return yaml.safe_load(raw), raw
    except yaml.YAMLError as exc:
        raise ConfigurationError(f"{path.name} is not valid YAML") from exc


def _validate_yaml[M: StrictBaseModel](model: type[M], data: Any, filename: str) -> M:
    # Round-trip through JSON so strict mode applies JSON rules: quoted decimal
    # strings become Decimal, ISO date strings become date. Unquoted YAML dates or
    # other non-JSON scalars are rejected instead of being coerced silently.
    try:
        as_json = json.dumps(data)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(
            f"{filename} contains a non-JSON scalar (quote dates and decimals)"
        ) from exc
    try:
        return model.model_validate_json(as_json)
    except ValidationError as exc:
        locations = sorted(
            {".".join(str(p) for p in err["loc"]) or "<root>" for err in exc.errors()}
        )
        raise ConfigurationError(
            f"{filename} failed validation at: {', '.join(locations)}"
        ) from None


def find_provider_key_env_vars(environ: Mapping[str, str]) -> list[str]:
    """Names (never values) of provider API key variables present and non-empty."""
    return sorted(k for k, v in environ.items() if PROVIDER_KEY_ENV_PATTERN.match(k) and v)


def _validate_live(settings: Settings, pricing: PricingConfig, models: ModelsConfig) -> str:
    """Fail fast on live-mode misconfiguration. Returns the raw caller-key setting."""
    database_url = settings.database_url
    base_url = settings.litellm_base_url
    master_key = settings.litellm_master_key
    caller_hashes = settings.caller_key_hashes
    if database_url is None or base_url is None or master_key is None or caller_hashes is None:
        missing = [
            env
            for env, value in (
                ("DATABASE_URL", database_url),
                ("LITELLM_BASE_URL", base_url),
                ("LITELLM_MASTER_KEY", master_key),
                ("MERIDIAN_CALLER_KEY_HASHES", caller_hashes),
            )
            if value is None
        ]
        raise ConfigurationError(f"live mode (MOCK_LLM=false) requires: {', '.join(missing)}")
    db_scheme = urlsplit(database_url.get_secret_value()).scheme
    if db_scheme not in {"postgresql", "postgres"}:
        raise ConfigurationError("DATABASE_URL must be a postgresql:// URL")
    base = urlsplit(base_url)
    if base.scheme not in {"http", "https"} or not base.hostname:
        raise ConfigurationError("LITELLM_BASE_URL must be an http(s) URL with a host")
    if base.username or base.password or base.query or base.fragment:
        raise ConfigurationError("LITELLM_BASE_URL must not contain credentials, query or fragment")
    unpriced = sorted(
        alias
        for alias in models.aliases
        if alias not in pricing.aliases or not pricing.aliases[alias].is_priced
    )
    if unpriced:
        raise ConfigurationError(
            "live mode requires pricing (or is_free: true) for aliases: " + ", ".join(unpriced)
        )
    return caller_hashes.get_secret_value()


def load_config(
    settings: Settings | None = None,
    environ: Mapping[str, str] | None = None,
) -> AppConfig:
    """Load and validate everything. Raises ConfigurationError with safe messages."""
    env = os.environ if environ is None else environ
    if settings is None:
        try:
            settings = Settings()
        except ValidationError as exc:
            fields = sorted({".".join(str(p) for p in e["loc"]) for e in exc.errors()})
            raise ConfigurationError(f"invalid environment settings: {', '.join(fields)}") from None

    leaked = find_provider_key_env_vars(env)
    if leaked:
        raise ConfigurationError(
            "provider API keys must only exist in the litellm container; found: "
            + ", ".join(leaked)
        )

    config_dir = settings.config_dir
    models_data, _ = _read_yaml(config_dir / "models.yaml")
    pricing_data, pricing_raw = _read_yaml(config_dir / "pricing.yaml")
    policy_data, _ = _read_yaml(config_dir / "policy.yaml")
    models = _validate_yaml(ModelsConfig, models_data, "models.yaml")
    pricing = _validate_yaml(PricingConfig, pricing_data, "pricing.yaml")
    policy = _validate_yaml(PolicyConfig, policy_data, "policy.yaml")

    if max(t.attempt_timeout_s for t in models.tiers.values()) >= MIN_RESERVATION_TTL_S:
        # The reaper would turn a still-running attempt into "uncertain".
        raise ConfigurationError("every tier attempt_timeout_s must be below the reaper TTL")
    if policy.budgets.idempotency_lease_s <= models.deadlines.full_s:
        # A live run must never lose its Idempotency-Key lease mid-flight.
        raise ConfigurationError("policy.yaml budgets.idempotency_lease_s must exceed full_s")

    if set(pricing.aliases) - set(models.aliases):
        raise ConfigurationError("pricing.yaml prices aliases that models.yaml does not define")

    if settings.guardrails_enabled and importlib.util.find_spec("guardrails") is None:
        raise ConfigurationError(
            "GUARDRAILS_ENABLED=true but the [guardrails] extra is not installed"
        )

    caller_keys: tuple[CallerKeyEntry, ...] = ()
    if not settings.mock_llm:
        caller_keys = parse_caller_key_hashes(_validate_live(settings, pricing, models))
    elif settings.caller_key_hashes is not None:
        # Mock mode needs no callers (CLI), but the HTTP API always authenticates:
        # when hashes are configured they are parsed with the same strict rules.
        caller_keys = parse_caller_key_hashes(settings.caller_key_hashes.get_secret_value())

    return AppConfig(
        settings=settings,
        models=models,
        pricing=pricing,
        policy=policy,
        pricing_sha256=hashlib.sha256(pricing_raw).hexdigest(),
        caller_keys=caller_keys,
    )
