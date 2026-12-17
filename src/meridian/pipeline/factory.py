"""Mode-aware construction of a ready ``PipelineRunner`` (Gate 5 wiring).

``open_pipeline_runner(config)`` is an async context manager:

* MOCK_LLM=true  -> ``MockClient`` + ``MockStore`` + ``ZeroCostReservations``
  (the in-memory $0 stand-in). Nothing network-related is imported or opened:
  no httpx client, no Postgres pool.
* MOCK_LLM=false -> ``LiteLLMClient`` (one HTTP call per attempt) +
  ``PostgresRunStore`` + ``PostgresLedger`` (authoritative per-attempt
  reservations with the global and per-caller daily caps), sharing one
  ``PostgresDatabase`` pool.

Resources the factory opened are closed on exit (the HTTP client and, unless
the caller passed its own ``database``, the pool). On Windows, run it under
``persistence.postgres_store.run_async`` (psycopg needs a selector loop).
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

from meridian.config import AppConfig
from meridian.errors import ConfigurationError
from meridian.execution.client import MockClient, build_gateway_client
from meridian.pipeline.runner import PipelineRunner

if TYPE_CHECKING:
    import httpx

    from meridian.persistence.postgres_store import PostgresDatabase


@asynccontextmanager
async def open_pipeline_runner(
    config: AppConfig,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    database: PostgresDatabase | None = None,
    **runner_kwargs: Any,
) -> AsyncIterator[PipelineRunner]:
    """Yield a runner wired for ``config.settings.mock_llm``.

    ``transport`` (tests only) replaces the live HTTP transport; ``database``
    reuses an already-open pool (the caller then owns its lifecycle).
    ``runner_kwargs`` pass through to ``PipelineRunner`` (clocks, sleep, ids).
    """
    settings = config.settings
    if settings.mock_llm:
        if transport is not None or database is not None:
            raise ConfigurationError("MOCK_LLM=true is zero-network: no transport or database")
        yield PipelineRunner(config, client=MockClient(), **runner_kwargs)
        return

    # Live mode only: these imports never happen in mock mode.
    from meridian.budgets.ledger import caller_caps_from  # noqa: PLC0415
    from meridian.persistence.postgres_store import (  # noqa: PLC0415
        PostgresDatabase,
        PostgresLedger,
        PostgresRunStore,
    )

    if not config.caller_keys:
        raise ConfigurationError("live mode requires MERIDIAN_CALLER_KEY_HASHES callers")
    owns_database = database is None
    if database is None:
        if settings.database_url is None:
            raise ConfigurationError("live mode requires DATABASE_URL")
        database = await PostgresDatabase.open(settings.database_url.get_secret_value())
    try:
        client = build_gateway_client(settings, transport=transport)
        try:
            ledger = PostgresLedger(
                database,
                pricing=config.pricing,
                global_daily_cap_usd=config.policy.budgets.global_daily_cap_usd,
                caller_daily_cap=caller_caps_from(
                    {entry.caller_id: entry.daily_cap_usd for entry in config.caller_keys}
                ),
            )
            yield PipelineRunner(
                config,
                client=client,
                store=PostgresRunStore(database),
                reservations=ledger,
                **runner_kwargs,
            )
        finally:
            await client.aclose()
    finally:
        if owns_database:
            await database.close()
