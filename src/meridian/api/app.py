"""FastAPI application factory (spec 2 / 7 / 8).

``create_app()`` is what Uvicorn runs (``uvicorn meridian.api.app:create_app
--factory``). It loads and validates configuration at import of the factory
(fail fast: a bad config never starts serving), then the lifespan:

* startup: opens the Postgres pool (live mode only) and the pipeline runner
  (``pipeline.factory.open_pipeline_runner``: LiteLLM client + Postgres run
  store + Postgres ledger, or the zero-network mock set);
* shutdown: stops admitting runs (503 ``dependency_unavailable``), waits up to
  ``drain_timeout_s`` for in-flight runs, then closes the HTTP client and the
  pool. Uvicorn's own graceful shutdown (``--timeout-graceful-shutdown``)
  drains connections first; compose gives the container a matching
  ``stop_grace_period``.

Safety properties:

* ``max_body_size`` = ``policy.limits.max_body_bytes`` (256 KiB): FastAPI
  answers 413, mapped to ``body_too_large``.
* Every error is an ``ErrorEnvelope`` with a fixed, safe message. Validation
  errors name schema fields only (never values, never client-chosen keys).
  Unexpected exceptions are logged by type name only and become 500
  ``internal_error``.
* No OpenAPI/docs routes: only ``/health/live`` is unauthenticated (spec 7).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.datastructures import Headers
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ASGIApp, Receive, Scope, Send

from meridian import __version__
from meridian.api.auth import CallerAuthenticator, InflightLimiter, TokenBucketLimiter
from meridian.config import AppConfig, load_config
from meridian.errors import (
    BodyTooLargeError,
    DependencyUnavailableError,
    InternalError,
    InvalidRequestError,
    MeridianError,
)
from meridian.observability.logging import configure_logging
from meridian.pipeline.factory import open_pipeline_runner
from meridian.pipeline.runner import PipelineRunner
from meridian.schemas.responses import ErrorEnvelope

if TYPE_CHECKING:
    import httpx

    from meridian.persistence.postgres_store import PostgresDatabase

logger = logging.getLogger("meridian.api")

HTTP_PAYLOAD_TOO_LARGE: Final = 413
HTTP_UNAUTHORIZED: Final = 401
HTTP_SERVER_ERROR: Final = 500
DEFAULT_DRAIN_TIMEOUT_S: Final = 30.0
# Applied to every response: API payloads are per-caller and never cacheable.
SECURITY_HEADERS: Final = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}


@dataclass(slots=True)
class ApiService:
    """Request-independent state shared by the routes (one per app)."""

    config: AppConfig
    runner: PipelineRunner
    authenticator: CallerAuthenticator
    rate_limiter: TokenBucketLimiter
    inflight: InflightLimiter
    database: PostgresDatabase | None = None
    draining: bool = False
    started_at: float = field(default_factory=time.monotonic)

    @property
    def mode(self) -> str:
        return "mock" if self.config.settings.mock_llm else "live"

    def admit(self) -> None:
        if self.draining:
            raise DependencyUnavailableError("The service is shutting down; retry later.")

    async def readiness(self) -> tuple[bool, dict[str, str]]:
        timeout_s = self.config.policy.api.readiness_timeout_s
        checks: dict[str, str] = {"accepting_runs": "no" if self.draining else "yes"}
        if self.config.settings.mock_llm:
            checks["database"] = "skipped_mock"
            checks["gateway"] = "mock"
            return not self.draining, checks
        db_ok, gw_ok = await asyncio.gather(
            self._database_ready(timeout_s),
            self.runner.gateway_ready(timeout_s=timeout_s),
        )
        checks["database"] = "ok" if db_ok else "unavailable"
        checks["gateway"] = "ok" if gw_ok else "unavailable"
        return db_ok and gw_ok and not self.draining, checks

    async def _database_ready(self, timeout_s: float) -> bool:
        if self.database is None:
            return False
        from meridian.persistence.postgres_store import ping  # noqa: PLC0415 - live only

        return await ping(self.database, timeout_s=timeout_s)


def service_of(request: Request) -> ApiService:
    service = getattr(request.app.state, "service", None)
    if not isinstance(service, ApiService):  # pragma: no cover - lifespan always sets it
        raise DependencyUnavailableError("The service is starting; retry later.")
    return service


# --------------------------------------------------------------------------- errors
def error_response(exc: MeridianError) -> JSONResponse:
    headers = dict(SECURITY_HEADERS)
    if exc.retry_after_s is not None:
        headers["Retry-After"] = str(exc.retry_after_s)
    if exc.http_status == HTTP_UNAUTHORIZED:
        headers["WWW-Authenticate"] = 'Bearer realm="meridian"'
    body = {"error": exc.to_envelope().model_dump(mode="json")}
    return JSONResponse(body, status_code=exc.http_status, headers=headers)


def _plain_error(status_code: int, envelope: ErrorEnvelope) -> JSONResponse:
    return JSONResponse(
        {"error": envelope.model_dump(mode="json")},
        status_code=status_code,
        headers=dict(SECURITY_HEADERS),
    )


async def _meridian_error_handler(_request: Request, exc: Exception) -> JSONResponse:
    if not isinstance(exc, MeridianError):  # pragma: no cover - registered for MeridianError
        return error_response(InternalError())
    return error_response(exc)


async def _http_error_handler(_request: Request, exc: Exception) -> JSONResponse:
    status = exc.status_code if isinstance(exc, StarletteHTTPException) else HTTP_SERVER_ERROR
    if status == HTTP_PAYLOAD_TOO_LARGE:
        return error_response(BodyTooLargeError())
    if status >= HTTP_SERVER_ERROR:
        return error_response(InternalError())
    # 404 / 405 and friends: the route itself is wrong. [D] There is no
    # dedicated ErrorEnvelope code, so they use invalid_request with the real status.
    message = "Not found." if status == 404 else "The request is not valid for this endpoint."  # noqa: PLR2004
    return _plain_error(status, ErrorEnvelope(code="invalid_request", message=message))


async def _validation_error_handler(_request: Request, _exc: Exception) -> JSONResponse:
    # FastAPI's default handler echoes the offending input; never do that.
    return error_response(InvalidRequestError())


async def _unexpected_error_handler(_request: Request, exc: Exception) -> JSONResponse:
    # Type name only: messages and tracebacks can carry prompt text or secrets.
    logger.error("unhandled_exception", extra={"exception_type": type(exc).__name__})
    return error_response(InternalError())


class _DeclaredLengthGuard:
    """Outermost ASGI layer: a declared ``Content-Length`` above the limit gets the
    413 ``body_too_large`` envelope before anything reads the body.

    FastAPI's ``max_body_size`` still enforces the limit on the bytes actually
    received (chunked bodies); for a declared oversize length Starlette would
    otherwise answer with a plain-text 413 instead of our envelope.
    """

    def __init__(self, app: ASGIApp, max_body_size: int) -> None:
        self._app = app
        self._max = max_body_size

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            declared = Headers(scope=scope).get("content-length")
            if declared is not None and declared.isdigit() and int(declared) > self._max:
                await error_response(BodyTooLargeError())(scope, receive, send)
                return
        await self._app(scope, receive, send)


class MeridianAPI(FastAPI):
    """FastAPI with the declared-length guard wrapped around the whole stack."""

    def build_middleware_stack(self) -> ASGIApp:
        stack = super().build_middleware_stack()
        if self.max_body_size is None:  # pragma: no cover - create_app always sets it
            return stack
        return _DeclaredLengthGuard(stack, self.max_body_size)


# --------------------------------------------------------------------------- factory
def create_app(
    config: AppConfig | None = None,
    *,
    gateway_transport: httpx.AsyncBaseTransport | None = None,
    database: PostgresDatabase | None = None,
    runner: PipelineRunner | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    drain_timeout_s: float = DEFAULT_DRAIN_TIMEOUT_S,
    runner_kwargs: dict[str, Any] | None = None,
    configure_logs: bool | None = None,
) -> FastAPI:
    """Build the app. ``gateway_transport`` / ``database`` / ``runner`` / ``runner_kwargs``
    are test seams.

    A passed ``database`` or ``runner`` stays owned by the caller (not closed on
    shutdown). With ``runner``, nothing is opened: the runner is served as is.
    ``configure_logs`` (default: only when the factory loads the config itself,
    i.e. under Uvicorn) installs the JSON log handler.
    """
    if configure_logs is None:
        configure_logs = config is None
    cfg = config if config is not None else load_config()
    if configure_logs:
        configure_logging(cfg.settings.log_level)
    authenticator = CallerAuthenticator(cfg.caller_keys)  # fails fast without callers
    concurrency = cfg.policy.concurrency

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with AsyncExitStack() as stack:
            db = database
            if not cfg.settings.mock_llm and db is None and runner is None:
                from meridian.persistence.postgres_store import (  # noqa: PLC0415
                    PostgresDatabase,
                )

                if cfg.settings.database_url is None:  # pragma: no cover - load_config checks
                    raise DependencyUnavailableError(failed_layer="persistence")
                db = await PostgresDatabase.open(cfg.settings.database_url.get_secret_value())
                stack.push_async_callback(db.close)
            active = runner or await stack.enter_async_context(
                open_pipeline_runner(
                    cfg,
                    transport=gateway_transport,
                    database=db,
                    **(runner_kwargs or {}),
                )
            )
            service = ApiService(
                config=cfg,
                runner=active,
                authenticator=authenticator,
                rate_limiter=TokenBucketLimiter(
                    tokens_per_minute=concurrency.per_caller_tokens_per_minute,
                    burst=concurrency.per_caller_burst,
                    monotonic=monotonic,
                ),
                inflight=InflightLimiter(
                    max_inflight=concurrency.max_inflight_runs,
                    retry_after_s=cfg.policy.api.saturated_retry_after_s,
                ),
                database=db,
            )
            app.state.service = service
            logger.info("api_started", extra={"mode": service.mode})
            try:
                yield
            finally:
                service.draining = True
                deadline = time.monotonic() + drain_timeout_s
                while service.inflight.inflight and time.monotonic() < deadline:
                    await asyncio.sleep(0.1)
                logger.info("api_stopping", extra={"inflight_runs": service.inflight.inflight})

    app = MeridianAPI(
        title="MERIDIAN",
        version=__version__,
        lifespan=lifespan,
        max_body_size=cfg.policy.limits.max_body_bytes,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.add_exception_handler(MeridianError, _meridian_error_handler)
    app.add_exception_handler(StarletteHTTPException, _http_error_handler)
    app.add_exception_handler(RequestValidationError, _validation_error_handler)
    app.add_exception_handler(Exception, _unexpected_error_handler)

    from meridian.api.routes import router  # noqa: PLC0415 - routes import service_of

    app.include_router(router)
    return app


__all__ = ["ApiService", "create_app", "error_response", "service_of"]
