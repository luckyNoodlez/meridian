"""HTTP routes (spec 2): ``POST /v1/runs``, ``GET /v1/runs/{run_id}``, health.

``POST /v1/runs`` order of checks (cheapest first, nothing paid before all pass):

1. ``Authorization: Bearer`` -> caller (401)          4. JSON body -> ``PipelineRequest`` (422)
2. per-caller token bucket (429 + Retry-After)         5. in-flight slot (429) / draining (503)
3. ``Idempotency-Key`` header, 16-128 safe chars (422)  6. run (idempotent claim inside the runner)

Run outcomes keep the ``PipelineResponse`` body; the HTTP status follows the
envelope code (``errors.http_status_for``): ok / ok_with_warnings /
clarification_required -> 200, budget_exceeded -> 402, tier_exhausted -> 502 ...
A completed Idempotency-Key replays the stored response with
``Idempotency-Replayed: true`` and zero model calls. Same key + different body
-> 409 ``idempotency_conflict``; same body still running -> 409
``idempotency_key_in_progress`` + ``Retry-After: 5``.
"""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Final

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError

from meridian.api.app import SECURITY_HEADERS, ApiService, service_of
from meridian.errors import InvalidRequestError, http_status_for
from meridian.execution.idempotency import validate_idempotency_key
from meridian.pipeline.runner import RunResult
from meridian.schemas.requests import PipelineRequest
from meridian.schemas.responses import ErrorEnvelope, PipelineResponse

logger = logging.getLogger("meridian.api")
router = APIRouter()

_SUCCESS: Final = frozenset({"ok", "ok_with_warnings", "clarification_required"})
_RUN_ID: Final = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_JSON_MEDIA_TYPE: Final = "application/json"
_REQUEST_FIELDS: Final = frozenset(PipelineRequest.model_fields)


# --------------------------------------------------------------------------- helpers
def _json_response(body: str, status_code: int, extra: dict[str, str] | None = None) -> Response:
    headers = dict(SECURITY_HEADERS)
    headers.update(extra or {})
    return Response(body, status_code=status_code, media_type=_JSON_MEDIA_TYPE, headers=headers)


def _status_for(response: PipelineResponse) -> int:
    if response.status in _SUCCESS or response.error is None:
        return 200
    return http_status_for(response.error.code)


def _parse_request(raw: bytes) -> PipelineRequest:
    """Strict JSON parse. Errors name top-level schema fields only (never values or
    client-chosen keys such as metadata entries)."""
    try:
        return PipelineRequest.model_validate_json(raw)
    except ValidationError as exc:
        fields = sorted(
            {
                str(err["loc"][0])
                if err["loc"] and str(err["loc"][0]) in _REQUEST_FIELDS
                else "body"
                for err in exc.errors()
            }
        )
        raise InvalidRequestError(
            "The request body failed validation.", violation_categories=tuple(fields)
        ) from None


def _check_content_type(request: Request) -> None:
    media_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if media_type != _JSON_MEDIA_TYPE:
        raise InvalidRequestError("Content-Type must be application/json.")


def _log_run(
    service: ApiService, result: RunResult, caller_id: str, started: float, http_status: int
) -> None:
    response = result.response
    logger.info(
        "run_finished",
        extra={
            "run_id": response.run_id,
            "caller_id": caller_id,
            "status": response.status,
            "error_code": response.error.code if response.error else None,
            "http_status": http_status,
            "replayed": result.replayed,
            "attempts": len(result.attempts),
            "duration_ms": round((time.monotonic() - started) * 1000),
            "mode": service.mode,
        },
    )


# --------------------------------------------------------------------------- health
@router.get("/health/live")
async def health_live() -> JSONResponse:
    """Process liveness. Unauthenticated, no dependency probes (Docker healthcheck)."""
    return JSONResponse({"status": "ok"}, headers=dict(SECURITY_HEADERS))


@router.get("/health/ready")
async def health_ready(request: Request) -> JSONResponse:
    """Dependency readiness (DB ping + gateway liveliness). Authenticated (spec 7)."""
    service = service_of(request)
    service.authenticator.authenticate(request.headers.get("authorization"))
    ready, checks = await service.readiness()
    body = {"status": "ready" if ready else "not_ready", "mode": service.mode, "checks": checks}
    return JSONResponse(body, status_code=200 if ready else 503, headers=dict(SECURITY_HEADERS))


# --------------------------------------------------------------------------- runs
@router.post("/v1/runs")
async def create_run(request: Request) -> Response:
    started = time.monotonic()
    service = service_of(request)
    caller = service.authenticator.authenticate(request.headers.get("authorization"))
    service.rate_limiter.check(caller.caller_id)
    key = request.headers.get("idempotency-key")
    if key is None:
        raise InvalidRequestError("The Idempotency-Key header is required.")
    validate_idempotency_key(key)
    _check_content_type(request)
    pipeline_request = _parse_request(await request.body())
    service.admit()
    with service.inflight.slot():
        result = await service.runner.execute(
            pipeline_request, caller_id=caller.caller_id, idempotency_key=key
        )
    response = result.response
    http_status = _status_for(response)
    _log_run(service, result, caller.caller_id, started, http_status)
    extra = {"Idempotency-Replayed": "true"} if result.replayed else {}
    return _json_response(response.model_dump_json(), http_status, extra)


@router.get("/v1/runs/{run_id}")
async def get_run(run_id: str, request: Request) -> Response:
    """The caller's own run: 200 + stored response, or 202 while it is still running.

    Unknown ids and other callers' runs are both 404 (no existence oracle).
    """
    service = service_of(request)
    caller = service.authenticator.authenticate(request.headers.get("authorization"))
    record = await service.runner.store.get_run(run_id) if _RUN_ID.fullmatch(run_id) else None
    if record is None or record.caller_id != caller.caller_id:
        envelope = ErrorEnvelope(code="invalid_request", message="Run not found.")
        return _json_response(json.dumps({"error": envelope.model_dump(mode="json")}), 404)
    if record.response_json is None:
        body = {"run_id": record.run_id, "status": record.status}
        return _json_response(json.dumps(body), 202, {"Retry-After": "5"})
    return _json_response(record.response_json, 200)


__all__ = ["router"]
