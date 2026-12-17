"""One-line JSON logs with data minimisation (spec 7).

Only the message, level, logger name, timestamp and ``extra`` fields whose
values are plain scalars (str/int/float/bool/None) or lists of those are
emitted. Exception text and tracebacks are NEVER formatted: they can carry
prompt text, driver messages or secrets. Call sites log IDs, lengths, hashes,
durations, token counts, costs and error codes only.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Final

_STANDARD_ATTRS: Final = frozenset(
    vars(logging.LogRecord("x", logging.INFO, "x", 0, "x", None, None))
) | {"message", "asctime", "taskName"}
_SCALARS: Final = (str, int, float, bool, type(None))
_MAX_FIELD_CHARS: Final = 256
_HANDLER_NAME: Final = "meridian-json"


def _safe(value: object) -> object:
    if isinstance(value, str):
        return value[:_MAX_FIELD_CHARS]
    if isinstance(value, _SCALARS):
        return value
    if isinstance(value, list | tuple) and all(isinstance(v, _SCALARS) for v in value):
        return [_safe(v) for v in value]
    return f"<{type(value).__name__}>"


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": str(record.msg)[:_MAX_FIELD_CHARS],
        }
        for key, value in vars(record).items():
            if key not in _STANDARD_ATTRS and not key.startswith("_"):
                payload[key] = _safe(value)
        if record.exc_info:
            payload["exception_type"] = (
                record.exc_info[0].__name__ if record.exc_info[0] else "unknown"
            )
        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_logging(level: str = "INFO") -> None:
    """Attach one JSON stderr handler to the ``meridian`` logger (idempotent)."""
    logger = logging.getLogger("meridian")
    logger.setLevel(level)
    if any(h.get_name() == _HANDLER_NAME for h in logger.handlers):
        return
    handler = logging.StreamHandler()
    handler.set_name(_HANDLER_NAME)
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)
    logger.propagate = False


__all__ = ["JsonFormatter", "configure_logging"]
