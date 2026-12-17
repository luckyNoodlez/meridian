"""Gate 6: JSON log formatter data minimisation."""

from __future__ import annotations

import json
import logging
import sys

from meridian.observability.logging import JsonFormatter, configure_logging

SECRET_PROMPT = "please summarise my password hunter2 for me"


def _record(**extra: object) -> logging.LogRecord:
    record = logging.LogRecord(
        "meridian.api", logging.INFO, __file__, 1, "run_finished %s", (SECRET_PROMPT,), None
    )
    for key, value in extra.items():
        setattr(record, key, value)
    return record


def test_only_scalar_extras_are_emitted() -> None:
    line = JsonFormatter().format(
        _record(run_id="r1", latency_ms=12, ok=True, codes=["a", "b"], body={"task": SECRET_PROMPT})
    )
    payload = json.loads(line)
    assert payload["event"] == "run_finished %s"  # args are never interpolated
    assert payload["run_id"] == "r1"
    assert payload["latency_ms"] == 12
    assert payload["codes"] == ["a", "b"]
    assert payload["body"] == "<dict>"
    assert SECRET_PROMPT not in line
    assert "\n" not in line


def test_long_strings_are_truncated() -> None:
    payload = json.loads(JsonFormatter().format(_record(note="x" * 1000)))
    assert len(payload["note"]) == 256


def _fail() -> None:
    raise ValueError(SECRET_PROMPT)


def test_exception_text_is_never_formatted() -> None:
    try:
        _fail()
    except ValueError:
        exc_info = sys.exc_info()
    record = _record()
    record.exc_info = exc_info
    line = JsonFormatter().format(record)
    assert json.loads(line)["exception_type"] == "ValueError"
    assert SECRET_PROMPT not in line
    assert "Traceback" not in line


def test_configure_logging_is_idempotent() -> None:
    logger = logging.getLogger("meridian")
    before = list(logger.handlers)
    propagate = logger.propagate
    level = logger.level
    try:
        configure_logging("WARNING")
        configure_logging("WARNING")
        added = [h for h in logger.handlers if h not in before]
        assert len(added) <= 1
        assert all(isinstance(h.formatter, JsonFormatter) for h in added)
        assert logger.level == logging.WARNING
    finally:
        for handler in [h for h in logger.handlers if h not in before]:
            logger.removeHandler(handler)
        logger.propagate = propagate
        logger.setLevel(level)
