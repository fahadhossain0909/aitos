"""Structured JSON logging for AITOS.

Every log line is machine-readable and suitable for centralized ingestion.
High-frequency paths should prefer DEBUG or sampled/periodic INFO logging.

Formatting and stdout writes are handed to a listener thread: the trading
event loop must never pay JSON serialization or a blocking pipe write for a
log line. The queue preserves record order from a single producer thread.
"""

from __future__ import annotations

import atexit
import json
import logging
import queue
import sys
import time
from datetime import datetime, timezone
from logging.handlers import QueueHandler, QueueListener
from typing import Any

SENSITIVE_KEYS = {
    "api_key",
    "api_secret",
    "secret",
    "password",
    "token",
    "authorization",
}

_LISTENER: QueueListener | None = None
_LISTENER_ATEXIT_REGISTERED = False
# A stalled stdout/Docker pipe must not let LogRecords (including exception
# frames) grow without bound in the listener queue.
LOG_QUEUE_MAXSIZE = 100_000
_DROPPED_LOG_RECORDS = [0]


def _safe_context(context: dict[str, Any]) -> dict[str, Any]:
    """Redact credential-like context before it reaches the log sink."""
    safe: dict[str, Any] = {}
    for key, value in context.items():
        safe[key] = "[REDACTED]" if key.lower() in SENSITIVE_KEYS else value
    return safe


class JSONFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
        }
        extra = getattr(record, "aitos_extra", None)
        if extra:
            payload.update(_safe_context(extra))
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


class _PassThroughQueueHandler(QueueHandler):
    """Queue the raw record so formatting runs on the listener thread."""

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        return record

    def enqueue(self, record: logging.LogRecord) -> None:
        try:
            self.queue.put_nowait(record)
        except queue.Full:
            _DROPPED_LOG_RECORDS[0] += 1


def dropped_log_records() -> int:
    """Count of records dropped because the log queue was saturated."""
    return _DROPPED_LOG_RECORDS[0]


def _stop_listener() -> None:
    global _LISTENER
    listener, _LISTENER = _LISTENER, None
    if listener is not None:
        listener.stop()


class IntervalLogGate:
    """Allow one log per key per interval, counting suppressed occurrences.

    Repeated warnings from the same saturated path (websocket receive lag,
    event-loop lag) otherwise dominate log volume and add their own cost to
    the loop they are reporting on.
    """

    def __init__(self, interval_seconds: float = 5.0) -> None:
        self._interval = max(0.0, float(interval_seconds))
        self._last: dict[Any, float] = {}
        self._suppressed: dict[Any, int] = {}

    def allow(self, key: Any = "") -> tuple[bool, int]:
        now = time.monotonic()
        last = self._last.get(key)
        if last is None or now - last >= self._interval:
            self._last[key] = now
            return True, self._suppressed.pop(key, 0)
        self._suppressed[key] = self._suppressed.get(key, 0) + 1
        return False, 0


def configure_logging(level: str = "INFO") -> None:
    global _LISTENER, _LISTENER_ATEXIT_REGISTERED
    root = logging.getLogger()
    root.setLevel(level)
    _stop_listener()
    for handler in list(root.handlers):
        root.removeHandler(handler)
        try:
            handler.close()
        except Exception:
            pass
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(JSONFormatter())
    log_queue: queue.Queue = queue.Queue(maxsize=LOG_QUEUE_MAXSIZE)
    root.addHandler(_PassThroughQueueHandler(log_queue))
    listener = QueueListener(log_queue, console, respect_handler_level=True)
    listener.start()
    _LISTENER = listener
    if not _LISTENER_ATEXIT_REGISTERED:
        atexit.register(_stop_listener)
        _LISTENER_ATEXIT_REGISTERED = True


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def log_with_context(
    logger: logging.Logger, level: int, message: str, **context: Any
) -> None:
    logger.log(level, message, extra={"aitos_extra": _safe_context(context)})


def log_exception(logger: logging.Logger, message: str, **context: Any) -> None:
    """Log an exception with structured, credential-safe context."""
    logger.error(
        message,
        exc_info=True,
        extra={"aitos_extra": _safe_context(context)},
    )
