"""Structured stdout logging shared by every entrypoint.

All six processes (api, sweeper, worker, dlq_handler, reaper,
reconciler) emit logs to *stdout* (Kubernetes collects container stdout;
Python's default logging target is stderr). ``LOG_FORMAT=json`` (the
default) emits one JSON object per line with a stable schema; the legacy
human-readable line is still available with ``LOG_FORMAT=text``.

JSON schema (all keys always present, empty string when unknown):

    timestamp        ISO-8601 UTC with milliseconds
    level            DEBUG / INFO / WARNING / ERROR / CRITICAL
    service          api | sweeper | worker | dlq-handler | reaper | reconciler
    environment      deployment identity (ENVIRONMENT, default "local")
    event            the rendered log message
    correlation_id   request/message identity (contextvar, see app.common.context)
    trace_id         W3C trace id, only when a valid traceparent was supplied
    span_id          W3C span id, only when a valid traceparent was supplied
    transaction_id   explicit extra, else parsed from the message, else "-"
    worker_id        instance id for the worker process, else ""
    error_code       stable error code supplied via extra, else ""
    logger           Python logger name
    instance_id      process/container identity
    exception        formatted traceback, only for logger.exception/exc_info

Sensitive data: only the allow-listed fields above are emitted. Arbitrary
``extra`` values (potentially card numbers, payloads, tokens) are not
copied into the output, and known-sensitive keys are redacted defensively.

``transaction_id`` resolution order: an explicit
``extra={"transaction_id": ...}`` on the log call, else a ``tx=<uuid>``
/ ``transaction_id=<uuid>`` / ``transaction <uuid>`` token already
present in the message (the existing call sites embed it that way),
else ``-``.
"""

from __future__ import annotations

import json
import logging
import re
import sys
from datetime import UTC, datetime
from typing import Any

from app.common.config import Settings
from app.common.context import (
    get_correlation_id,
    get_span_id,
    get_trace_id,
)

_TX_RE = re.compile(
    r"(?:tx=|transaction_id[=:]?\s*|transaction\s+)"
    r"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
)

_TEXT_FORMAT = (
    "%(asctime)s %(levelname)s %(service)s %(instance_id)s "
    "%(transaction_id)s %(name)s %(message)s"
)

_SENSITIVE_KEYS = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "token",
        "authorization",
        "api_key",
        "apikey",
        "card_number",
        "pan",
        "cvv",
        "account_number",
    }
)


class _ContextFilter(logging.Filter):
    """Inject service / instance / context / transaction fields."""

    def __init__(self, service: str, instance_id: str, environment: str) -> None:
        super().__init__()
        self._service = service
        self._instance_id = instance_id
        self._environment = environment

    def filter(self, record: logging.LogRecord) -> bool:
        # service from the logger name (app.worker -> worker,
        # app.dlq_handler -> dlq-handler); shared code under
        # app.common.* and third-party loggers (uvicorn.*, aio_pika,
        # __main__, ...) fall back to this process's configured service.
        name = record.name or ""
        derived = name[4:].split(".", 1)[0] if name.startswith("app.") else ""
        if derived and derived != "common":
            record.service = derived.replace("_", "-")  # type: ignore[attr-defined]
        else:
            record.service = self._service  # type: ignore[attr-defined]
        record.instance_id = self._instance_id  # type: ignore[attr-defined]
        record.environment = self._environment  # type: ignore[attr-defined]
        record.worker_id = (  # type: ignore[attr-defined]
            self._instance_id if record.service == "worker" else ""
        )

        tx_id = getattr(record, "transaction_id", None)
        if tx_id is None:
            match = _TX_RE.search(record.getMessage())
            tx_id = match.group(1) if match else "-"
        record.transaction_id = str(tx_id)  # type: ignore[attr-defined]

        record.correlation_id = get_correlation_id()  # type: ignore[attr-defined]
        record.trace_id = get_trace_id()  # type: ignore[attr-defined]
        record.span_id = get_span_id()  # type: ignore[attr-defined]
        record.error_code = str(getattr(record, "error_code", "") or "")  # type: ignore[attr-defined]
        record.event = str(  # type: ignore[attr-defined]
            getattr(record, "event", "") or record.getMessage()
        )
        return True


class JsonFormatter(logging.Formatter):
    """One-line JSON with the stable schema documented above."""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, tz=UTC)
        payload: dict[str, Any] = {
            "timestamp": timestamp.isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "service": getattr(record, "service", ""),
            "environment": getattr(record, "environment", ""),
            "event": getattr(record, "event", None) or record.getMessage(),
            "correlation_id": getattr(record, "correlation_id", ""),
            "trace_id": getattr(record, "trace_id", ""),
            "span_id": getattr(record, "span_id", ""),
            "transaction_id": getattr(record, "transaction_id", "-"),
            "worker_id": getattr(record, "worker_id", ""),
            "error_code": getattr(record, "error_code", ""),
            "logger": record.name,
            "instance_id": getattr(record, "instance_id", ""),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)


def _redact(value: Any, key: str = "") -> Any:
    """Defensive redaction helper kept for callers that build extra dicts."""
    if key.lower() in _SENSITIVE_KEYS:
        return "[REDACTED]"
    if isinstance(value, dict):
        return {str(k): _redact(v, str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact(v) for v in value]
    return value


def configure_logging(settings: Settings, service: str) -> None:
    """Route root logging to stdout with the shared format.

    Idempotent: re-calling replaces the root handler instead of
    stacking duplicates (the API calls this from both ``main()`` and
    the FastAPI lifespan, and tests import the app in-process).
    """
    handler = logging.StreamHandler(sys.stdout)
    if settings.log_format == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter(_TEXT_FORMAT))
    handler.addFilter(
        _ContextFilter(service, settings.instance_id, settings.environment)
    )
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)
