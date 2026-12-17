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
copied into the output. The two fields that *are* free text — ``event``
and ``exception`` — are passed through ``_redact`` before they reach the
formatter, which masks known-sensitive ``key=value`` pairs (password,
cvv, card_number, token, ...) and Luhn-valid 13-19 digit card numbers.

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
        "cvv2",
        "cvc",
        "card_no",
        "pin",
        "access_token",
        "client_secret",
        "private_key",
        "ssn",
        "security_code",
    }
)

_REDACTED = "[REDACTED]"

# ``key=value`` / ``"key": value`` forms of the names above. The rendered
# message and the traceback are free text, so allow-listing fields alone
# does not stop a call site from interpolating a credential or a PAN
# into them (AUD-P1-18).
#
# AUD-P4-01: the value may be several space-separated tokens
# (``authorization: Bearer <token>``, ``card_number=4539 1488 0343
# 6460``). Each continuation token is rejected when it is immediately
# followed by ``=``/``:`` -- that is the next ``key=`` pair, and
# swallowing its key would orphan its value into the log (observed:
# ``cvv=123`` lost its key and leaked ``123``). The replacement is
# skipped when the value is already ``[REDACTED]`` so a second redaction
# pass (filter then formatter) is idempotent instead of emitting
# ``[REDACTED]]``.
_SENSITIVE_ASSIGNMENT_RE = re.compile(
    r"(?i)\b("
    + "|".join(sorted(_SENSITIVE_KEYS))
    + r")\b([\"']?\s*[=:]\s*[\"']?)"
    # Possessive (++) so a token cannot be backtracked into when the
    # lookahead fails: without it ``password`` would match as ``passwor``
    # and leak ``d=hunter2``.
    r"([^\s\"',;)}\]]++(?:\s+[^\s\"',;)}\[\]=]++(?!\s*[=:]))*)"
)


def _mask_sensitive_value(match: re.Match[str]) -> str:
    # group(3) stops before a closing bracket, so compare without it.
    if match.group(3).startswith("[REDACTED"):
        return match.group(0)  # already redacted by an earlier pass
    return f"{match.group(1)}{match.group(2)}{_REDACTED}"

# A maximal 13-19 digit run (optionally grouped with SPACES, the way
# card numbers are printed) that passes the Luhn check is treated as a
# card number. Dashes are deliberately not accepted as separators: that
# keeps UUIDs (00000000-0000-...) and ISO dates out of the matcher,
# since an all-zero digit run passes Luhn and would otherwise be masked.
_PAN_CANDIDATE_RE = re.compile(r"(?<!\d)(?:\d ?){12,18}\d(?!\d)")


def _luhn_ok(digits: str) -> bool:
    total = 0
    for index, char in enumerate(reversed(digits)):
        value = int(char)
        if index % 2 == 1:
            value = value * 2 - 9 if value * 2 > 9 else value * 2
        total += value
    return total % 10 == 0


def _redact_text(text: str) -> str:
    """Mask sensitive ``key=value`` pairs and Luhn-valid PANs in free text.

    Returns the input unchanged when nothing matches, so ordinary log
    lines keep their exact wording.

    AUD-P4-01: PANs are masked first so a space-grouped card number is
    replaced as a whole before the ``key=value`` pass can consume only
    its first group, and the ``key=value`` pass is idempotent because
    production redacts twice (filter, then formatter).
    """
    if not text:
        return text

    def _mask_pan(match: re.Match[str]) -> str:
        digits = re.sub(r"\D", "", match.group(0))
        if 13 <= len(digits) <= 19 and _luhn_ok(digits):
            return _REDACTED
        return match.group(0)

    redacted = _PAN_CANDIDATE_RE.sub(_mask_pan, text)
    return _SENSITIVE_ASSIGNMENT_RE.sub(_mask_sensitive_value, redacted)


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

        raw_message = record.getMessage()
        tx_id = getattr(record, "transaction_id", None)
        if tx_id is None:
            match = _TX_RE.search(raw_message)
            tx_id = match.group(1) if match else "-"
        record.transaction_id = str(tx_id)  # type: ignore[attr-defined]

        record.correlation_id = get_correlation_id()  # type: ignore[attr-defined]
        record.trace_id = get_trace_id()  # type: ignore[attr-defined]
        record.span_id = get_span_id()  # type: ignore[attr-defined]
        record.error_code = str(getattr(record, "error_code", "") or "")  # type: ignore[attr-defined]

        # Redact here, once, so every formatter (json and legacy text)
        # emits a masked message: `event` is free text and would
        # otherwise bypass the field allow-list (AUD-P1-18).
        record.msg = _redact(raw_message)  # type: ignore[assignment]
        record.args = ()  # type: ignore[assignment]
        record.event = str(  # type: ignore[attr-defined]
            _redact(str(getattr(record, "event", "") or raw_message))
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
            "event": str(
                _redact(getattr(record, "event", None) or record.getMessage())
            ),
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
            # Tracebacks carry the same free-text risk as `event`
            # (a logged payload, a provider response) (AUD-P1-18).
            payload["exception"] = str(_redact(self.formatException(record.exc_info)))
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)


def _redact(value: Any, key: str = "") -> Any:
    """Redact a structured value, or a free-text message (AUD-P1-18).

    Strings are routed through :func:`_redact_text` so the rendered log
    message and the traceback are masked too; dicts/lists are walked so
    sensitive keys are replaced wherever they appear. This is the single
    entry point the logging pipeline calls.
    """
    if key and key.lower() in _SENSITIVE_KEYS:
        return _REDACTED
    if isinstance(value, str):
        return _redact_text(value)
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
