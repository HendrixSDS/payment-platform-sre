"""Request/message context propagated across the whole pipeline.

The payment pipeline is asynchronous, so a request identity has to travel
through PostgreSQL (transactional outbox) and RabbitMQ headers:

    API/Edge -> outbox_events.payload.metadata -> AMQP headers
             -> worker -> outbox payment.completed -> ...

Two distinct identifiers are kept apart, per the observability contract:

* **correlation_id** — the business/request identity. Created at the edge
  (the API) when the caller did not supply a valid ``X-Correlation-ID`` /
  ``X-Request-ID``. It is stored in the outbox payload (not in a new DB
  column, so the schema and the message contract stay unchanged) and
  copied to the ``x-correlation-id`` AMQP header by the sweeper.
* **trace_id / span_id** — W3C Trace Context identifiers, parsed from an
  optional ``traceparent`` header. They are only populated when the
  caller supplies a valid header; no tracing framework is introduced
  here. ``traceparent`` is propagated verbatim so an upstream
  OpenTelemetry collector can keep the trace.

The values live in :mod:`contextvars`, which is task-local under
``asyncio``: each API request and each consumed message gets its own
context, and nothing leaks between pooled database connections or
concurrent message handlers.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

MAX_CORRELATION_ID_LENGTH = 128

# Printable, log-safe and header-safe. Rejects control characters, spaces
# and anything that could forge a log line.
_CORRELATION_RE = re.compile(
    rf"^[A-Za-z0-9._:@-]{{1,{MAX_CORRELATION_ID_LENGTH}}}$"
)
_TRACEPARENT_RE = re.compile(
    r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$"
)
_TRACESTATE_RE = re.compile(r"^[\x20-\x7e]{1,512}$")

_correlation_id: ContextVar[str] = ContextVar("correlation_id", default="")
_traceparent: ContextVar[str] = ContextVar("traceparent", default="")
_tracestate: ContextVar[str] = ContextVar("tracestate", default="")
_trace_id: ContextVar[str] = ContextVar("trace_id", default="")
_span_id: ContextVar[str] = ContextVar("span_id", default="")


def new_correlation_id() -> str:
    """Return a fresh, URL/log-safe correlation id."""
    return uuid.uuid4().hex


def sanitize_correlation_id(value: object) -> str | None:
    """Return a valid correlation id, or ``None`` if the input is invalid.

    Invalid caller-supplied values are never trusted verbatim: they are
    replaced by a generated id at the edge so logs cannot be forged.
    """
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    text = str(value).strip()
    if not _CORRELATION_RE.match(text):
        return None
    return text


def _as_text(value: object) -> str | None:
    """Decode header-ish values consistently (bytes -> UTF-8)."""
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    return str(value)


def sanitize_tracestate(value: object) -> str:
    """Return a header-safe ``tracestate`` value (empty when invalid)."""
    if value is None:
        return ""
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return ""
    text = str(value).strip()
    return text if _TRACESTATE_RE.match(text) else ""


def parse_traceparent(value: object) -> tuple[str, str] | None:
    """Parse a W3C ``traceparent`` header into ``(trace_id, span_id)``.

    The version ``00`` layout ``version-trace_id-span_id-flags`` is
    accepted, plus future versions that keep the same four fields. The
    forbidden version ``ff`` and all-zero trace/span ids are rejected.
    """
    text = _as_text(value)
    if text is None:
        return None
    text = text.strip().lower()
    match = _TRACEPARENT_RE.match(text)
    if match is None:
        return None
    version, trace_id, span_id, _flags = match.groups()
    if version == "ff":
        return None
    if trace_id == "0" * 32 or span_id == "0" * 16:
        return None
    return trace_id, span_id


def get_correlation_id() -> str:
    return _correlation_id.get()


def get_traceparent() -> str:
    return _traceparent.get()


def get_tracestate() -> str:
    return _tracestate.get()


def get_trace_id() -> str:
    return _trace_id.get()


def get_span_id() -> str:
    return _span_id.get()


@contextmanager
def request_context(
    correlation_id: object = None,
    traceparent: object = None,
    tracestate: object = None,
) -> Iterator[str]:
    """Bind (and restore) the correlation/trace context for one unit of work.

    Yields the resolved correlation id. A missing or invalid
    ``correlation_id`` is replaced by a freshly generated one, so every
    log line and every emitted event has a usable identity.
    """
    resolved_correlation = sanitize_correlation_id(correlation_id) or new_correlation_id()
    resolved_traceparent = ""
    trace_id = span_id = ""
    traceparent_text = _as_text(traceparent)
    if traceparent_text is not None:
        parsed = parse_traceparent(traceparent_text)
        if parsed is not None:
            trace_id, span_id = parsed
            # Canonical lowercase form; identical to the validated input.
            resolved_traceparent = traceparent_text.strip().lower()
    resolved_tracestate = sanitize_tracestate(tracestate)

    tokens = (
        _correlation_id.set(resolved_correlation),
        _traceparent.set(resolved_traceparent),
        _tracestate.set(resolved_tracestate),
        _trace_id.set(trace_id),
        _span_id.set(span_id),
    )
    try:
        yield resolved_correlation
    finally:
        for var, token in zip(
            (_correlation_id, _traceparent, _tracestate, _trace_id, _span_id), tokens
        ):
            var.reset(token)
