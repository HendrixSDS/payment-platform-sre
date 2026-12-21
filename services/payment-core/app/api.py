"""Payment API (FastAPI).

``POST /payments`` implements the idempotency protocol of DESIGN.md
4.1: the transaction row and its outbox event are created by a single
statement (CTE ``INSERT ... ON CONFLICT DO NOTHING`` + ``INSERT INTO
outbox_events ... SELECT``), then the row is re-read and its
``request_hash`` compared. Same hash (including a full replay) returns
``202`` with the current status; a different hash for the same
``(client_id, idempotency_key)`` returns ``422 IDEMPOTENCY_KEY_REUSED``.
The API never talks to RabbitMQ — publishing is the sweeper's job.

Run with either ``uvicorn app.api:app`` (Dockerfile default) or
``python -m app.api`` (custom graceful-shutdown wiring below).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import date, datetime
from typing import Annotated, Any
from uuid import UUID

import psycopg
from fastapi import Body, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.common.config import Settings, get_settings
from app.common.context import (
    get_correlation_id,
    get_traceparent,
    get_tracestate,
    request_context,
)
from app.common.db import Database
from app.common.log_setup import configure_logging
from app.common.metrics import TRANSACTIONS_TOTAL, start_metrics, stop_metrics_task

logger = logging.getLogger(__name__)

_CREATE_SQL = """
WITH ins AS (
  INSERT INTO transactions (client_id, idempotency_key, request_hash,
                            source_account_id, destination_account_id,
                            amount_minor, currency)
  VALUES (%s, %s, %s, %s, %s, %s, %s)
  ON CONFLICT (client_id, idempotency_key) DO NOTHING
  RETURNING id
)
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
SELECT id, 'payment.requested', 'payment.process',
       jsonb_build_object(
         'transaction_id', id,
         'v', 1,
         'metadata', jsonb_strip_nulls(jsonb_build_object(
           'event_type', 'payment.requested',
           'correlation_id', NULLIF(%s::text, ''),
           'traceparent', NULLIF(%s::text, ''),
           'tracestate', NULLIF(%s::text, '')
         ))
       )
FROM ins
RETURNING id
"""

_SELECT_BY_KEY_SQL = """
SELECT id, client_id, idempotency_key, request_hash,
       source_account_id, destination_account_id, amount_minor, currency,
       status, failure_code, failure_message,
       lease_owner, lease_expires_at, fencing_token, attempt_count,
       provider_reference, created_at, updated_at, finished_at
FROM transactions
WHERE client_id = %s AND idempotency_key = %s
"""

_SELECT_TX_SQL = _SELECT_BY_KEY_SQL.replace(
    "WHERE client_id = %s AND idempotency_key = %s", "WHERE id = %s"
)

_SELECT_ACCOUNT_SQL = """
SELECT id, owner_ref, kind, currency, balance_minor, allow_negative,
       status, version, created_at, updated_at
FROM accounts
WHERE id = %s
"""


class PaymentCreate(BaseModel):
    client_id: str = Field(min_length=1)
    source_account_id: UUID
    destination_account_id: UUID
    amount_minor: int = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3, pattern=r"^[A-Z]{3}$")


def canonical_request_hash(raw_body: Any) -> str:
    """SHA-256 of the canonical JSON body (sorted keys, compact separators)."""
    canonical = json.dumps(
        raw_body, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


async def _get_db(request: Request) -> Database:
    db: Database | None = getattr(request.app.state, "db", None)
    if db is None or db.pool is None:
        db = Database(request.app.state.settings)
        await db.connect()
        request.app.state.db = db
    return db


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    # Also configured here (not only in main()) so logs go to stdout
    # with the shared shape when run as `uvicorn app.api:app` too.
    configure_logging(settings, "api")
    app.state.settings = settings
    db = Database(settings)
    await db.connect()
    app.state.db = db
    stop_event = asyncio.Event()
    app.state.metrics_stop = stop_event
    app.state.metrics_task = start_metrics(settings, db, stop_event)
    logger.info("api started instance=%s", settings.instance_id)
    try:
        yield
    finally:
        # Uvicorn drains in-flight requests before running lifespan
        # shutdown; only then stop the collector and close the pool.
        stop_event.set()
        await stop_metrics_task(getattr(app.state, "metrics_task", None))
        await db.close()
        logger.info("api stopped instance=%s", settings.instance_id)


app = FastAPI(title="Payment Reliability Lab — API", lifespan=lifespan)


@app.middleware("http")
async def correlation_context(request: Request, call_next):
    """Bind request identity for the whole request and echo it back.

    ``X-Correlation-ID`` (or ``X-Request-ID``) is honoured only when it
    is log-safe; otherwise a fresh id is generated. ``traceparent`` /
    ``tracestate`` are propagated when valid so an upstream tracing
    system keeps one trace across the asynchronous pipeline.
    """
    with request_context(
        request.headers.get("x-correlation-id")
        or request.headers.get("x-request-id"),
        request.headers.get("traceparent"),
        request.headers.get("tracestate"),
    ) as correlation_id:
        response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id
    return response


def _jsonable(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    return value


def _payment_view(row: dict[str, Any]) -> dict[str, Any]:
    view = {key: _jsonable(value) for key, value in row.items()}
    # Expose both spellings; clients/tests use one or the other.
    view["transaction_id"] = str(row["id"])
    view["id"] = str(row["id"])
    return view


@app.post("/payments", status_code=202)
async def create_payment(
    request: Request,
    payload: Annotated[PaymentCreate, Body()],
    idempotency_key: Annotated[
        str,
        Header(alias="Idempotency-Key", min_length=8, max_length=255),
    ],
) -> JSONResponse:
    settings: Settings = request.app.state.settings
    # Hash the body exactly as received (canonicalised), not the model
    # dump, so any field the client sent participates in the hash.
    raw_body = await request.json()
    request_hash = canonical_request_hash(raw_body)

    db = await _get_db(request)
    actor = f"api-{settings.instance_id}"
    correlation_id = get_correlation_id()
    traceparent = get_traceparent()
    tracestate = get_tracestate()
    try:
        async with db.transaction(actor=actor) as conn:
            cursor = await conn.execute(
                _CREATE_SQL,
                (
                    payload.client_id,
                    idempotency_key,
                    request_hash,
                    payload.source_account_id,
                    payload.destination_account_id,
                    payload.amount_minor,
                    payload.currency,
                    correlation_id,
                    traceparent,
                    tracestate,
                ),
            )
            inserted = await cursor.fetchone()  # outbox row => tx was newly created
            row_cursor = await conn.execute(
                _SELECT_BY_KEY_SQL, (payload.client_id, idempotency_key)
            )
            row = await row_cursor.fetchone()
    except psycopg.errors.ForeignKeyViolation as exc:
        raise HTTPException(
            status_code=422,
            detail={"code": "INVALID_ACCOUNT", "message": str(exc)},
        ) from exc
    except psycopg.errors.CheckViolation as exc:
        raise HTTPException(
            status_code=422,
            detail={"code": "VALIDATION_FAILED", "message": str(exc)},
        ) from exc

    if row is None:  # pragma: no cover - CTE + SELECT are atomic, row must exist
        raise HTTPException(status_code=500, detail="transaction vanished after insert")

    if row["request_hash"] != request_hash:
        TRANSACTIONS_TOTAL.labels(status="idempotency_key_reused").inc()
        logger.warning(
            "idempotency key reused with different body",
            extra={"transaction_id": str(row["id"])},
        )
        raise HTTPException(
            status_code=422,
            detail={
                "code": "IDEMPOTENCY_KEY_REUSED",
                "message": "idempotency key already used with a different request body",
                "transaction_id": str(row["id"]),
            },
        )

    outcome = "created" if inserted else "replayed"
    TRANSACTIONS_TOTAL.labels(status=outcome).inc()
    logger.info(
        "payment %s status=%s", outcome, row["status"],
        extra={"transaction_id": str(row["id"])},
    )
    return JSONResponse(status_code=202, content=_payment_view(row))


@app.get("/payments/{transaction_id}")
async def get_payment(request: Request, transaction_id: UUID) -> dict[str, Any]:
    settings: Settings = request.app.state.settings
    db = await _get_db(request)
    async with db.transaction(actor=f"api-{settings.instance_id}") as conn:
        cursor = await conn.execute(_SELECT_TX_SQL, (transaction_id,))
        row = await cursor.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="payment not found")
    return _payment_view(row)


@app.get("/accounts/{account_id}")
async def get_account(request: Request, account_id: UUID) -> dict[str, Any]:
    settings: Settings = request.app.state.settings
    db = await _get_db(request)
    async with db.transaction(actor=f"api-{settings.instance_id}") as conn:
        cursor = await conn.execute(_SELECT_ACCOUNT_SQL, (account_id,))
        row = await cursor.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="account not found")
    view = {key: _jsonable(value) for key, value in row.items()}
    view["account_id"] = str(row["id"])
    view["id"] = str(row["id"])
    return view


@app.get("/healthz")
async def healthz(request: Request) -> dict[str, Any]:
    settings: Settings = request.app.state.settings
    db = await _get_db(request)
    try:
        async with db.transaction(actor=f"api-{settings.instance_id}") as conn:
            await conn.execute("SELECT 1")
    except Exception as exc:  # pragma: no cover - exercised only when DB is down
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc
    return {"status": "ok", "instance_id": settings.instance_id}


def main() -> None:
    """Run the API with explicit SIGTERM/SIGINT graceful shutdown."""
    settings = get_settings()
    configure_logging(settings, "api")
    import uvicorn

    # log_config=None: uvicorn loggers propagate to the root logger
    # configured above (stdout, structured) instead of uvicorn's own
    # stderr dictConfig.
    server = uvicorn.Server(
        uvicorn.Config(
            app, host="0.0.0.0", port=settings.api_port, log_level="info", log_config=None
        )
    )

    async def _serve() -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(
                sig, lambda: setattr(server, "should_exit", True)
            )
        await server.serve()

    asyncio.run(_serve())


if __name__ == "__main__":
    main()
