"""Outbox sweeper: polls unpublished outbox rows and publishes them.

Each batch runs in one DB transaction (DESIGN.md 4.2): rows are taken
with ``FOR UPDATE SKIP LOCKED`` so multiple sweepers never fight over
the same row, every message is published to ``payment.exchange`` with
``message_id = str(outbox.id)`` waiting for the publisher confirm, and
only then are ``published_at`` / backoff fields updated and committed.
A crash between confirm and commit republishes with the same
message_id — safe, because the worker decides from DB state.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from typing import Any

from aio_pika.abc import AbstractChannel

from app.common.config import Settings, get_settings
from app.common.context import (
    get_traceparent,
    get_tracestate,
    request_context,
    sanitize_correlation_id,
    sanitize_tracestate,
)
from app.common.db import Database
from app.common.log_setup import configure_logging
from app.common.metrics import (
    OUTBOX_PUBLISH_ERRORS_TOTAL,
    start_metrics,
    stop_metrics_task,
)
from app.common.mq import connect_robust, get_channel, publish_message

logger = logging.getLogger(__name__)

_BATCH_SIZE = 100
_PUBLISH_CONCURRENCY = 10

_SELECT_SQL = """
SELECT id, aggregate_id, event_type, routing_key, payload, publish_attempts
FROM outbox_events
WHERE published_at IS NULL AND next_attempt_at <= now()
ORDER BY created_at
LIMIT %s
FOR UPDATE SKIP LOCKED
"""

_MARK_PUBLISHED_SQL = """
UPDATE outbox_events
SET published_at = now(), publish_attempts = publish_attempts + 1, last_error = NULL
WHERE id = ANY(%s)
"""


def _backoff_seconds(publish_attempts: int) -> int:
    """Exponential backoff min(60, 2^publish_attempts) seconds."""
    return min(60, 2 ** min(publish_attempts, 6))


def _context_from_payload(payload: dict[str, Any], aggregate_id: Any) -> tuple[str, str, str]:
    """Correlation/trace values stored by the producer, with a safe fallback.

    Old outbox rows (and producers other than the API) may not carry
    metadata; the transaction id is a valid correlation identity, so the
    pipeline still gets one id per logical payment.
    """
    metadata = payload.get("metadata")
    if not isinstance(metadata, dict):
        metadata = {}
    correlation = sanitize_correlation_id(metadata.get("correlation_id"))
    if correlation is None:
        correlation = sanitize_correlation_id(str(aggregate_id)) or str(aggregate_id)
    traceparent = metadata.get("traceparent")
    tracestate = metadata.get("tracestate")
    return (
        correlation,
        str(traceparent) if isinstance(traceparent, str) else "",
        sanitize_tracestate(tracestate),
    )


async def publish_batch(db: Database, channel: AbstractChannel, settings: Settings) -> int:
    """Publish one batch of unpublished outbox rows; return row count."""
    confirmed: list[Any] = []
    failures: list[tuple[Any, int, str]] = []
    semaphore = asyncio.Semaphore(_PUBLISH_CONCURRENCY)

    async def _publish_one(row: dict[str, Any]) -> tuple[bool, Any, int, str]:
        body = json.dumps(row["payload"], separators=(",", ":")).encode("utf-8")
        correlation_id, traceparent, tracestate = _context_from_payload(
            row["payload"], row["aggregate_id"]
        )
        async with semaphore:
            with request_context(correlation_id, traceparent, tracestate):
                header_traceparent = get_traceparent()
                header_tracestate = get_tracestate()
                try:
                    await publish_message(
                        channel,
                        body=body,
                        routing_key=row["routing_key"],
                        message_id=str(row["id"]),
                        headers={
                            "event_type": row["event_type"],
                            "x-correlation-id": correlation_id,
                            **(
                                {"traceparent": header_traceparent}
                                if header_traceparent
                                else {}
                            ),
                            **(
                                {"tracestate": header_tracestate}
                                if header_tracestate
                                else {}
                            ),
                        },
                        timeout=settings.rabbitmq_publish_timeout_seconds,
                    )
                    return (True, row["id"], int(row["publish_attempts"]), "")
                except Exception as exc:  # noqa: BLE001 - per-message publish failure
                    OUTBOX_PUBLISH_ERRORS_TOTAL.inc()
                    # asyncio.TimeoutError has an empty str(); keep the
                    # class name so last_error is actionable.
                    error_text = str(exc) or type(exc).__name__
                    logger.warning(
                        "outbox publish failed id=%s tx=%s attempts=%s: %s",
                        row["id"],
                        row["aggregate_id"],
                        row["publish_attempts"],
                        error_text,
                        extra={"transaction_id": str(row["aggregate_id"])},
                    )
                    return (False, row["id"], int(row["publish_attempts"]), error_text[:500])

    async with db.transaction(actor=f"sweeper-{settings.instance_id}") as conn:
        cursor = await conn.execute(_SELECT_SQL, (_BATCH_SIZE,))
        rows = await cursor.fetchall()
        if rows:
            results = await asyncio.gather(*(_publish_one(row) for row in rows))
            for ok, row_id, attempts, error_text in results:
                if ok:
                    confirmed.append(row_id)
                else:
                    failures.append((row_id, attempts, error_text))

        if confirmed:
            await conn.execute(_MARK_PUBLISHED_SQL, (confirmed,))
        for row_id, attempts, error in failures:
            await conn.execute(
                """
                UPDATE outbox_events
                SET publish_attempts = %s,
                    last_error = %s,
                    next_attempt_at = now() + %s * interval '1 second'
                WHERE id = %s
                """,
                (attempts + 1, error, _backoff_seconds(attempts), row_id),
            )
    if rows:
        logger.info(
            "sweeper batch rows=%s published=%s failed=%s",
            len(rows),
            len(confirmed),
            len(failures),
        )
    return len(rows)


async def run_sweeper(
    db: Database, channel: AbstractChannel, settings: Settings, stop_event: asyncio.Event
) -> None:
    interval = settings.outbox_poll_interval_seconds
    while not stop_event.is_set():
        try:
            processed = await publish_batch(db, channel, settings)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("sweeper batch failed; retrying after poll interval")
            processed = 0
        if processed == 0 and not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
            except TimeoutError:
                pass


async def main() -> None:
    settings = get_settings()
    configure_logging(settings, "sweeper")
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)

    db = Database(settings)
    await db.connect()
    metrics_task = start_metrics(settings, db, stop_event)
    connection = await connect_robust(settings)
    channel = await get_channel(connection, publisher_confirms=True)
    logger.info("sweeper started instance=%s", settings.instance_id)
    try:
        # SIGTERM sets stop_event; run_sweeper still finishes the batch
        # in flight (publish + DB commit) before the loop exits.
        await run_sweeper(db, channel, settings, stop_event)
    finally:
        stop_event.set()
        await stop_metrics_task(metrics_task)
        await connection.close()
        await db.close()
        logger.info("sweeper stopped instance=%s", settings.instance_id)


if __name__ == "__main__":
    asyncio.run(main())
