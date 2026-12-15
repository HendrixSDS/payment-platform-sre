"""DLQ handler: persists dead letters and parks their transactions.

Consumes ``payment.dlq``. For each message it stores the **raw bytes**
and headers in ``dead_letter_messages`` (extracting ``transaction_id``
from headers or the JSON body when possible) and moves the transaction
to ``DEAD_LETTERED`` with a bumped fencing token — but only once no
worker legitimately holds the lease. If the transaction is PROCESSING
with a still-valid lease, the handler waits 2s and NACKs with
``requeue=True`` so the broker redelivers it later; the DLQ record is
written exactly once, in the same DB transaction as the status change,
when the message is finally ACKed.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from typing import Any
from uuid import UUID

from aio_pika.abc import AbstractIncomingMessage
from psycopg import Binary
from psycopg.types.json import Jsonb

from app.common.config import get_settings
from app.common.context import request_context
from app.common.db import Database
from app.common.log_setup import configure_logging
from app.common.metrics import DLQ_MESSAGES_TOTAL, start_metrics, stop_metrics_task
from app.common.mq import MAX_PAYLOAD_BYTES, connect_robust, consume, get_channel

logger = logging.getLogger(__name__)


_MAX_JSON_DEPTH = 32


def _jsonable(value: Any, depth: int = 0) -> Any:
    # Bound recursion: headers are broker-supplied and a hostile
    # publisher could nest tables deeply. Losing the tail of such a
    # header is preferable to crashing the handler.
    if depth >= _MAX_JSON_DEPTH:
        return "<max-depth>"
    if isinstance(value, dict):
        return {str(k): _jsonable(v, depth + 1) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v, depth + 1) for v in value]
    if isinstance(value, bytes):
        return value.decode("utf-8", "ignore")
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _headers(message: AbstractIncomingMessage) -> dict[str, Any]:
    try:
        return dict(message.headers or {})
    except (TypeError, ValueError):
        logger.warning("could not convert message headers to dict", exc_info=True)
        return {}


def _dead_letter_info(message: AbstractIncomingMessage, headers: dict[str, Any]) -> tuple[str, int | None]:
    """Reason and delivery count from x-death / delivery headers."""
    reason = "dead_lettered"
    delivery_count: int | None = None
    x_death = headers.get("x-death")
    if isinstance(x_death, (list, tuple)) and x_death and isinstance(x_death[0], dict):
        first = x_death[0]
        if first.get("reason"):
            reason = str(first["reason"])
        if first.get("count") is not None:
            try:
                delivery_count = int(first["count"])
            except (TypeError, ValueError):
                pass
    if delivery_count is None and headers.get("x-delivery-count") is not None:
        try:
            delivery_count = int(headers["x-delivery-count"])  # type: ignore[arg-type]
        except (TypeError, ValueError):
            pass
    if delivery_count is None:
        attr = getattr(message, "delivery_count", None)
        if attr is not None:
            try:
                delivery_count = int(attr)
            except (TypeError, ValueError):
                pass
    return reason, delivery_count


def _transaction_id_candidates(
    message: AbstractIncomingMessage, headers: dict[str, Any]
) -> list[UUID]:
    """All plausible transaction ids, strongest source first.

    Order matters: the JSON body is the message contract and is
    authoritative. Headers come next. ``message.message_id`` is only a
    **last** resort because the sweeper sets it to ``outbox_events.id``,
    not ``transactions.id`` (the handler additionally resolves that id
    through the outbox when no candidate matches a transaction).
    """
    raw: list[Any] = []
    if len(message.body) <= MAX_PAYLOAD_BYTES:
        try:
            payload = json.loads(message.body.decode("utf-8"))
            if isinstance(payload, dict) and payload.get("transaction_id") is not None:
                raw.append(payload["transaction_id"])
        except (ValueError, RecursionError) as exc:
            # Not JSON (poison payload): transaction_id stays undiscovered.
            logger.debug("dlq payload is not parseable JSON: %s", exc)
    for key in ("transaction_id", "transaction-id", "x-transaction-id"):
        if headers.get(key) is not None:
            raw.append(headers[key])
    if getattr(message, "message_id", None):
        raw.append(message.message_id)

    candidates: list[UUID] = []
    seen: set[UUID] = set()
    for candidate in raw:
        try:
            parsed = UUID(str(candidate))
        except (ValueError, AttributeError, TypeError):
            continue
        if parsed not in seen:
            seen.add(parsed)
            candidates.append(parsed)
    return candidates


def _extract_transaction_id(
    message: AbstractIncomingMessage, headers: dict[str, Any]
) -> UUID | None:
    candidates = _transaction_id_candidates(message, headers)
    return candidates[0] if candidates else None


async def _load_transaction_row(db: Database, actor: str, tx_id: UUID) -> Any:
    async with db.transaction(actor=actor) as conn:
        cursor = await conn.execute(
            """
            SELECT status, (lease_expires_at >= now()) AS lease_active
            FROM transactions WHERE id = %s
            """,
            (tx_id,),
        )
        return await cursor.fetchone()


async def _transaction_id_from_outbox(
    db: Database, actor: str, message_id: Any
) -> UUID | None:
    """Resolve ``message_id`` when it is an ``outbox_events.id``.

    The sweeper sets the AMQP message id to the outbox row id, so a
    poison message whose body is unparseable can still be linked to its
    transaction by looking that row up.
    """
    try:
        outbox_id = UUID(str(message_id))
    except (ValueError, AttributeError, TypeError):
        return None
    async with db.transaction(actor=actor) as conn:
        cursor = await conn.execute(
            "SELECT aggregate_id FROM outbox_events WHERE id = %s", (outbox_id,)
        )
        row = await cursor.fetchone()
    return row["aggregate_id"] if row is not None else None


async def handle_message(
    db: Database, settings: Any, message: AbstractIncomingMessage, stop_event: asyncio.Event
) -> None:
    headers = message.headers or {}
    with request_context(
        headers.get("x-correlation-id") or headers.get("correlation_id"),
        headers.get("traceparent"),
        headers.get("tracestate"),
    ):
        await _handle_message(db, settings, message, stop_event)


async def _handle_message(
    db: Database, settings: Any, message: AbstractIncomingMessage, stop_event: asyncio.Event
) -> None:
    headers = _headers(message)
    reason, delivery_count = _dead_letter_info(message, headers)
    candidates = _transaction_id_candidates(message, headers)
    parsed_tx_id = candidates[0] if candidates else None
    actor = f"dlq-handler-{settings.instance_id}"

    # Lease check first: never park a transaction a live worker owns.
    # Candidates are tried in strength order; a body id that does not
    # exist must not hide a valid header id or outbox row.
    tx_row = None
    for candidate in candidates:
        tx_row = await _load_transaction_row(db, actor, candidate)
        if tx_row is not None:
            parsed_tx_id = candidate
            break
    if tx_row is None and message.message_id:
        outbox_tx_id = await _transaction_id_from_outbox(db, actor, message.message_id)
        if outbox_tx_id is not None:
            parsed_tx_id = outbox_tx_id
            tx_row = await _load_transaction_row(db, actor, outbox_tx_id)

    if (
        tx_row is not None
        and tx_row["status"] == "PROCESSING"
        and tx_row.get("lease_active")
    ):
        logger.info(
            "tx=%s still PROCESSING with active lease; waiting 2s and requeueing DLQ message",
            parsed_tx_id,
        )
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=2)
        except TimeoutError:
            pass
        await message.nack(requeue=True)
        return

    # Persist raw bytes + park the transaction (if it exists) atomically.
    stored_tx_id = parsed_tx_id if tx_row is not None else None
    message_id = str(message.message_id) if message.message_id else None
    async with db.transaction(actor=actor) as conn:
        # Idempotent by ``message_id``: a crash between this INSERT and
        # the ACK makes the broker redeliver the same message, and a
        # second evidence row for the same dead letter is corruption of
        # the investigation trail (there is no unique constraint on
        # message_id). NULL message ids cannot be de-duplicated and are
        # stored as-is. The NOT EXISTS check is atomic within this
        # transaction; with a single DLQ consumer it is race-free (a
        # partial unique index on message_id is the definitive fix if
        # the handler is ever scaled out).
        cursor = await conn.execute(
            """
            INSERT INTO dead_letter_messages
                (message_id, transaction_id, source_queue, reason, delivery_count, payload, headers)
            SELECT %s::text, %s::uuid, 'payment.process', %s::text, %s::int,
                   %s::bytea, %s::jsonb
            WHERE %s::text IS NULL
               OR NOT EXISTS (
                    SELECT 1 FROM dead_letter_messages WHERE message_id = %s::text
               )
            RETURNING id
            """,
            (
                message_id,
                stored_tx_id,
                reason,
                delivery_count,
                Binary(message.body),
                Jsonb(_jsonable(headers)),
                message_id,
                message_id,
            ),
        )
        inserted = await cursor.fetchone() is not None
        if stored_tx_id is not None:
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'DEAD_LETTERED', failure_code = 'DEAD_LETTERED',
                    failure_message = %s, lease_owner = NULL, lease_expires_at = NULL,
                    fencing_token = fencing_token + 1
                WHERE id = %s
                  AND (status = 'PENDING'
                       OR (status = 'PROCESSING' AND lease_expires_at < now()))
                """,
                (reason, stored_tx_id),
            )
    if inserted:
        DLQ_MESSAGES_TOTAL.inc()
    logger.warning(
        "dead letter %s message_id=%s tx=%s reason=%s delivery_count=%s",
        "stored" if inserted else "already stored",
        message.message_id,
        stored_tx_id,
        reason,
        delivery_count,
        extra={"transaction_id": str(stored_tx_id) if stored_tx_id else "-"},
    )
    await message.ack()


async def main() -> None:
    settings = get_settings()
    configure_logging(settings, "dlq-handler")
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)

    db = Database(settings)
    await db.connect()
    metrics_task = start_metrics(settings, db, stop_event)
    connection = await connect_robust(settings)
    channel = await get_channel(connection, publisher_confirms=True, prefetch_count=10)

    in_flight: set[asyncio.Task] = set()

    async def _callback(message: AbstractIncomingMessage) -> None:
        task = asyncio.current_task()
        if task is not None:
            in_flight.add(task)
        try:
            await handle_message(db, settings, message, stop_event)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("dlq handling failed; requeueing message")
            try:
                await asyncio.sleep(1)
                await message.nack(requeue=True)
            except Exception:
                logger.warning("dlq nack(requeue=True) failed", exc_info=True)
        finally:
            if task is not None:
                in_flight.discard(task)

    queue, consumer_tag = await consume(channel, "payment.dlq", _callback, prefetch_count=10)
    logger.info("dlq-handler started instance=%s", settings.instance_id)
    try:
        await stop_event.wait()
    finally:
        # Stop intake first, drain in-flight messages, and only then
        # close RabbitMQ and the PostgreSQL pool (K8s SIGTERM order).
        try:
            await queue.cancel(consumer_tag)
        except Exception:
            logger.warning("queue cancel failed", exc_info=True)
        if in_flight:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*list(in_flight), return_exceptions=True), timeout=10
                )
            except TimeoutError:
                logger.warning("in-flight DLQ messages did not drain in 10s; closing anyway")
        stop_event.set()
        await stop_metrics_task(metrics_task)
        await connection.close()
        await db.close()
        logger.info("dlq-handler stopped instance=%s", settings.instance_id)


if __name__ == "__main__":
    asyncio.run(main())
