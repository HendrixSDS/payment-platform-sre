"""Payment worker: claims leases and writes the double-entry ledger.

Message handling follows DESIGN.md 4.3/4.4 exactly:

1. Validate size (<= 64KB) and JSON Schema **before** touching the DB;
   invalid messages are permanently rejected to the DLQ.
2. Atomically claim the lease (30s, ``fencing_token + 1``,
   ``attempt_count + 1``). Claim miss is decided from current DB
   state: terminal/UNKNOWN/DEAD_LETTERED -> ACK (duplicate),
   PROCESSING with a live lease -> republish to ``payment.retry``
   with incremented ``x-retry-count`` then ACK (or reject once the
   retry count reaches 5), transaction missing -> reject.
3. On a successful claim a heartbeat task extends the lease every
   ``HEARTBEAT_SECONDS`` guarded by fencing token + owner; losing the
   lease cancels the processing task immediately.
4. Commit the ledger in a single DB transaction (lock the transaction
   row by fencing token, lock both accounts in id order, guarded
   debit/credit, two ledger entries, COMPLETED + outbox event) and
   only ACK after the commit succeeds.

Chaos knobs (env): ``CHAOS_CRASH_AFTER_CLAIM`` (``os._exit(1)`` right
after claiming), ``CHAOS_DELAY_MS`` (sleep after claiming, lease kept
alive by the heartbeat) and ``CHAOS_PROVIDER_TIMEOUT`` (record a SENT
provider attempt, simulate a provider timeout, park the transaction
in UNKNOWN for the reconciler).
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import time
from typing import Any
from uuid import UUID

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage
from psycopg.types.json import Jsonb

from app.common.config import Settings, get_settings
from app.common.context import (
    get_correlation_id,
    get_traceparent,
    get_tracestate,
    request_context,
)
from app.common.db import Database
from app.common.log_setup import configure_logging
from app.common.metrics import (
    PROCESSING_DURATION,
    TRANSACTIONS_TOTAL,
    start_metrics,
    stop_metrics_task,
)
from app.common.mq import (
    MAX_PAYLOAD_BYTES,
    BasicMessage,
    connect_robust,
    consume,
    get_channel,
    validate_payload,
)

logger = logging.getLogger(__name__)

_TERMINAL_OR_PARKED = {"COMPLETED", "FAILED", "UNKNOWN", "DEAD_LETTERED"}


class _DestinationUnavailable(Exception):
    """Credit side failed after a successful debit (tx rolled back)."""


def _retry_count(message: AbstractIncomingMessage) -> int:
    try:
        raw = (message.headers or {}).get("x-retry-count", 0)
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", "ignore")
        return max(0, int(raw))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0


async def _claim(db: Database, settings: Settings, tx_id: UUID) -> int | None:
    """Atomically claim the lease; return the new fencing token or None."""
    async with db.transaction(actor=f"worker-{settings.instance_id}") as conn:
        cursor = await conn.execute(
            """
            UPDATE transactions
            SET status = 'PROCESSING',
                lease_owner = %s,
                lease_expires_at = now() + make_interval(secs => %s),
                fencing_token = fencing_token + 1,
                attempt_count = attempt_count + 1
            WHERE id = %s
              AND (status = 'PENDING'
                   OR (status = 'PROCESSING' AND lease_expires_at < now()))
            RETURNING fencing_token
            """,
            (settings.instance_id, settings.lease_seconds, tx_id),
        )
        row = await cursor.fetchone()
    return int(row["fencing_token"]) if row else None


async def _read_state(db: Database, settings: Settings, tx_id: UUID) -> dict[str, Any] | None:
    async with db.transaction(actor=f"worker-{settings.instance_id}") as conn:
        cursor = await conn.execute(
            "SELECT status, lease_expires_at FROM transactions WHERE id = %s", (tx_id,)
        )
        return await cursor.fetchone()


async def _heartbeat(
    db: Database,
    settings: Settings,
    tx_id: UUID,
    token: int,
    lease_stop: asyncio.Event,
    lost_event: asyncio.Event,
    main_task: asyncio.Task,
) -> None:
    """Extend the lease; on a lost lease cancel the processing task."""
    while not lease_stop.is_set():
        try:
            await asyncio.wait_for(lease_stop.wait(), timeout=settings.heartbeat_seconds)
            return
        except TimeoutError:
            pass
        try:
            async with db.transaction(actor=f"worker-{settings.instance_id}") as conn:
                cursor = await conn.execute(
                    """
                    UPDATE transactions
                    SET lease_expires_at = now() + make_interval(secs => %s)
                    WHERE id = %s AND status = 'PROCESSING'
                      AND fencing_token = %s AND lease_owner = %s
                    """,
                    (settings.lease_seconds, tx_id, token, settings.instance_id),
                )
                updated = cursor.rowcount
        except asyncio.CancelledError:
            raise
        except Exception:
            # Transient DB trouble: lease still has ~2 heartbeat windows
            # left, so retry on the next tick instead of giving up.
            logger.warning("heartbeat update failed tx=%s; will retry", tx_id, exc_info=True)
            continue
        if updated == 0:
            logger.warning(
                "lease lost tx=%s token=%s; cancelling processing task", tx_id, token
            )
            lost_event.set()
            main_task.cancel()
            return


async def _republish_to_retry(
    channel: AbstractChannel,
    message: AbstractIncomingMessage,
    tx_id: UUID,
    settings: Settings,
) -> bool:
    """Publish a copy to payment.retry with x-retry-count incremented.

    Bounded by ``RABBITMQ_PUBLISH_TIMEOUT_SECONDS`` (AUD-P1-09): a
    half-open broker connection would otherwise keep this await alive
    forever while the delivery stays unacknowledged. On timeout the
    publish outcome is ambiguous, so the caller NACKs with requeue and
    the retry is published again on redelivery (safe: the worker is
    idempotent and ``x-retry-count`` is recomputed per attempt).
    """
    headers = dict(message.headers or {})
    headers["x-retry-count"] = _retry_count(message) + 1
    # Old messages may predate correlation propagation; give the retry
    # delivery the current (generated) identity so its logs still join up.
    if not headers.get("x-correlation-id"):
        headers["x-correlation-id"] = get_correlation_id()
    retry_message = BasicMessage(
        body=message.body,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=message.message_id,
        headers=headers,
        content_type=message.content_type or "application/json",
    )
    timeout = settings.rabbitmq_publish_timeout_seconds
    try:
        # Default exchange: routing key is the queue name itself. This
        # message then waits out the retry queue TTL (10s) and is
        # dead-lettered back to payment.process.
        await asyncio.wait_for(
            channel.default_exchange.publish(
                retry_message, routing_key="payment.retry", mandatory=True
            ),
            timeout=timeout,
        )
    except TimeoutError:
        logger.error(
            "publish to payment.retry timed out after %.1fs tx=%s; nacking for redelivery",
            timeout,
            tx_id,
        )
        return False
    except Exception:
        logger.exception("failed to publish to payment.retry tx=%s", tx_id)
        return False
    return True


async def _handle_transient(
    settings: Settings,
    channel: AbstractChannel,
    message: AbstractIncomingMessage,
    tx_id: UUID,
    reason: str,
) -> None:
    """Temporary-failure path: retry via payment.retry, else reject."""
    if _retry_count(message) >= 5:
        logger.warning("retry budget exhausted tx=%s reason=%s; rejecting", tx_id, reason)
        TRANSACTIONS_TOTAL.labels(status="dead_lettered").inc()
        await message.reject(requeue=False)
        return
    if await _republish_to_retry(channel, message, tx_id, settings):
        logger.info("tx=%s handed to payment.retry reason=%s", tx_id, reason)
        TRANSACTIONS_TOTAL.labels(status="retry").inc()
        await message.ack()
    else:
        await message.nack(requeue=True)


async def _provider_timeout_path(
    db: Database, settings: Settings, tx_id: UUID, token: int
) -> str:
    """Mock provider timeout: pre-check funds, SENT attempt, lost response, UNKNOWN."""
    actor = f"worker-{settings.instance_id}"
    async with db.transaction(actor=actor) as conn:
        # Pre-check accounts & funds before calling the external provider
        # (DESIGN.md section 6) so we never charge an external provider
        # when the internal wallet cannot cover the transfer.
        cursor = await conn.execute(
            """
            SELECT source_account_id, destination_account_id, amount_minor
            FROM transactions
            WHERE id = %s AND status = 'PROCESSING' AND fencing_token = %s
            FOR UPDATE
            """,
            (tx_id, token),
        )
        tx = await cursor.fetchone()
        if tx is None:
            return "lost_lease"

        src = tx["source_account_id"]
        dst = tx["destination_account_id"]
        amount = int(tx["amount_minor"])

        cursor = await conn.execute(
            """
            SELECT id, status, balance_minor, allow_negative
            FROM accounts
            WHERE id IN (%s, %s)
            ORDER BY id
            FOR SHARE
            """,
            (src, dst),
        )
        accounts = {row["id"]: row for row in await cursor.fetchall()}
        src_acc = accounts.get(src)
        dst_acc = accounts.get(dst)
        if (
            src_acc is None
            or src_acc["status"] != "ACTIVE"
            or (not src_acc["allow_negative"] and int(src_acc["balance_minor"]) < amount)
        ):
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'FAILED', failure_code = 'INSUFFICIENT_FUNDS',
                    failure_message = 'insufficient funds or inactive source account',
                    lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
                WHERE id = %s AND fencing_token = %s
                """,
                (tx_id, token),
            )
            return "failed"
        if dst_acc is None or dst_acc["status"] != "ACTIVE":
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'FAILED', failure_code = 'DESTINATION_UNAVAILABLE',
                    failure_message = 'destination account missing or not ACTIVE',
                    lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
                WHERE id = %s AND fencing_token = %s
                """,
                (tx_id, token),
            )
            return "failed"

        await conn.execute(
            """
            INSERT INTO provider_attempts (transaction_id, fencing_token, provider_request_id, status)
            VALUES (%s, %s, %s, 'SENT')
            ON CONFLICT (transaction_id, fencing_token) DO NOTHING
            """,
            (tx_id, token, str(tx_id)),
        )
    # Simulated provider call: the charge is sent with idempotency key
    # = transaction_id, but the response never arrives (accelerated
    # lab timeout of 1s instead of the production 5s).
    await asyncio.sleep(1)
    async with db.transaction(actor=actor) as conn:
        await conn.execute(
            """
            UPDATE provider_attempts
            SET status = 'TIMEOUT', responded_at = now(),
                raw_response = %s
            WHERE transaction_id = %s AND fencing_token = %s
            """,
            (Jsonb({"error": "mock provider timeout"}), tx_id, token),
        )
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'UNKNOWN', lease_owner = NULL, lease_expires_at = NULL
            WHERE id = %s AND status = 'PROCESSING' AND fencing_token = %s
            """,
            (tx_id, token),
        )
    logger.info("provider timeout tx=%s -> UNKNOWN (awaiting reconciler)", tx_id)
    return "unknown"


def _completed_payload(tx_id: UUID) -> dict[str, Any]:
    """Contract-shaped ``payment.completed`` payload with request context."""
    metadata: dict[str, Any] = {
        "event_type": "payment.completed",
        "status": "COMPLETED",
    }
    correlation_id = get_correlation_id()
    if correlation_id:
        metadata["correlation_id"] = correlation_id
    traceparent = get_traceparent()
    if traceparent:
        metadata["traceparent"] = traceparent
    tracestate = get_tracestate()
    if tracestate:
        metadata["tracestate"] = tracestate
    return {
        "transaction_id": str(tx_id),
        "v": 1,
        "metadata": metadata,
    }


async def _commit_ledger(
    db: Database, settings: Settings, tx_id: UUID, token: int
) -> str:
    """The single-DB-transaction ledger commit of DESIGN.md 4.3."""
    actor = f"worker-{settings.instance_id}"
    try:
        async with db.transaction(actor=actor) as conn:
            cursor = await conn.execute(
                """
                SELECT source_account_id, destination_account_id, amount_minor, currency
                FROM transactions
                WHERE id = %s AND status = 'PROCESSING' AND fencing_token = %s
                FOR UPDATE
                """,
                (tx_id, token),
            )
            tx = await cursor.fetchone()
            if tx is None:
                return "lost_lease"

            src = tx["source_account_id"]
            dst = tx["destination_account_id"]
            amount = int(tx["amount_minor"])
            currency = tx["currency"]

            # Lock both accounts in id order to avoid deadlocks between
            # opposite-direction payments.
            await conn.execute(
                "SELECT id FROM accounts WHERE id IN (%s, %s) ORDER BY id FOR UPDATE",
                (src, dst),
            )

            cursor = await conn.execute(
                """
                UPDATE accounts
                SET balance_minor = balance_minor - %s, version = version + 1
                WHERE id = %s AND status = 'ACTIVE'
                  AND (allow_negative OR balance_minor >= %s)
                RETURNING balance_minor
                """,
                (amount, src, amount),
            )
            debit = await cursor.fetchone()
            if debit is None:
                # Insufficient funds / inactive source: nothing moved
                # yet, so FAILED can commit in this same transaction.
                await conn.execute(
                    """
                    UPDATE transactions
                    SET status = 'FAILED', failure_code = 'INSUFFICIENT_FUNDS',
                        failure_message = 'insufficient funds or inactive source account',
                        lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
                    WHERE id = %s AND fencing_token = %s
                    """,
                    (tx_id, token),
                )
                return "failed"
            src_after = int(debit["balance_minor"])

            cursor = await conn.execute(
                """
                UPDATE accounts
                SET balance_minor = balance_minor + %s, version = version + 1
                WHERE id = %s AND status = 'ACTIVE'
                RETURNING balance_minor
                """,
                (amount, dst),
            )
            credit = await cursor.fetchone()
            if credit is None:
                # Debit must roll back with the whole transaction; the
                # FAILED marking happens in a fresh transaction below.
                raise _DestinationUnavailable(tx_id)
            dst_after = int(credit["balance_minor"])

            # Mock provider succeeded (idempotency key = transaction id).
            await conn.execute(
                """
                INSERT INTO provider_attempts (transaction_id, fencing_token, provider_request_id, status, responded_at)
                VALUES (%s, %s, %s, 'SUCCEEDED', now())
                ON CONFLICT (transaction_id, fencing_token) DO NOTHING
                """,
                (tx_id, token, str(tx_id)),
            )
            await conn.execute(
                """
                INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
                VALUES (%s, 'DEBIT', %s, %s, %s, %s),
                       (%s, 'CREDIT', %s, %s, %s, %s)
                """,
                (tx_id, src, currency, amount, src_after,
                 tx_id, dst, currency, amount, dst_after),
            )
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'COMPLETED', lease_owner = NULL,
                    lease_expires_at = NULL, finished_at = now()
                WHERE id = %s AND fencing_token = %s
                """,
                (tx_id, token),
            )
            await conn.execute(
                """
                INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
                VALUES (%s, 'payment.completed', 'payment.events', %s)
                """,
                (tx_id, Jsonb(_completed_payload(tx_id))),
            )
            return "completed"
    except _DestinationUnavailable:
        async with db.transaction(actor=actor) as conn:
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'FAILED', failure_code = 'DESTINATION_UNAVAILABLE',
                    failure_message = 'destination account missing or not ACTIVE',
                    lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
                WHERE id = %s AND status = 'PROCESSING' AND fencing_token = %s
                """,
                (tx_id, token),
            )
        logger.warning("destination unavailable tx=%s -> FAILED", tx_id)
        return "failed"


async def _process_claimed(
    db: Database, settings: Settings, tx_id: UUID, token: int
) -> str:
    if settings.chaos_crash_after_claim:
        logger.warning("CHAOS_CRASH_AFTER_CLAIM: exiting after claim tx=%s", tx_id)
        os._exit(1)
    if settings.chaos_delay_ms > 0:
        await asyncio.sleep(settings.chaos_delay_ms / 1000)
    if settings.chaos_provider_timeout:
        return await _provider_timeout_path(db, settings, tx_id, token)
    return await _commit_ledger(db, settings, tx_id, token)


async def handle_message(
    db: Database,
    settings: Settings,
    channel: AbstractChannel,
    message: AbstractIncomingMessage,
) -> None:
    """Bind the message's correlation/trace context for one delivery."""
    headers = message.headers or {}
    with request_context(
        headers.get("x-correlation-id") or headers.get("correlation_id"),
        headers.get("traceparent"),
        headers.get("tracestate"),
    ):
        await _handle_message(db, settings, channel, message)


async def _handle_message(
    db: Database,
    settings: Settings,
    channel: AbstractChannel,
    message: AbstractIncomingMessage,
) -> None:
    # 1) Permanent-error gate: size and schema, before any DB work.
    if len(message.body) > MAX_PAYLOAD_BYTES:
        logger.warning("oversized payload (%d bytes); rejecting", len(message.body))
        TRANSACTIONS_TOTAL.labels(status="rejected").inc()
        await message.reject(requeue=False)
        return
    try:
        payload = validate_payload(message.body)
    except ValueError as exc:
        logger.warning("invalid payload; rejecting: %s", exc)
        TRANSACTIONS_TOTAL.labels(status="rejected").inc()
        await message.reject(requeue=False)
        return
    tx_id = UUID(payload["transaction_id"])

    # 2) Atomic lease claim.
    try:
        token = await _claim(db, settings, tx_id)
    except Exception:
        logger.exception("claim failed tx=%s; treating as transient", tx_id)
        await _handle_transient(settings, channel, message, tx_id, "claim_error")
        return

    if token is None:
        try:
            row = await _read_state(db, settings, tx_id)
        except Exception:
            logger.exception("state read failed tx=%s; treating as transient", tx_id)
            await _handle_transient(settings, channel, message, tx_id, "state_read_error")
            return
        if row is None:
            logger.warning("transaction %s does not exist; rejecting to DLQ", tx_id)
            TRANSACTIONS_TOTAL.labels(status="dead_lettered").inc()
            await message.reject(requeue=False)
            return
        status = row["status"]
        if status in _TERMINAL_OR_PARKED:
            # Duplicate delivery (or reconciler/SRE territory): ACK.
            TRANSACTIONS_TOTAL.labels(status=status.lower()).inc()
            await message.ack()
            return
        # PROCESSING with a live lease (or a just-reset PENDING): let
        # payment.retry hold it for 10s instead of spinning here.
        await _handle_transient(settings, channel, message, tx_id, "lease_busy")
        return

    # 3) Claimed: heartbeat keeps the lease; losing it cancels us.
    started = time.monotonic()
    lost_lease = asyncio.Event()
    lease_stop = asyncio.Event()
    process_task = asyncio.create_task(_process_claimed(db, settings, tx_id, token))
    process_task.set_name(f"process-{tx_id}")
    heartbeat_task = asyncio.create_task(
        _heartbeat(db, settings, tx_id, token, lease_stop, lost_lease, process_task)
    )
    heartbeat_task.set_name(f"heartbeat-{tx_id}")

    async def _stop_heartbeat() -> None:
        lease_stop.set()
        heartbeat_task.cancel()
        try:
            await heartbeat_task
        except asyncio.CancelledError:
            pass

    try:
        outcome = await process_task
    except asyncio.CancelledError:
        await _stop_heartbeat()
        if lost_lease.is_set():
            # Zombie worker: another owner holds the lease now. Drop
            # this delivery; the new owner (or the reaper) finishes it.
            logger.warning("lease lost for tx=%s; acking stale delivery", tx_id)
            TRANSACTIONS_TOTAL.labels(status="lost_lease").inc()
            await message.ack()
            return
        raise
    except Exception:
        await _stop_heartbeat()
        logger.exception("processing failed tx=%s; treating as transient", tx_id)
        await _handle_transient(settings, channel, message, tx_id, "processing_error")
        return

    await _stop_heartbeat()
    duration = time.monotonic() - started
    if outcome == "lost_lease":
        TRANSACTIONS_TOTAL.labels(status="lost_lease").inc()
        PROCESSING_DURATION.labels(status="lost_lease").observe(duration)
        await message.ack()
        return
    # DB committed above; only now ACK (commit-before-ack ordering).
    TRANSACTIONS_TOTAL.labels(status=outcome).inc()
    PROCESSING_DURATION.labels(status=outcome).observe(duration)
    await message.ack()


async def main() -> None:
    settings = get_settings()
    configure_logging(settings, "worker")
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
            await handle_message(db, settings, channel, message)
        finally:
            if task is not None:
                in_flight.discard(task)

    queue, consumer_tag = await consume(channel, "payment.process", _callback, prefetch_count=10)
    logger.info("worker started instance=%s", settings.instance_id)
    try:
        await stop_event.wait()
    finally:
        logger.info("worker shutting down instance=%s", settings.instance_id)
        try:
            await queue.cancel(consumer_tag)
        except Exception:
            logger.warning("queue cancel failed", exc_info=True)
        # Consumer already cancelled above (no new deliveries); now
        # wait for in-flight messages to finish before closing MQ/DB.
        if in_flight:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*list(in_flight), return_exceptions=True), timeout=10
                )
            except TimeoutError:
                logger.warning("in-flight messages did not drain in 10s; closing anyway")
        stop_event.set()
        await stop_metrics_task(metrics_task)
        await connection.close()
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
