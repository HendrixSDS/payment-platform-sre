"""Mandatory regression C: crash after the broker confirm, before commit.

The sweeper publishes with ``message_id = outbox_events.id`` and marks
the row published only after the broker confirms. If the process dies
between the confirm and that UPDATE, the row is republished and the
consumer must absorb the duplicate. This test uses a real RabbitMQ
exchange/queue and a real PostgreSQL outbox, not a fake exchange: it
injects the crash by raising immediately after the real publish
resolves, then retries the same row and processes both deliveries.
"""

from __future__ import annotations

import asyncio
import json
from uuid import UUID, uuid4

from conftest import ALICE_ID, MERCHANT_ID, make_settings, queue_metrics

from app.common.db import Database
from app.common.mq import get_channel
from app.sweeper import publish_batch
from app.worker import handle_message


class _CrashAfterConfirmExchange:
    """Delegate to the real exchange, then simulate a process crash."""

    def __init__(self, inner) -> None:
        self._inner = inner

    async def publish(self, message, routing_key=None, mandatory=False) -> None:
        await self._inner.publish(
            message, routing_key=routing_key, mandatory=mandatory
        )
        raise RuntimeError("simulated crash after broker confirm")


class _CrashAfterConfirmChannel:
    def __init__(self, inner) -> None:
        self._inner = inner

    async def get_exchange(self, name: str):
        return _CrashAfterConfirmExchange(await self._inner.get_exchange(name))


async def _insert_pending(db: Database, tx_id: UUID) -> None:
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-outbox-crash', %s, %s, %s, %s, 700, 'VND')
            """,
            (tx_id, f"test-outbox-crash-{tx_id}", "a" * 64, ALICE_ID, MERCHANT_ID),
        )


async def _row(db: Database, outbox_id: UUID) -> dict:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            """
            SELECT published_at, publish_attempts, last_error
            FROM outbox_events WHERE id = %s
            """,
            (outbox_id,),
        )
        return await cursor.fetchone()


async def test_outbox_crash_after_confirm_republishes_same_message_id(
    db: Database, amqp_connection, settings
):
    tx_id = uuid4()
    outbox_id = uuid4()
    queue_name = f"test.outbox.{uuid4().hex}"
    routing_key = queue_name

    await _insert_pending(db, tx_id)
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO outbox_events (id, aggregate_id, event_type, routing_key, payload)
            VALUES (%s, %s, 'payment.requested', %s, %s)
            """,
            (
                outbox_id,
                tx_id,
                routing_key,
                f'{{"transaction_id": "{tx_id}", "v": 1}}',
            ),
        )

    channel = await get_channel(amqp_connection, publisher_confirms=True)
    exchange = await channel.get_exchange("payment.exchange")
    queue = await channel.declare_queue(queue_name, auto_delete=True)
    await queue.bind(exchange, routing_key=routing_key)
    sweeper_settings = make_settings(instance_id="test-outbox-crash-sweeper")

    try:
        # 1) Broker confirmed the publish, then the sweeper "crashed"
        #    before it could mark the row published.
        assert await publish_batch(db, _CrashAfterConfirmChannel(channel), sweeper_settings) == 1
        row = await _row(db, outbox_id)
        assert row["published_at"] is None
        assert row["publish_attempts"] == 1
        assert "simulated crash after broker confirm" in row["last_error"]

        first = await asyncio.wait_for(queue.get(no_ack=False), timeout=5)
        assert first.message_id == str(outbox_id)
        # Compare JSON semantics, not bytes: jsonb does not preserve key
        # insertion order, so a byte-exact expectation is over-specified
        # (AUD-P1-06).
        assert json.loads(first.body) == {"transaction_id": str(tx_id), "v": 1}

        # 2) The retry passes the backoff and publishes the same row
        #    again with the same message_id.
        async with db.transaction(actor="test-setup") as conn:
            await conn.execute(
                "UPDATE outbox_events SET next_attempt_at = now() WHERE id = %s",
                (outbox_id,),
            )
        assert await publish_batch(db, channel, sweeper_settings) == 1
        row = await _row(db, outbox_id)
        assert row["published_at"] is not None
        assert row["publish_attempts"] == 2

        second = await asyncio.wait_for(queue.get(no_ack=False), timeout=5)
        assert second.message_id == str(outbox_id)
        assert second.body == first.body

        # 3) Deliver both copies to the real worker path. The second is
        #    a duplicate of an already-terminal transaction -> ACK, no
        #    second ledger pair, no second payment.completed event.
        worker_settings = make_settings(instance_id="test-outbox-crash-worker")
        await asyncio.wait_for(
            handle_message(db, worker_settings, channel, first), timeout=15
        )
        await asyncio.wait_for(
            handle_message(db, worker_settings, channel, second), timeout=15
        )

        async with db.transaction(actor="test-assert") as conn:
            cursor = await conn.execute(
                "SELECT status FROM transactions WHERE id = %s", (tx_id,)
            )
            assert (await cursor.fetchone())["status"] == "COMPLETED"
            cursor = await conn.execute(
                "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s",
                (tx_id,),
            )
            assert (await cursor.fetchone())["n"] == 2
            cursor = await conn.execute(
                "SELECT count(*) AS n FROM outbox_events "
                "WHERE aggregate_id = %s AND event_type = 'payment.completed'",
                (tx_id,),
            )
            assert (await cursor.fetchone())["n"] == 1
            cursor = await conn.execute(
                "SELECT count(*) AS n FROM transaction_events "
                "WHERE transaction_id = %s AND to_status = 'COMPLETED'",
                (tx_id,),
            )
            assert (await cursor.fetchone())["n"] == 1

        depth = await queue_metrics(settings.rabbitmq_url, "/", queue_name)
        assert depth == {"messages_ready": 0, "messages_unacknowledged": 0}
    finally:
        await channel.close()
