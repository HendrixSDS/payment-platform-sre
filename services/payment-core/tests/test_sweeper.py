"""Outbox sweeper: context propagation and publish bookkeeping."""

from __future__ import annotations

import asyncio
import json
from uuid import UUID

from conftest import ALICE_ID, MERCHANT_ID, FakeChannel, make_settings

from app.common.db import Database
from app.common.mq import get_channel
from app.sweeper import publish_batch

TRACE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
_TX_ID = UUID("00000000-0000-0000-0000-0000000000e3")


async def test_publish_batch_copies_context_to_amqp_headers(db: Database, fake_channel):
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-sweeper', 'test-sweeper-key-01', %s, %s, %s, 700, 'VND')
            """,
            (_TX_ID, "a" * 64, ALICE_ID, MERCHANT_ID),
        )
        await conn.execute(
            """
            INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
            VALUES (%s, 'payment.requested', 'payment.process', %s)
            """,
            (
                _TX_ID,
                json.dumps(
                    {
                        "transaction_id": str(_TX_ID),
                        "v": 1,
                        "metadata": {
                            "event_type": "payment.requested",
                            "correlation_id": "corr-sweep-1",
                            "traceparent": TRACE,
                        },
                    }
                ),
            ),
        )

    count = await publish_batch(
        db, fake_channel, make_settings(instance_id="test-sweeper")
    )
    assert count == 1
    message, routing_key = fake_channel.default_exchange.published[0]
    assert routing_key == "payment.process"
    assert message.headers["x-correlation-id"] == "corr-sweep-1"
    assert message.headers["traceparent"] == TRACE
    assert message.message_id is not None

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT published_at FROM outbox_events WHERE aggregate_id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["published_at"] is not None


async def test_publish_batch_falls_back_to_transaction_id_as_correlation(
    db: Database, fake_channel
):
    """Rows written before the patch (no metadata) still get an id."""
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-sweeper', 'test-sweeper-key-02', %s, %s, %s, 700, 'VND')
            """,
            (_TX_ID, "b" * 64, ALICE_ID, MERCHANT_ID),
        )
        await conn.execute(
            """
            INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
            VALUES (%s, 'payment.requested', 'payment.process', %s)
            """,
            (_TX_ID, json.dumps({"transaction_id": str(_TX_ID), "v": 1})),
        )

    await publish_batch(db, fake_channel, make_settings(instance_id="test-sweeper"))
    message, _ = fake_channel.default_exchange.published[0]
    assert message.headers["x-correlation-id"] == str(_TX_ID)


class _SlowExchange:
    """A broker confirm that never arrives within the test timeout."""

    async def publish(self, *args, **kwargs) -> None:
        await asyncio.sleep(1)


async def test_publish_timeout_fails_the_row_instead_of_wedging(db: Database):
    channel = FakeChannel()
    channel.default_exchange = _SlowExchange()
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-sweeper', 'test-sweeper-key-03', %s, %s, %s, 700, 'VND')
            """,
            (_TX_ID, "c" * 64, ALICE_ID, MERCHANT_ID),
        )
        await conn.execute(
            """
            INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
            VALUES (%s, 'payment.requested', 'payment.process', %s)
            """,
            (_TX_ID, json.dumps({"transaction_id": str(_TX_ID), "v": 1})),
        )

    count = await publish_batch(
        db,
        channel,
        make_settings(
            instance_id="test-sweeper", rabbitmq_publish_timeout_seconds=0.05
        ),
    )
    assert count == 1

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            """
            SELECT published_at, publish_attempts, last_error
            FROM outbox_events WHERE aggregate_id = %s
            """,
            (_TX_ID,),
        )
        row = await cursor.fetchone()
    assert row["published_at"] is None
    assert row["publish_attempts"] == 1
    assert "TimeoutError" in row["last_error"]


class _RecordingConnection:
    def __init__(self) -> None:
        self.kwargs: dict[str, object] | None = None

    async def channel(self, **kwargs: object) -> FakeChannel:
        self.kwargs = kwargs
        return FakeChannel()


async def test_publisher_channels_raise_on_unroutable_messages():
    """Mandatory routing must surface returns, not mark events published."""
    connection = _RecordingConnection()
    await get_channel(connection, publisher_confirms=True)

    assert connection.kwargs is not None
    assert connection.kwargs["publisher_confirms"] is True
    assert connection.kwargs["on_return_raises"] is True
