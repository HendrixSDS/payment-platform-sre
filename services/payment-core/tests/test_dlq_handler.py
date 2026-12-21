"""DLQ linking regressions.

The sweeper publishes with ``message_id = outbox_events.id``. The DLQ
handler must link the dead letter to ``transactions.id`` from the
message body (or the outbox row), never assume ``message_id`` is a
transaction id.
"""

from __future__ import annotations

import asyncio
import json
from uuid import UUID

import aio_pika
import psycopg
import pytest
from conftest import ALICE_ID, MERCHANT_ID, FakeMessage, make_settings, queue_metrics

from app.common.db import Database
from app.common.mq import MAX_PAYLOAD_BYTES
from app.dlq_handler import (
    _extract_transaction_id,
    _source_queue,
    handle_message,
    redrive_dead_letter,
)

_TX_ID = UUID("00000000-0000-0000-0000-0000000000e5")
_OUTBOX_ID = UUID("00000000-0000-0000-0000-0000000000f5")


class _Msg(FakeMessage):
    """FakeMessage with the aio-pika delivery_count attribute."""

    delivery_count = 1


async def _insert_pending_tx(db: Database, tx_id: UUID, key: str) -> None:
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-dlq', %s, %s, %s, %s, 1000, 'VND')
            """,
            (tx_id, key, "e" * 64, ALICE_ID, MERCHANT_ID),
        )


async def test_dlq_parks_transaction_using_body_not_outbox_message_id(db: Database):
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-01")
    message = _Msg(
        json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode(),
        message_id=str(_OUTBOX_ID),  # exactly what the sweeper sets
        headers={"x-correlation-id": "corr-dlq-1"},
    )
    settings = make_settings(instance_id="test-dlq")
    stop_event = asyncio.Event()

    await asyncio.wait_for(
        handle_message(db, settings, message, stop_event), timeout=15
    )

    assert message.acked
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT status FROM transactions WHERE id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["status"] == "DEAD_LETTERED"

        cursor = await conn.execute(
            "SELECT transaction_id, message_id FROM dead_letter_messages "
            "WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        row = await cursor.fetchone()
    assert row is not None
    assert row["transaction_id"] == _TX_ID


def test_extract_transaction_id_prefers_body_over_message_id():
    message = _Msg(
        json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode(),
        message_id=str(_OUTBOX_ID),
    )
    assert _extract_transaction_id(message, message.headers) == _TX_ID


async def test_dlq_resolves_outbox_message_id_for_unparseable_body(db: Database):
    """A poison body can still be linked through outbox_events.id."""
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-02")
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO outbox_events (id, aggregate_id, event_type, routing_key, payload)
            VALUES (%s, %s, 'payment.requested', 'payment.process', %s)
            """,
            (
                _OUTBOX_ID,
                _TX_ID,
                json.dumps({"transaction_id": str(_TX_ID), "v": 1}),
            ),
        )

    message = _Msg(b"\xffnot-json", message_id=str(_OUTBOX_ID))
    await asyncio.wait_for(
        handle_message(
            db, make_settings(instance_id="test-dlq"), message, asyncio.Event()
        ),
        timeout=15,
    )

    assert message.acked
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT status FROM transactions WHERE id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["status"] == "DEAD_LETTERED"
        cursor = await conn.execute(
            "SELECT transaction_id FROM dead_letter_messages WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        assert (await cursor.fetchone())["transaction_id"] == _TX_ID


async def test_dlq_never_parks_a_live_lease(db: Database):
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-03")
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'PROCESSING', lease_owner = 'live-worker',
                lease_expires_at = now() + interval '30 seconds',
                fencing_token = fencing_token + 1
            WHERE id = %s
            """,
            (_TX_ID,),
        )

    message = _Msg(
        json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode(),
        message_id=str(_OUTBOX_ID),
    )
    stop_event = asyncio.Event()
    stop_event.set()  # skip the 2s wait; the nack decision is what matters
    await asyncio.wait_for(
        handle_message(
            db, make_settings(instance_id="test-dlq"), message, stop_event
        ),
        timeout=15,
    )

    assert message.nacked and message.requeue is True
    assert not message.acked
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT status FROM transactions WHERE id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["status"] == "PROCESSING"
        cursor = await conn.execute("SELECT count(*) AS n FROM dead_letter_messages")
        assert (await cursor.fetchone())["n"] == 0


async def test_dlq_redelivery_stores_the_evidence_row_once(db: Database):
    """Crash between INSERT and ACK: the broker redelivers the same message."""
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-04")
    settings = make_settings(instance_id="test-dlq")
    stop_event = asyncio.Event()

    for _ in range(2):
        message = _Msg(
            json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode(),
            message_id=str(_OUTBOX_ID),
            headers={"x-death": [{"reason": "rejected", "count": 1}]},
        )
        await asyncio.wait_for(
            handle_message(db, settings, message, stop_event), timeout=15
        )
        assert message.acked

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM dead_letter_messages WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        assert (await cursor.fetchone())["n"] == 1
        cursor = await conn.execute(
            "SELECT status FROM transactions WHERE id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["status"] == "DEAD_LETTERED"


async def test_dlq_distinct_messages_are_all_stored(db: Database):
    """Different dead letters for the same transaction stay distinct."""
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-05")
    settings = make_settings(instance_id="test-dlq")
    stop_event = asyncio.Event()

    for message_id in (str(_OUTBOX_ID), "00000000-0000-0000-0000-0000000000f6"):
        message = _Msg(
            json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode(),
            message_id=message_id,
        )
        await asyncio.wait_for(
            handle_message(db, settings, message, stop_event), timeout=15
        )

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM dead_letter_messages WHERE transaction_id = %s",
            (_TX_ID,),
        )
        assert (await cursor.fetchone())["n"] == 2


class _AckCrashMessage(_Msg):
    """The DB INSERT commits, then the process dies before the ACK."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.ack_calls = 0

    async def ack(self) -> None:
        self.ack_calls += 1
        if self.ack_calls == 1:
            raise RuntimeError("simulated crash after INSERT, before ACK")
        self.acked = True


async def test_dlq_crash_between_insert_and_ack_is_idempotent(db: Database):
    """Broker redelivery after a crash must not duplicate evidence/events."""
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-06")
    settings = make_settings(instance_id="test-dlq")
    stop_event = asyncio.Event()
    body = json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode()

    first = _AckCrashMessage(body, message_id=str(_OUTBOX_ID))
    with pytest.raises(RuntimeError, match="simulated crash after INSERT, before ACK"):
        await asyncio.wait_for(
            handle_message(db, settings, first, stop_event), timeout=15
        )
    assert first.acked is False

    # The evidence row and the DEAD_LETTERED transition are already
    # committed. The broker therefore redelivers the same message.
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM dead_letter_messages WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        assert (await cursor.fetchone())["n"] == 1
        cursor = await conn.execute(
            "SELECT status FROM transactions WHERE id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["status"] == "DEAD_LETTERED"

    second = _Msg(body, message_id=str(_OUTBOX_ID))
    await asyncio.wait_for(
        handle_message(db, settings, second, stop_event), timeout=15
    )
    assert second.acked

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM dead_letter_messages WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        assert (await cursor.fetchone())["n"] == 1
        cursor = await conn.execute(
            "SELECT status FROM transactions WHERE id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["status"] == "DEAD_LETTERED"
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM transaction_events "
            "WHERE transaction_id = %s AND to_status = 'DEAD_LETTERED'",
            (_TX_ID,),
        )
        assert (await cursor.fetchone())["n"] == 1


# ---------------------------------------------------------------------------
# AUD-P1-11 -- the database, not the application, must de-duplicate
# ---------------------------------------------------------------------------


async def test_duplicate_message_id_is_rejected_by_the_schema(db: Database):
    """Two plain INSERTs with the same message_id must not both land."""
    body = json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode()
    params = (str(_OUTBOX_ID), None, "payment.process", "rejected", 1, body, "{}")

    async with db.transaction(actor="test-dlq-race") as conn:
        await conn.execute(
            """
            INSERT INTO dead_letter_messages
              (message_id, transaction_id, source_queue, reason, delivery_count, payload, headers)
            VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
            """,
            params,
        )

    with pytest.raises(psycopg.errors.UniqueViolation):
        async with db.transaction(actor="test-dlq-race") as conn:
            await conn.execute(
                """
                INSERT INTO dead_letter_messages
                  (message_id, transaction_id, source_queue, reason, delivery_count, payload, headers)
                VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
                """,
                params,
            )

    # The handler's ON CONFLICT path swallows the duplicate instead.
    async with db.transaction(actor="test-dlq-race") as conn:
        cursor = await conn.execute(
            """
            INSERT INTO dead_letter_messages
              (message_id, transaction_id, source_queue, reason, delivery_count, payload, headers)
            VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
            ON CONFLICT (message_id) DO NOTHING
            RETURNING id
            """,
            params,
        )
        assert await cursor.fetchone() is None

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM dead_letter_messages WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        assert (await cursor.fetchone())["n"] == 1


async def test_concurrent_redelivery_stores_one_evidence_row(db: Database):
    """Two handlers racing on one redelivery must agree on one row."""
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-07")
    settings = make_settings(instance_id="test-dlq")
    body = json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode()
    first = _Msg(body, message_id=str(_OUTBOX_ID))
    second = _Msg(body, message_id=str(_OUTBOX_ID))

    await asyncio.wait_for(
        asyncio.gather(
            handle_message(db, settings, first, asyncio.Event()),
            handle_message(db, settings, second, asyncio.Event()),
        ),
        timeout=30,
    )

    assert first.acked and second.acked
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM dead_letter_messages WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        assert (await cursor.fetchone())["n"] == 1


# ---------------------------------------------------------------------------
# AUD-P2-04 -- evidence rows are bounded
# ---------------------------------------------------------------------------


async def test_oversized_payload_is_truncated_with_a_marker(db: Database):
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-08")
    settings = make_settings(instance_id="test-dlq")
    padding = b"x" * (MAX_PAYLOAD_BYTES + 4096)
    body = b'{"transaction_id": "' + str(_TX_ID).encode() + b'", "v": 1, "pad": "' + padding + b'"}'
    # The body is too big to parse, so the transaction id comes from the
    # header (exactly the production path for a poison message).
    message = _Msg(
        body,
        message_id=str(_OUTBOX_ID),
        headers={"transaction_id": str(_TX_ID)},
    )

    await asyncio.wait_for(
        handle_message(db, settings, message, asyncio.Event()), timeout=30
    )
    assert message.acked

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            """
            SELECT octet_length(payload) AS bytes,
                   headers->>'_payload_truncated' AS truncated,
                   (headers->>'_payload_original_bytes')::bigint AS original
            FROM dead_letter_messages WHERE message_id = %s
            """,
            (str(_OUTBOX_ID),),
        )
        row = await cursor.fetchone()
    assert row is not None
    assert row["bytes"] == MAX_PAYLOAD_BYTES
    assert row["truncated"] == "true"
    assert row["original"] == len(body)


async def test_oversized_headers_are_bounded_with_a_marker(db: Database):
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-09")
    settings = make_settings(instance_id="test-dlq")
    body = json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode()
    message = _Msg(
        body,
        message_id=str(_OUTBOX_ID),
        headers={
            "transaction_id": str(_TX_ID),
            "x-death": [{"queue": "payment.process", "reason": "delivery_limit", "count": 1}],
            "x-bulk": "y" * (MAX_PAYLOAD_BYTES * 2),
        },
    )

    await asyncio.wait_for(
        handle_message(db, settings, message, asyncio.Event()), timeout=30
    )
    assert message.acked

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            """
            SELECT octet_length(headers::text) AS bytes,
                   headers->>'_headers_truncated' AS truncated,
                   headers->>'x-death' IS NOT NULL AS kept_death,
                   source_queue
            FROM dead_letter_messages WHERE message_id = %s
            """,
            (str(_OUTBOX_ID),),
        )
        row = await cursor.fetchone()
    assert row is not None
    assert row["bytes"] <= MAX_PAYLOAD_BYTES
    assert row["truncated"] == "true"
    assert row["kept_death"] is True
    # Evidence still names the real origin queue.
    assert row["source_queue"] == "payment.process"


# ---------------------------------------------------------------------------
# AUD-P1-22 -- source_queue is derived, never hard-coded
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({}, "payment.process"),
        ({"x-first-death-queue": "payment.custom"}, "payment.custom"),
        (
            {"x-death": [{"queue": "payment.custom", "reason": "rejected", "count": 1}]},
            "payment.custom",
        ),
        (
            {
                "x-death": [
                    {"queue": "payment.retry", "reason": "expired", "count": 2},
                    {"queue": "payment.worker", "reason": "delivery_limit", "count": 1},
                ]
            },
            "payment.worker",
        ),
        (
            {"x-death": [{"queue": "payment.retry", "reason": "expired", "count": 2}]},
            "payment.retry",
        ),
    ],
)
def test_source_queue_is_derived_from_broker_headers(headers, expected):
    assert _source_queue(headers) == expected


async def test_stored_source_queue_follows_x_death(db: Database):
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-10")
    settings = make_settings(instance_id="test-dlq")
    body = json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode()
    message = _Msg(
        body,
        message_id=str(_OUTBOX_ID),
        headers={
            "transaction_id": str(_TX_ID),
            "x-death": [{"queue": "payment.custom", "reason": "rejected", "count": 1}],
        },
    )

    await asyncio.wait_for(
        handle_message(db, settings, message, asyncio.Event()), timeout=30
    )

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT source_queue AS n FROM dead_letter_messages WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        row = await cursor.fetchone()
    assert row is not None
    assert row["n"] == "payment.custom"


# ---------------------------------------------------------------------------
# Mandatory regression D -- the whole redelivery path on a real broker
# (Phase 3, step 3.1): x-death headers are generated by RabbitMQ, not by
# the test, so source_queue/reason/delivery_count are checked against the
# broker's own output.
# ---------------------------------------------------------------------------


async def _get_with_retry(queue, timeout: float = 5):
    """``queue.get`` that tolerates broker-side routing latency.

    ``basic.reject`` has no broker reply, so the dead-lettered copy may
    not be routable to the next queue at the instant the reject call
    returns; a single ``get`` then raises ``QueueEmpty`` (observed ~1 in
    3 runs). Poll with a deadline instead of assuming synchronous
    routing.
    """
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        message = await queue.get(no_ack=False, fail=False)
        if message is not None:
            return message
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"no message available in {queue.name} after {timeout}s")
        await asyncio.sleep(0.05)


async def test_real_broker_dead_letter_is_parked_with_broker_x_death(
    db: Database, isolated_vhost
):
    vhost, amqp_url, _mgmt = isolated_vhost
    await _insert_pending_tx(db, _TX_ID, "test-dlq-key-11")
    settings = make_settings(instance_id="test-dlq-real")

    connection = await aio_pika.connect_robust(amqp_url)
    try:
        channel = await connection.channel()
        dlx = await channel.declare_exchange(
            "payment.dlx", aio_pika.ExchangeType.DIRECT, durable=True
        )
        dlq = await channel.declare_queue("payment.dlq", durable=True)
        await dlq.bind(dlx, routing_key="dead")
        # The hop queue dead-letters into payment.dlx exactly like
        # payment.process does, but in this throwaway vhost.
        hop = await channel.declare_queue(
            "payment.deadletter.hop",
            durable=True,
            arguments={
                "x-dead-letter-exchange": "payment.dlx",
                "x-dead-letter-routing-key": "dead",
            },
        )

        body = json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode()
        await channel.default_exchange.publish(
            aio_pika.Message(
                body=body,
                message_id=str(_OUTBOX_ID),
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key=hop.name,
        )

        # Consume from the hop and reject: this is the real "rejected"
        # death that generates the x-death header set.
        dying = await _get_with_retry(hop)
        await dying.reject(requeue=False)

        dead = await _get_with_retry(dlq)
        x_death = (dead.headers or {}).get("x-death")
        assert isinstance(x_death, list) and x_death, f"no x-death headers: {dead.headers}"
        first = x_death[0]
        assert first["queue"] == hop.name
        assert first["reason"] == "rejected"
        assert int(first["count"]) == 1
        assert (dead.headers or {}).get("x-first-death-queue") == hop.name

        await asyncio.wait_for(
            handle_message(db, settings, dead, asyncio.Event()), timeout=15
        )
    finally:
        await connection.close()

    # The handler ACKed the real delivery: nothing is left in the DLQ
    # (polled — management statistics lag).
    deadline = asyncio.get_running_loop().time() + 10
    depth = {"messages_ready": -1, "messages_unacknowledged": -1}
    while asyncio.get_running_loop().time() < deadline:
        depth = await queue_metrics(amqp_url, vhost, "payment.dlq")
        if depth == {"messages_ready": 0, "messages_unacknowledged": 0}:
            break
        await asyncio.sleep(0.2)
    assert depth == {"messages_ready": 0, "messages_unacknowledged": 0}

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            """
            SELECT source_queue, reason, delivery_count, transaction_id
            FROM dead_letter_messages WHERE message_id = %s
            """,
            (str(_OUTBOX_ID),),
        )
        row = await cursor.fetchone()
        assert row is not None
        assert row["source_queue"] == hop.name
        assert row["reason"] == "rejected"
        assert row["delivery_count"] == 1
        assert row["transaction_id"] == _TX_ID

        cursor = await conn.execute(
            "SELECT status, fencing_token FROM transactions WHERE id = %s", (_TX_ID,)
        )
        tx = await cursor.fetchone()
        assert tx["status"] == "DEAD_LETTERED"
        assert tx["fencing_token"] == 1


async def test_redrive_dead_letter_moves_tx_to_pending_and_emits_outbox(db: Database):
    await _insert_pending_tx(db, _TX_ID, "test-dlq-redrive-01")
    message = _Msg(
        json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode(),
        message_id=str(_OUTBOX_ID),
    )
    await handle_message(db, make_settings(instance_id="test-dlq"), message, asyncio.Event())

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT id FROM dead_letter_messages WHERE message_id = %s",
            (str(_OUTBOX_ID),),
        )
        dlq_id = (await cursor.fetchone())["id"]

    assert await redrive_dead_letter(db, "sre-test", dlq_id, "sre-alice", "fixed bug") is True
    # Second redrive is a no-op (row is already REDRIVEN).
    assert await redrive_dead_letter(db, "sre-test", dlq_id, "sre-alice") is False

    async with db.transaction(actor="test-assert") as conn:
        tx = await (
            await conn.execute(
                "SELECT status, failure_code FROM transactions WHERE id = %s", (_TX_ID,)
            )
        ).fetchone()
        assert tx["status"] == "PENDING"
        assert tx["failure_code"] is None

        dlm = await (
            await conn.execute(
                "SELECT status, resolved_by, resolution_note FROM dead_letter_messages WHERE id = %s",
                (dlq_id,),
            )
        ).fetchone()
        assert dlm["status"] == "REDRIVEN"
        assert dlm["resolved_by"] == "sre-alice"
        assert dlm["resolution_note"] == "fixed bug"

        outbox = await (
            await conn.execute(
                "SELECT payload FROM outbox_events WHERE aggregate_id = %s", (_TX_ID,)
            )
        ).fetchone()
        assert outbox["payload"]["metadata"]["reason"] == "redrive"
