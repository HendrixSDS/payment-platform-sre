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

import pytest
from conftest import ALICE_ID, MERCHANT_ID, FakeMessage, make_settings

from app.common.db import Database
from app.dlq_handler import _extract_transaction_id, handle_message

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
