"""Fencing-token protection (DESIGN.md 4.3) through the real worker.

Mandatory regression B. Worker A claims the lease (token=1) and stalls;
the lease expires and worker B claims it (token=2) and completes the
ledger. When A wakes up, its heartbeat finds the lease gone (token
mismatch), cancels A's processing and A acks the stale delivery without
writing anything: exactly one DEBIT/CREDIT pair may exist afterwards.

Both deliveries come from a real RabbitMQ queue in an isolated vhost
(Phase 3, step 3.1): the fencing invariant itself lives in PostgreSQL,
but the stale delivery must be ACKed on a real broker — an unacked
zombie delivery would be redelivered and re-processed forever.
"""

from __future__ import annotations

import asyncio
import json
from uuid import UUID

import aio_pika
from conftest import ALICE_ID, MERCHANT_ID, SEED_AMOUNT, make_settings

from app.common.db import Database
from app.worker import _commit_ledger, handle_message

_TX_ID = UUID("00000000-0000-0000-0000-0000000000e1")
_AMOUNT = 123_000


async def _insert_pending_tx(db: Database) -> None:
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-client', 'test-fencing-key-01', %s, %s, %s, %s, 'VND')
            """,
            (_TX_ID, "a" * 64, ALICE_ID, MERCHANT_ID, _AMOUNT),
        )


async def _wait_for_claim(db: Database) -> None:
    for _ in range(100):
        async with db.transaction(actor="test-assert") as conn:
            cursor = await conn.execute(
                "SELECT status, fencing_token FROM transactions WHERE id = %s", (_TX_ID,)
            )
            row = await cursor.fetchone()
        if row is not None and row["status"] == "PROCESSING" and row["fencing_token"] == 1:
            return
        await asyncio.sleep(0.05)
    raise AssertionError("worker A did not claim the lease (token=1) in time")


async def _wait_for_broker_drain(
    rabbitmq_url: str, vhost: str, queue: str, timeout: float = 15
) -> dict:
    """Poll until both deliveries are ACKed (management stats lag)."""
    from conftest import queue_metrics

    deadline = asyncio.get_running_loop().time() + timeout
    depth = {"messages_ready": -1, "messages_unacknowledged": -1}
    while asyncio.get_running_loop().time() < deadline:
        depth = await queue_metrics(rabbitmq_url, vhost, queue)
        if depth == {"messages_ready": 0, "messages_unacknowledged": 0}:
            return depth
        await asyncio.sleep(0.2)
    return depth


async def test_zombie_worker_cannot_double_spend(db: Database, isolated_vhost):
    vhost, amqp_url, _mgmt = isolated_vhost
    await _insert_pending_tx(db)

    settings_a = make_settings(
        instance_id="test-worker-a",
        heartbeat_seconds=1,
        lease_seconds=30,
        chaos_delay_ms=30_000,
    )
    settings_b = make_settings(
        instance_id="test-worker-b",
        heartbeat_seconds=1,
        lease_seconds=30,
        chaos_delay_ms=0,
    )

    connection = await aio_pika.connect_robust(amqp_url)
    try:
        channel = await connection.channel()
        # Two deliveries of the same transaction, plus a routable
        # destination for every path the worker may take (retry).
        queue = await channel.declare_queue("payment.process", durable=True)
        await channel.declare_queue("payment.retry", durable=True)
        body = json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode()
        for _ in range(2):
            await channel.default_exchange.publish(
                aio_pika.Message(
                    body=body,
                    message_id=str(_TX_ID),
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=queue.name,
            )
        message_a = await asyncio.wait_for(queue.get(no_ack=False), timeout=5)
        message_b = await asyncio.wait_for(queue.get(no_ack=False), timeout=5)

        task_a = asyncio.create_task(handle_message(db, settings_a, channel, message_a))
        await _wait_for_claim(db)

        # A's lease expires while A is still stuck in its delay.
        async with db.transaction(actor="test-setup") as conn:
            await conn.execute(
                "UPDATE transactions SET lease_expires_at = now() - interval '1 second' WHERE id = %s",
                (_TX_ID,),
            )

        # B claims (token becomes 2) and completes the payment.
        await asyncio.wait_for(
            handle_message(db, settings_b, channel, message_b), timeout=15
        )

        # A finally wakes: heartbeat sees token/owner mismatch and cancels
        # A's processing; A acks the stale delivery and writes nothing.
        await asyncio.wait_for(task_a, timeout=15)
    finally:
        await connection.close()

    # Both deliveries were ACKed on the real broker: nothing is left to
    # redeliver. Management statistics are eventually consistent, so the
    # final state is polled with a deadline instead of read once.
    depth = await _wait_for_broker_drain(amqp_url, vhost, "payment.process")
    assert depth == {"messages_ready": 0, "messages_unacknowledged": 0}

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT status, fencing_token FROM transactions WHERE id = %s", (_TX_ID,)
        )
        tx = await cursor.fetchone()
        assert tx["status"] == "COMPLETED"
        assert tx["fencing_token"] == 2

        cursor = await conn.execute(
            "SELECT entry_type FROM ledger_entries WHERE transaction_id = %s ORDER BY entry_type",
            (_TX_ID,),
        )
        entries = await cursor.fetchall()
        assert [e["entry_type"] for e in entries] == ["CREDIT", "DEBIT"]

        for account_id, expected in (
            (ALICE_ID, SEED_AMOUNT - _AMOUNT),
            (MERCHANT_ID, _AMOUNT),
        ):
            cursor = await conn.execute(
                "SELECT balance_minor FROM accounts WHERE id = %s", (account_id,)
            )
            assert (await cursor.fetchone())["balance_minor"] == expected

    # The zombie's own commit path is fenced by the token, not just by
    # its heartbeat being cancelled. Re-run the exact final write with
    # token=1 after worker B committed with token=2: it must be a no-op.
    stale_outcome = await _commit_ledger(db, settings_a, _TX_ID, 1)
    assert stale_outcome == "lost_lease"

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s",
            (_TX_ID,),
        )
        assert (await cursor.fetchone())["n"] == 2
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM outbox_events "
            "WHERE aggregate_id = %s AND event_type = 'payment.completed'",
            (_TX_ID,),
        )
        assert (await cursor.fetchone())["n"] == 1
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM transaction_events "
            "WHERE transaction_id = %s AND to_status = 'COMPLETED'",
            (_TX_ID,),
        )
        assert (await cursor.fetchone())["n"] == 1
        cursor = await conn.execute(
            "SELECT fencing_token FROM transactions WHERE id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["fencing_token"] == 2
