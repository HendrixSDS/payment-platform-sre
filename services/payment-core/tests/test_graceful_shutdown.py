"""Mandatory regression E: SIGTERM during an in-flight payment.

A real worker subprocess consumes from an isolated RabbitMQ vhost and
writes to the isolated PostgreSQL database. While the worker is inside
its post-claim delay (a deterministic stand-in for provider latency),
the test sends SIGTERM and asserts:

* the AMQP delivery is still unacknowledged while the transaction is
  PROCESSING (no ACK before the DB commit);
* the worker drains the in-flight message, commits the ledger, ACKs it,
  and only then closes the PostgreSQL pool (exit code 0);
* the queue is empty afterwards, so the broker does not redeliver an
  already-committed payment;
* the accounting invariants still hold.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import aio_pika
from aio_pika import ExchangeType
from conftest import ALICE_ID, DATABASE_URL, MERCHANT_ID, queue_metrics

from app.common.db import Database

BASE_DIR = Path(__file__).resolve().parents[1]
SCHEMA_PATH = BASE_DIR.parents[1] / "contracts" / "payment-event.schema.json"


async def _wait_for_status(
    db: Database, tx_id, expected: str, timeout: float = 30
) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        async with db.transaction(actor="test-assert") as conn:
            cursor = await conn.execute(
                "SELECT status, lease_owner FROM transactions WHERE id = %s", (tx_id,)
            )
            row = await cursor.fetchone()
        if row is not None and row["status"] == expected:
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"transaction {tx_id} never reached {expected}")


async def _wait_for_unacked(
    rabbitmq_url: str, vhost: str, queue: str, timeout: float = 10
) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        depth = await queue_metrics(rabbitmq_url, vhost, queue)
        if depth["messages_unacknowledged"] >= 1:
            return
        await asyncio.sleep(0.1)
    raise AssertionError("the worker never held an unacknowledged delivery")


async def _scalar(db: Database, sql: str, params: tuple = ()) -> object:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(sql, params)
        row = await cursor.fetchone()
        return None if row is None else next(iter(row.values()))


async def test_sigterm_drains_inflight_payment_before_closing_pool(
    db: Database, isolated_vhost
):
    vhost, amqp_url, _mgmt = isolated_vhost
    tx_id = uuid4()

    # Declare the vhost-local topology and publish one real message.
    connection = await aio_pika.connect_robust(amqp_url)
    try:
        channel = await connection.channel()
        exchange = await channel.declare_exchange(
            "payment.exchange", ExchangeType.DIRECT, durable=True
        )
        queue = await channel.declare_queue("payment.process", durable=True)
        await queue.bind(exchange, routing_key="payment.process")
        await exchange.publish(
            aio_pika.Message(
                body=json.dumps({"transaction_id": str(tx_id), "v": 1}).encode(),
                content_type="application/json",
                message_id=str(tx_id),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key="payment.process",
        )
    finally:
        await connection.close()

    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-shutdown', %s, %s, %s, %s, 900, 'VND')
            """,
            (tx_id, f"test-shutdown-{tx_id}", "b" * 64, ALICE_ID, MERCHANT_ID),
        )

    env = os.environ.copy()
    env.update(
        {
            "DATABASE_URL": DATABASE_URL,
            "RABBITMQ_URL": amqp_url,
            "INSTANCE_ID": "test-shutdown-worker",
            "LEASE_SECONDS": "30",
            "HEARTBEAT_SECONDS": "1",
            "CHAOS_DELAY_MS": "6000",
            "CHAOS_CRASH_AFTER_CLAIM": "false",
            "CHAOS_PROVIDER_TIMEOUT": "false",
            "METRICS_PORT": "9191",
            "LOG_FORMAT": "json",
            "ENVIRONMENT": "test",
            "PYTHONPATH": str(BASE_DIR),
        }
    )
    if SCHEMA_PATH.is_file():
        env["PAYMENT_EVENT_SCHEMA_PATH"] = str(SCHEMA_PATH)

    process = subprocess.Popen(
        [sys.executable, "-m", "app.worker"],
        cwd=str(BASE_DIR),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        await _wait_for_status(db, tx_id, "PROCESSING")
        await _wait_for_unacked(amqp_url, vhost, "payment.process")

        process.send_signal(signal.SIGTERM)

        # Still inside the 6s delay: the row must not be COMPLETED and
        # the delivery must still be unacknowledged.
        await asyncio.sleep(0.75)
        assert await _scalar(
            db, "SELECT status AS n FROM transactions WHERE id = %s", (tx_id,)
        ) == "PROCESSING"
        depth = await queue_metrics(amqp_url, vhost, "payment.process")
        assert depth["messages_unacknowledged"] >= 1
        assert depth["messages_ready"] == 0

        returncode = await asyncio.to_thread(process.wait, 30)
        assert returncode == 0
        logs = await asyncio.to_thread(process.stdout.read)

        # The drain completed the commit and ACK, then closed the pool.
        assert "worker shutting down" in logs
        assert "postgres pool closed" in logs
        assert logs.index("worker shutting down") < logs.index("postgres pool closed")

        assert await _scalar(
            db, "SELECT status AS n FROM transactions WHERE id = %s", (tx_id,)
        ) == "COMPLETED"
        assert (
            await _scalar(
                db,
                "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s",
                (tx_id,),
            )
            == 2
        )
        assert (
            await _scalar(
                db,
                "SELECT count(*) AS n FROM outbox_events "
                "WHERE aggregate_id = %s AND event_type = 'payment.completed'",
                (tx_id,),
            )
            == 1
        )
        assert await _scalar(db, "SELECT sum(balance_minor) AS n FROM accounts") == 0
        assert await _scalar(db, "SELECT count(*) AS n FROM v_ledger_orphans") == 0
        assert await _scalar(db, "SELECT count(*) AS n FROM v_stuck_transactions") == 0

        depth = await queue_metrics(amqp_url, vhost, "payment.process")
        assert depth == {"messages_ready": 0, "messages_unacknowledged": 0}
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
