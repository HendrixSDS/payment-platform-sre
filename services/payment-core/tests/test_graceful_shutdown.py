"""Mandatory regression E: SIGTERM during an in-flight payment.

A real worker subprocess consumes from an isolated RabbitMQ vhost and
writes to the isolated PostgreSQL database. While the worker is inside
its post-claim delay (a deterministic stand-in for provider latency),
the test sends SIGTERM and asserts:

* the row stays PROCESSING — observed in the database, not in
  eventually-consistent broker statistics — from SIGTERM until the
  drain finishes, so no ACK/commit can be mistaken for an early
  completion (AUD-P1-07);
* the worker drains the in-flight message, commits the ledger, and only
  then closes the PostgreSQL pool (exit code 0, log ordering);
* the queue is empty afterwards — polled, because management stats lag
  behind process exit — so the broker does not redeliver an
  already-committed payment;
* the accounting invariants still hold.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from pathlib import Path
from uuid import uuid4

import aio_pika
from aio_pika import ExchangeType
from conftest import ALICE_ID, DATABASE_URL, MERCHANT_ID, queue_metrics

from app.common.db import Database

BASE_DIR = Path(__file__).resolve().parents[1]


def _find_event_schema() -> Path:
    """Locate ``contracts/payment-event.schema.json`` in any layout.

    The tests run from a checkout (``services/payment-core`` -> repo
    root two levels up) and from the audit container, where the service
    is mounted at ``/source`` and the contracts at ``/contracts``.
    ``BASE_DIR.parents[1]`` raises ``IndexError`` on the shallow mount,
    so walk up from this file instead and fall back to a path that
    simply does not exist (the caller skips the env var then).
    """
    here = Path(__file__).resolve()
    for parent in (here.parent, *here.parents):
        candidate = parent / "contracts" / "payment-event.schema.json"
        if candidate.is_file():
            return candidate
    return Path("/nonexistent/payment-event.schema.json")


SCHEMA_PATH = _find_event_schema()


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


async def _scalar(db: Database, sql: str, params: tuple = ()) -> object:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(sql, params)
        row = await cursor.fetchone()
        return None if row is None else next(iter(row.values()))


async def _wait_for_final_queue_state(
    rabbitmq_url: str, vhost: str, queue: str, timeout: float = 10
) -> dict:
    """Poll until the management API reports the queue drained.

    Statistics are eventually consistent: reading them once immediately
    after process exit can still show the just-ACKed delivery as
    unacknowledged (AUD-P1-07), so poll with a deadline instead.
    """
    deadline = asyncio.get_running_loop().time() + timeout
    depth = {"messages_ready": -1, "messages_unacknowledged": -1}
    while asyncio.get_running_loop().time() < deadline:
        depth = await queue_metrics(rabbitmq_url, vhost, queue)
        if depth == {"messages_ready": 0, "messages_unacknowledged": 0}:
            return depth
        await asyncio.sleep(0.2)
    return depth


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

    # Async subprocess: no blocking Popen in the event loop (ASYNC220),
    # and the exit code / stdout are awaited rather than reaped in a
    # worker thread.
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "app.worker",
        cwd=str(BASE_DIR),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        # DB-observable state: PROCESSING means the worker claimed the
        # row, which happens only while it holds the delivery
        # unacknowledged. No broker statistics are read before SIGTERM,
        # so their lag can no longer eat the 6s delay window
        # (AUD-P1-07).
        await _wait_for_status(db, tx_id, "PROCESSING")

        process.send_signal(signal.SIGTERM)

        # Still inside the 6s delay: poll the database — the row must
        # not become COMPLETED while the drain has not finished.
        deadline = asyncio.get_running_loop().time() + 2.0
        while asyncio.get_running_loop().time() < deadline:
            assert await _scalar(
                db, "SELECT status AS n FROM transactions WHERE id = %s", (tx_id,)
            ) == "PROCESSING"
            await asyncio.sleep(0.1)

        returncode = await asyncio.wait_for(process.wait(), timeout=30)
        assert returncode == 0
        logs = (await process.stdout.read()).decode("utf-8", "replace")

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

        depth = await _wait_for_final_queue_state(amqp_url, vhost, "payment.process")
        assert depth == {"messages_ready": 0, "messages_unacknowledged": 0}
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
