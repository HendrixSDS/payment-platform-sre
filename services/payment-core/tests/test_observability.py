"""Observability contract: structured logs and context propagation.

These tests pin the externally visible behaviour added by the hardening
patch: one JSON object per log line with stable keys, and the request
identity travelling API -> outbox -> worker -> outbox.
"""

from __future__ import annotations

import asyncio
import json
import logging
from uuid import UUID

from conftest import ALICE_ID, MERCHANT_ID, FakeMessage, make_settings

from app.common.context import (
    get_correlation_id,
    get_trace_id,
    request_context,
)
from app.common.db import Database
from app.common.log_setup import JsonFormatter, _ContextFilter
from app.worker import handle_message

TRACE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
SPAN_ID = "00f067aa0ba902b7"

_WORKER_TX_ID = UUID("00000000-0000-0000-0000-0000000000e4")


def test_json_log_line_has_stable_fields_and_context():
    record = logging.LogRecord(
        "app.worker",
        logging.INFO,
        __file__,
        1,
        "payment completed tx=%s",
        (str(_WORKER_TX_ID),),
        None,
    )
    with request_context("corr-log-1", TRACE):
        assert _ContextFilter("worker", "worker-1", "test").filter(record)
        payload = json.loads(JsonFormatter().format(record))

    assert payload["level"] == "INFO"
    assert payload["service"] == "worker"
    assert payload["environment"] == "test"
    assert payload["logger"] == "app.worker"
    assert payload["instance_id"] == "worker-1"
    assert payload["worker_id"] == "worker-1"
    assert payload["correlation_id"] == "corr-log-1"
    assert payload["trace_id"] == TRACE_ID
    assert payload["span_id"] == SPAN_ID
    assert payload["transaction_id"] == str(_WORKER_TX_ID)
    assert payload["event"] == f"payment completed tx={_WORKER_TX_ID}"
    assert "exception" not in payload


def test_invalid_correlation_id_is_replaced_and_context_is_restored():
    with request_context("bad value\nwith newline") as correlation_id:
        assert correlation_id != "bad value\nwith newline"
        assert len(correlation_id) == 32
        assert get_correlation_id() == correlation_id
        assert get_trace_id() == ""

    assert get_correlation_id() == ""


async def test_api_echoes_correlation_and_stores_it_in_outbox(api_client, db: Database):
    body = {
        "client_id": "test-client",
        "source_account_id": str(ALICE_ID),
        "destination_account_id": str(MERCHANT_ID),
        "amount_minor": 1_000,
        "currency": "VND",
    }
    response = api_client.post(
        "/payments",
        json=body,
        headers={
            "Idempotency-Key": "test-obs-api-0001",
            "X-Correlation-ID": "corr-api-1",
            "traceparent": TRACE,
        },
    )
    assert response.status_code == 202
    assert response.headers["X-Correlation-ID"] == "corr-api-1"
    tx_id = response.json()["transaction_id"]

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT payload FROM outbox_events WHERE aggregate_id = %s", (tx_id,)
        )
        payload = (await cursor.fetchone())["payload"]
    metadata = payload["metadata"]
    assert metadata["correlation_id"] == "corr-api-1"
    assert metadata["traceparent"] == TRACE


async def test_api_replaces_unsafe_correlation_header(api_client, db: Database):
    body = {
        "client_id": "test-client",
        "source_account_id": str(ALICE_ID),
        "destination_account_id": str(MERCHANT_ID),
        "amount_minor": 1_000,
        "currency": "VND",
    }
    response = api_client.post(
        "/payments",
        json=body,
        headers={
            "Idempotency-Key": "test-obs-api-0002",
            "X-Correlation-ID": "not safe with spaces",
        },
    )
    assert response.status_code == 202
    correlation_id = response.headers["X-Correlation-ID"]
    assert correlation_id != "not safe with spaces"
    assert len(correlation_id) == 32

    tx_id = response.json()["transaction_id"]
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT payload FROM outbox_events WHERE aggregate_id = %s", (tx_id,)
        )
        payload = (await cursor.fetchone())["payload"]
    assert payload["metadata"]["correlation_id"] == correlation_id


async def test_worker_completed_event_carries_correlation(db: Database, fake_channel):
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-obs', 'test-obs-worker-1', %s, %s, %s, 500, 'VND')
            """,
            (_WORKER_TX_ID, "f" * 64, ALICE_ID, MERCHANT_ID),
        )

    message = FakeMessage(
        json.dumps({"transaction_id": str(_WORKER_TX_ID), "v": 1}).encode(),
        message_id="00000000-0000-0000-0000-0000000000f4",
        headers={
            "x-correlation-id": "corr-worker-1",
            "traceparent": TRACE,
        },
    )
    await asyncio.wait_for(
        handle_message(
            db, make_settings(instance_id="test-obs-worker"), fake_channel, message
        ),
        timeout=15,
    )
    assert message.acked

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT payload FROM outbox_events "
            "WHERE aggregate_id = %s AND event_type = 'payment.completed'",
            (_WORKER_TX_ID,),
        )
        payload = (await cursor.fetchone())["payload"]
    metadata = payload["metadata"]
    assert metadata["correlation_id"] == "corr-worker-1"
    assert metadata["traceparent"] == TRACE
    assert metadata["status"] == "COMPLETED"
