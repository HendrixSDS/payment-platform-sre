"""Insufficient-funds branch: FAILED without touching the ledger."""

from __future__ import annotations

import asyncio
import json
from uuid import UUID

from conftest import ALICE_ID, MERCHANT_ID, SEED_AMOUNT, FakeMessage, make_settings

from app.common.db import Database
from app.worker import handle_message

_TX_ID = UUID("00000000-0000-0000-0000-0000000000e2")


async def test_transfer_above_balance_fails_without_ledger(db: Database, fake_channel):
    amount = SEED_AMOUNT + 1  # one minor unit above Alice's balance
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-client', 'test-insufficient-01', %s, %s, %s, %s, 'VND')
            """,
            (_TX_ID, "b" * 64, ALICE_ID, MERCHANT_ID, amount),
        )

    settings = make_settings(instance_id="test-worker", heartbeat_seconds=1)
    message = FakeMessage(
        json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode(),
        message_id=str(_TX_ID),
    )
    await asyncio.wait_for(handle_message(db, settings, fake_channel, message), timeout=15)
    assert message.acked

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            """
            SELECT status, failure_code, finished_at
            FROM transactions WHERE id = %s
            """,
            (_TX_ID,),
        )
        tx = await cursor.fetchone()
        assert tx["status"] == "FAILED"
        assert tx["failure_code"] == "INSUFFICIENT_FUNDS"
        assert tx["finished_at"] is not None

        cursor = await conn.execute(
            "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (_TX_ID,)
        )
        assert (await cursor.fetchone())["n"] == 0

        for account_id, expected in ((ALICE_ID, SEED_AMOUNT), (MERCHANT_ID, 0)):
            cursor = await conn.execute(
                "SELECT balance_minor FROM accounts WHERE id = %s", (account_id,)
            )
            assert (await cursor.fetchone())["balance_minor"] == expected


async def test_provider_timeout_path_checks_funds_before_calling_provider(
    db: Database, fake_channel
):
    """Insufficient funds must fail locally without recording a provider attempt."""
    amount = SEED_AMOUNT + 1
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-client', 'test-insufficient-02', %s, %s, %s, %s, 'VND')
            """,
            (_TX_ID, "c" * 64, ALICE_ID, MERCHANT_ID, amount),
        )

    settings = make_settings(
        instance_id="test-worker", heartbeat_seconds=1, chaos_provider_timeout=True
    )
    message = FakeMessage(
        json.dumps({"transaction_id": str(_TX_ID), "v": 1}).encode(),
        message_id=str(_TX_ID),
    )
    await asyncio.wait_for(handle_message(db, settings, fake_channel, message), timeout=15)
    assert message.acked

    async with db.transaction(actor="test-assert") as conn:
        tx = await (
            await conn.execute(
                "SELECT status, failure_code FROM transactions WHERE id = %s", (_TX_ID,)
            )
        ).fetchone()
        assert tx["status"] == "FAILED"
        assert tx["failure_code"] == "INSUFFICIENT_FUNDS"

        attempts = await (
            await conn.execute(
                "SELECT count(*) AS n FROM provider_attempts WHERE transaction_id = %s",
                (_TX_ID,),
            )
        ).fetchone()
        assert attempts["n"] == 0
