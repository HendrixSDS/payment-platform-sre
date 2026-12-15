"""Reconciler outcomes for UNKNOWN transactions.

The reconciler must settle only on evidence from ``provider_attempts``:
charge recorded -> COMPLETED with a balanced ledger; declined -> FAILED
with no ledger; no evidence -> PENDING and a fresh payment.requested.
A provider-confirmed charge that the wallet can no longer fund must
**not** be marked FAILED (that would hide a real liability).
"""

from __future__ import annotations

from uuid import UUID

from conftest import ALICE_ID, MERCHANT_ID

from app.common.db import Database
from app.reconciler import reconcile_one

_TX_ID = UUID("00000000-0000-0000-0000-0000000000d1")


async def _unknown_tx(
    db: Database,
    *,
    amount: int,
    attempt_status: str | None,
    key: str = "test-recon-key-01",
) -> UUID:
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-recon', %s, %s, %s, %s, %s, 'VND')
            """,
            (_TX_ID, key, "d" * 64, ALICE_ID, MERCHANT_ID, amount),
        )
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'PROCESSING', lease_owner = 'test-worker',
                lease_expires_at = now() + interval '30 seconds',
                fencing_token = 1, attempt_count = 1
            WHERE id = %s
            """,
            (_TX_ID,),
        )
        if attempt_status is not None:
            await conn.execute(
                """
                INSERT INTO provider_attempts
                    (transaction_id, fencing_token, provider_request_id, status, responded_at)
                VALUES (%s, 1, %s, %s, now())
                """,
                (_TX_ID, str(_TX_ID), attempt_status),
            )
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'UNKNOWN', lease_owner = NULL, lease_expires_at = NULL
            WHERE id = %s
            """,
            (_TX_ID,),
        )
    return _TX_ID


async def _tx_row(db: Database) -> dict:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT status, failure_code, finished_at FROM transactions WHERE id = %s",
            (_TX_ID,),
        )
        return await cursor.fetchone()


async def _count(db: Database, sql: str, params: tuple = ()) -> int:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(sql, params)
        return int((await cursor.fetchone())["n"])


async def test_provider_charge_is_settled_and_completed(db: Database):
    await _unknown_tx(db, amount=900_000, attempt_status="TIMEOUT")

    outcome = await reconcile_one(db, "test-reconciler", _TX_ID)

    assert outcome == "completed"
    row = await _tx_row(db)
    assert row["status"] == "COMPLETED"
    assert row["finished_at"] is not None
    assert await _count(
        db, "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (_TX_ID,)
    ) == 2
    assert await _count(
        db,
        "SELECT count(*) AS n FROM outbox_events "
        "WHERE aggregate_id = %s AND event_type = 'payment.completed'",
        (_TX_ID,),
    ) == 1
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute("SELECT sum(balance_minor) AS n FROM accounts")
        assert (await cursor.fetchone())["n"] == 0
        cursor = await conn.execute(
            "SELECT balance_minor FROM accounts WHERE id = %s", (MERCHANT_ID,)
        )
        assert (await cursor.fetchone())["balance_minor"] == 900_000


async def test_provider_decline_marks_failed_without_ledger(db: Database):
    await _unknown_tx(db, amount=900_000, attempt_status="DECLINED")

    outcome = await reconcile_one(db, "test-reconciler", _TX_ID)

    assert outcome == "failed"
    row = await _tx_row(db)
    assert row["status"] == "FAILED"
    assert row["failure_code"] == "PROVIDER_DECLINED"
    assert row["finished_at"] is not None
    assert await _count(
        db, "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (_TX_ID,)
    ) == 0


async def test_unknown_without_evidence_returns_to_pending(db: Database):
    await _unknown_tx(db, amount=900_000, attempt_status=None)

    outcome = await reconcile_one(db, "test-reconciler", _TX_ID)

    assert outcome == "pending"
    assert (await _tx_row(db))["status"] == "PENDING"
    assert await _count(
        db,
        "SELECT count(*) AS n FROM outbox_events "
        "WHERE aggregate_id = %s AND event_type = 'payment.requested'",
        (_TX_ID,),
    ) == 1
    assert await _count(
        db, "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (_TX_ID,)
    ) == 0


async def test_provider_charge_with_insufficient_funds_stays_unknown(db: Database):
    """Never turn a provider-confirmed charge into a FAILED payment."""
    await _unknown_tx(db, amount=900_000, attempt_status="TIMEOUT")
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            "UPDATE accounts SET balance_minor = 1000 WHERE id = %s", (ALICE_ID,)
        )

    outcome = await reconcile_one(db, "test-reconciler", _TX_ID)

    assert outcome == "needs_funds"
    row = await _tx_row(db)
    assert row["status"] == "UNKNOWN"
    assert row["failure_code"] is None
    assert await _count(
        db, "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (_TX_ID,)
    ) == 0
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT balance_minor FROM accounts WHERE id = %s", (ALICE_ID,)
        )
        assert (await cursor.fetchone())["balance_minor"] == 1000


async def test_reconciliation_is_idempotent_on_rerun(db: Database):
    await _unknown_tx(db, amount=900_000, attempt_status="TIMEOUT")
    assert await reconcile_one(db, "test-reconciler", _TX_ID) == "completed"

    assert await reconcile_one(db, "test-reconciler", _TX_ID) == "skipped"
    assert await _count(
        db, "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (_TX_ID,)
    ) == 2
