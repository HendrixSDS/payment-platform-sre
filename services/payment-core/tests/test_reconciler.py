"""Reconciler outcomes for UNKNOWN transactions.

The reconciler must settle only on **explicit** evidence from
``provider_attempts`` under the transaction's current fencing token:

* ``SUCCEEDED`` -> COMPLETED with a balanced ledger;
* ``DECLINED`` -> FAILED with no ledger;
* no attempt for the current token -> PENDING and a fresh
  ``payment.requested``;
* ``SENT`` / ``TIMEOUT`` / ``ERROR`` -> stays UNKNOWN (AUD-P2-01): an
  attempted call is not an answer, so no financial outcome may be
  inferred from it;
* an attempt recorded under an older fencing token is ignored
  (AUD-P2-02).

A provider-confirmed charge that the wallet can no longer fund must
**not** be marked FAILED (that would hide a real liability). Candidate
selection must not let permanently blocked rows starve newer ones
(AUD-P2-03).
"""

from __future__ import annotations

from uuid import UUID, uuid4

from conftest import ALICE_ID, MERCHANT_ID

from app.common.db import Database
from app.reconciler import reconcile_once, reconcile_one

_TX_ID = UUID("00000000-0000-0000-0000-0000000000d1")


async def _unknown_tx(
    db: Database,
    *,
    amount: int,
    attempt_status: str | None,
    key: str = "test-recon-key-01",
    tx_id: UUID = _TX_ID,
    fencing_token: int = 1,
    attempt_token: int | None = None,
) -> UUID:
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-recon', %s, %s, %s, %s, %s, 'VND')
            """,
            (tx_id, key, "d" * 64, ALICE_ID, MERCHANT_ID, amount),
        )
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'PROCESSING', lease_owner = 'test-worker',
                lease_expires_at = now() + interval '30 seconds',
                fencing_token = %s, attempt_count = 1
            WHERE id = %s
            """,
            (fencing_token, tx_id),
        )
        if attempt_status is not None:
            await conn.execute(
                """
                INSERT INTO provider_attempts
                    (transaction_id, fencing_token, provider_request_id, status, responded_at)
                VALUES (%s, %s, %s, %s, now())
                """,
                (
                    tx_id,
                    fencing_token if attempt_token is None else attempt_token,
                    str(tx_id),
                    attempt_status,
                ),
            )
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'UNKNOWN', lease_owner = NULL, lease_expires_at = NULL
            WHERE id = %s
            """,
            (tx_id,),
        )
    return tx_id


async def _tx_row(db: Database, tx_id: UUID = _TX_ID) -> dict:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT status, failure_code, finished_at FROM transactions WHERE id = %s",
            (tx_id,),
        )
        return await cursor.fetchone()


async def _count(db: Database, sql: str, params: tuple = ()) -> int:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(sql, params)
        return int((await cursor.fetchone())["n"])


async def test_provider_charge_is_settled_and_completed(db: Database):
    await _unknown_tx(db, amount=900_000, attempt_status="SUCCEEDED")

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
    await _unknown_tx(db, amount=900_000, attempt_status="SUCCEEDED")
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
    await _unknown_tx(db, amount=900_000, attempt_status="SUCCEEDED")
    assert await reconcile_one(db, "test-reconciler", _TX_ID) == "completed"

    assert await reconcile_one(db, "test-reconciler", _TX_ID) == "skipped"
    assert await _count(
        db, "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (_TX_ID,)
    ) == 2


# ---------------------------------------------------------------------------
# AUD-P2-01 -- ambiguous provider evidence must never settle
# ---------------------------------------------------------------------------


async def test_ambiguous_attempt_status_never_settles(db: Database):
    """TIMEOUT/ERROR/SENT are attempts, not answers (AUD-P2-01)."""
    for index, status in enumerate(("TIMEOUT", "ERROR", "SENT")):
        tx_id = uuid4()
        await _unknown_tx(
            db,
            amount=900_000,
            attempt_status=status,
            key=f"test-recon-ambiguous-{index}",
            tx_id=tx_id,
        )
        outcome = await reconcile_one(db, "test-reconciler", tx_id)
        assert outcome == "unknown", f"{status} must not settle, got {outcome}"
        row = await _tx_row(db, tx_id)
        assert row["status"] == "UNKNOWN"
        assert row["finished_at"] is None
        assert row["failure_code"] is None

    assert await _count(
        db,
        "SELECT count(*) AS n FROM ledger_entries "
        "WHERE transaction_id IN (SELECT id FROM transactions WHERE client_id='test-recon')",
    ) == 0
    assert await _count(db, "SELECT sum(balance_minor) AS n FROM accounts") == 0


async def test_ambiguous_status_does_not_requeue_a_charge(db: Database):
    """A TIMEOUT must not re-emit payment.requested (it could re-charge)."""
    await _unknown_tx(db, amount=900_000, attempt_status="TIMEOUT")

    assert await reconcile_one(db, "test-reconciler", _TX_ID) == "unknown"
    assert (await _tx_row(db))["status"] == "UNKNOWN"
    assert await _count(
        db,
        "SELECT count(*) AS n FROM outbox_events "
        "WHERE aggregate_id = %s AND event_type = 'payment.requested'",
        (_TX_ID,),
    ) == 0


# ---------------------------------------------------------------------------
# AUD-P2-02 -- evidence must belong to the current fencing token
# ---------------------------------------------------------------------------


async def test_stale_fencing_token_evidence_is_ignored(db: Database):
    """A SUCCEEDED attempt from an older token must not settle the row."""
    await _unknown_tx(
        db,
        amount=900_000,
        attempt_status="SUCCEEDED",
        fencing_token=2,
        attempt_token=1,  # zombie worker from the previous claim
    )

    # No attempt exists under the current token (2) -> safe retry, no settle.
    outcome = await reconcile_one(db, "test-reconciler", _TX_ID)
    assert outcome == "pending"
    row = await _tx_row(db)
    assert row["status"] == "PENDING"
    assert row["finished_at"] is None
    assert await _count(
        db, "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (_TX_ID,)
    ) == 0
    assert await _count(db, "SELECT sum(balance_minor) AS n FROM accounts") == 0


async def test_current_token_evidence_still_settles(db: Database):
    """The fencing filter must not hide legitimate evidence."""
    await _unknown_tx(
        db,
        amount=900_000,
        attempt_status="SUCCEEDED",
        fencing_token=2,
        attempt_token=2,
    )

    assert await reconcile_one(db, "test-reconciler", _TX_ID) == "completed"
    assert (await _tx_row(db))["status"] == "COMPLETED"


async def test_stale_decline_cannot_fail_a_reclaimed_transaction(db: Database):
    await _unknown_tx(
        db,
        amount=900_000,
        attempt_status="DECLINED",
        fencing_token=3,
        attempt_token=1,
    )

    assert await reconcile_one(db, "test-reconciler", _TX_ID) == "pending"
    row = await _tx_row(db)
    assert row["status"] == "PENDING"
    assert row["failure_code"] is None


# ---------------------------------------------------------------------------
# AUD-P2-03 -- blocked rows must not starve newer UNKNOWN rows
# ---------------------------------------------------------------------------


async def test_blocked_rows_do_not_starve_newer_candidates(db: Database):
    """100 permanently ambiguous rows must not pin the candidate window."""
    blocked = [uuid4() for _ in range(100)]
    for index, tx_id in enumerate(blocked):
        await _unknown_tx(
            db,
            amount=100,
            attempt_status="TIMEOUT",
            key=f"test-starve-old-{index}",
            tx_id=tx_id,
        )
    newcomer = uuid4()
    await _unknown_tx(
        db,
        amount=100,
        attempt_status=None,
        key="test-starve-new",
        tx_id=newcomer,
    )

    first = await reconcile_once(db, "test-reconciler")
    # The window is full of older rows, so the newcomer is not reached yet.
    assert first.get("unknown", 0) == 100
    assert first.get("pending", 0) == 0
    assert (await _tx_row(db, newcomer))["status"] == "UNKNOWN"

    # Every blocked row was pushed to the back of ORDER BY updated_at, so
    # the newcomer is selected in the next cycle instead of starving.
    second = await reconcile_once(db, "test-reconciler")
    assert second.get("pending", 0) == 1
    assert (await _tx_row(db, newcomer))["status"] == "PENDING"

    # The blocked rows are still UNKNOWN and still visible to the SRE view.
    assert await _count(
        db,
        "SELECT count(*) AS n FROM v_stuck_transactions v "
        "JOIN transactions t ON t.id = v.id "
        "WHERE t.idempotency_key ~ '^test-starve-old-'",
    ) == 100
