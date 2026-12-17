"""Mandatory regression A: simultaneous opposite-direction transfers.

Two transfers, Alice -> Bob and Bob -> Alice, are claimed and then
committed through the real worker path at the same instant (barrier).
Both use the same account pair, so a wrong lock order would deadlock.
PostgreSQL is real; the test asserts no deadlock/lock timeout, exact
balances, exactly one balanced ledger pair per transaction, valid
state/events, and the accounting invariants.
"""

from __future__ import annotations

import asyncio
from uuid import UUID, uuid4

from conftest import ALICE_ID, BOB_ID, SEED_AMOUNT, SYSTEM_ID, make_settings

from app.common.db import Database
from app.worker import _claim, _commit_ledger

ROUNDS = 5
AMOUNT = 500_000


async def _fund_bob(db: Database) -> UUID:
    """Give Bob the same 10,000,000 VND starting balance as Alice.

    The funding goes through a real COMPLETED transaction with a
    balanced SYSTEM -> Bob ledger pair, so invariants #1/#2/#3 stay true.
    """
    tx_id = uuid4()
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-bidirectional', %s, %s, %s, %s, %s, 'VND')
            """,
            (tx_id, f"test-bidir-fund-{tx_id}", "e" * 64, SYSTEM_ID, BOB_ID, SEED_AMOUNT),
        )
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'PROCESSING', lease_owner = 'test-seed',
                lease_expires_at = now() + interval '30 seconds',
                fencing_token = fencing_token + 1, attempt_count = attempt_count + 1
            WHERE id = %s
            """,
            (tx_id,),
        )
        await conn.execute(
            "UPDATE accounts SET balance_minor = balance_minor - %s WHERE id = %s",
            (SEED_AMOUNT, SYSTEM_ID),
        )
        await conn.execute(
            "UPDATE accounts SET balance_minor = balance_minor + %s WHERE id = %s",
            (SEED_AMOUNT, BOB_ID),
        )
        await conn.execute(
            """
            INSERT INTO ledger_entries
              (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
            VALUES
              (%s, 'DEBIT', %s, 'VND', %s, %s),
              (%s, 'CREDIT', %s, 'VND', %s, %s)
            """,
            (
                tx_id, SYSTEM_ID, SEED_AMOUNT, -2 * SEED_AMOUNT,
                tx_id, BOB_ID, SEED_AMOUNT, SEED_AMOUNT,
            ),
        )
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'COMPLETED', lease_owner = NULL,
                lease_expires_at = NULL, finished_at = now()
            WHERE id = %s
            """,
            (tx_id,),
        )
    return tx_id


async def _insert_pending(
    db: Database, tx_id: UUID, source: UUID, destination: UUID, amount: int, key: str
) -> None:
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-bidirectional', %s, %s, %s, %s, %s, 'VND')
            """,
            (tx_id, key, "f" * 64, source, destination, amount),
        )


async def _scalar(db: Database, sql: str, params: tuple = ()) -> object:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(sql, params)
        row = await cursor.fetchone()
        return None if row is None else next(iter(row.values()))


async def test_bidirectional_transfer_is_deadlock_free_and_balanced(db: Database):
    await _fund_bob(db)

    # Real lock timeout: an accidental deadlock or a >2s lock wait must
    # surface and fail the test instead of hanging the suite.
    worker_db = Database(make_settings(db_lock_timeout_ms=2000, db_pool_max_size=10))
    await worker_db.connect()
    try:
        tx_ids: list[UUID] = []
        for round_no in range(ROUNDS):
            tx_ab = uuid4()
            tx_ba = uuid4()
            await _insert_pending(
                db, tx_ab, ALICE_ID, BOB_ID, AMOUNT, f"test-bidir-ab-{round_no}"
            )
            await _insert_pending(
                db, tx_ba, BOB_ID, ALICE_ID, AMOUNT, f"test-bidir-ba-{round_no}"
            )
            tx_ids.extend((tx_ab, tx_ba))

            settings_ab = make_settings(instance_id=f"bidir-ab-{round_no}")
            settings_ba = make_settings(instance_id=f"bidir-ba-{round_no}")
            token_ab = await _claim(worker_db, settings_ab, tx_ab)
            token_ba = await _claim(worker_db, settings_ba, tx_ba)
            assert token_ab == 1
            assert token_ba == 1

            barrier = asyncio.Barrier(2)

            async def commit(
                tx_id: UUID, token: int, worker_settings, *, _barrier=barrier
            ) -> str:
                await _barrier.wait()
                return await asyncio.wait_for(
                    _commit_ledger(worker_db, worker_settings, tx_id, token),
                    timeout=5,
                )

            results = await asyncio.gather(
                commit(tx_ab, token_ab, settings_ab),
                commit(tx_ba, token_ba, settings_ba),
                return_exceptions=True,
            )
            errors = [result for result in results if isinstance(result, BaseException)]
            assert errors == [], f"concurrent commit raised: {errors!r}"
            assert sorted(results) == ["completed", "completed"]

        # Exactly one balanced ledger pair per transfer.
        for tx_id in tx_ids:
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
                """
                SELECT count(*) AS n FROM (
                  SELECT transaction_id FROM ledger_entries
                  WHERE transaction_id = ANY(%s)
                  GROUP BY transaction_id HAVING count(*) <> 2
                ) AS bad
                """,
                (tx_ids,),
            )
            == 0
        )

        # Valid final state and audit trail.
        assert (
            await _scalar(
                db,
                """
                SELECT count(*) AS n FROM transactions
                WHERE id = ANY(%s) AND status <> 'COMPLETED'
                """,
                (tx_ids,),
            )
            == 0
        )
        assert (
            await _scalar(
                db,
                """
                SELECT count(*) AS n FROM transaction_events
                WHERE transaction_id = ANY(%s) AND to_status = 'COMPLETED'
                """,
                (tx_ids,),
            )
            == len(tx_ids)
        )
        assert (
            await _scalar(
                db,
                """
                SELECT count(*) AS n FROM outbox_events
                WHERE aggregate_id = ANY(%s) AND event_type = 'payment.completed'
                """,
                (tx_ids,),
            )
            == len(tx_ids)
        )

        # No negative customer balance, exact net-zero round trip, and
        # all five invariant views empty.
        assert (
            await _scalar(
                db,
                "SELECT count(*) AS n FROM accounts WHERE allow_negative = false AND balance_minor < 0",
            )
            == 0
        )
        assert await _scalar(db, "SELECT sum(balance_minor) AS n FROM accounts") == 0
        assert await _scalar(db, "SELECT count(*) AS n FROM v_account_balance_mismatch") == 0
        assert await _scalar(db, "SELECT count(*) AS n FROM v_ledger_orphans") == 0
        assert await _scalar(db, "SELECT count(*) AS n FROM v_stuck_transactions") == 0

        # Alice and Bob each started with 10M; every pair moves the same
        # amount in both directions, so both end at 10M.
        assert (
            await _scalar(
                db, "SELECT balance_minor AS n FROM accounts WHERE id = %s", (ALICE_ID,)
            )
            == SEED_AMOUNT
        )
        assert (
            await _scalar(
                db, "SELECT balance_minor AS n FROM accounts WHERE id = %s", (BOB_ID,)
            )
            == SEED_AMOUNT
        )
    finally:
        await worker_db.close()
