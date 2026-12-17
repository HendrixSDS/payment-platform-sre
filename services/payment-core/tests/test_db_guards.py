"""Database-level guards from 001_init.sql, exercised directly.

The ledger is append-only, illegal status transitions are rejected by
``transactions_guard``, and a transaction can only be marked COMPLETED
(when committed) with a balanced DEBIT/CREDIT pair.
"""

from __future__ import annotations

import os
import time
from uuid import UUID

import psycopg
import pytest
from conftest import ALICE_ID, MERCHANT_ID, make_settings

from app.common.db import Database

_AMOUNT = 50_000


async def _insert_completed_tx(db: Database, tx_id: UUID, key: str) -> None:
    """Insert a COMPLETED tx with its balanced ledger in one transaction."""
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency,
              status, finished_at
            ) VALUES (%s, 'test-client', %s, %s, %s, %s, %s, 'VND', 'COMPLETED', now())
            """,
            (tx_id, key, "c" * 64, ALICE_ID, MERCHANT_ID, _AMOUNT),
        )
        await conn.execute(
            """
            INSERT INTO ledger_entries
              (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
            VALUES (%s, 'DEBIT', %s, 'VND', %s, %s),
                   (%s, 'CREDIT', %s, 'VND', %s, %s)
            """,
            (
                tx_id, ALICE_ID, _AMOUNT, SEED_BALANCE_AFTER_DEBIT,
                tx_id, MERCHANT_ID, _AMOUNT, _AMOUNT,
            ),
        )
        # Keep the balance cache consistent with the ledger entry written
        # above; otherwise the fixture itself violates invariant #1 and
        # could hide a broken invariant view.
        await conn.execute(
            "UPDATE accounts SET balance_minor = balance_minor - %s WHERE id = %s",
            (_AMOUNT, ALICE_ID),
        )
        await conn.execute(
            "UPDATE accounts SET balance_minor = balance_minor + %s WHERE id = %s",
            (_AMOUNT, MERCHANT_ID),
        )


SEED_BALANCE_AFTER_DEBIT = 10_000_000 - _AMOUNT


async def test_transaction_sets_lock_timeout():
    """A blocked lock wait must abort, so heartbeats can keep running."""
    database = Database(make_settings(db_lock_timeout_ms=1234))
    await database.connect()
    try:
        async with database.transaction(actor="test-lock-timeout") as conn:
            cursor = await conn.execute("SELECT current_setting('lock_timeout') AS v")
            assert (await cursor.fetchone())["v"] == "1234ms"
    finally:
        await database.close()


async def test_lock_timeout_aborts_a_conflicting_lock(db: Database):
    """A real row-lock wait raises instead of hanging the worker."""
    contender = Database(make_settings(db_lock_timeout_ms=100))
    await contender.connect()
    try:
        async with db.transaction(actor="test-lock-holder") as holder:
            await holder.execute(
                "SELECT id FROM accounts WHERE id = %s FOR UPDATE", (ALICE_ID,)
            )
            with pytest.raises(psycopg.errors.LockNotAvailable):
                async with contender.transaction(actor="test-lock-contender") as conn:
                    await conn.execute(
                        "SELECT id FROM accounts WHERE id = %s FOR UPDATE", (ALICE_ID,)
                    )
    finally:
        await contender.close()


async def _scalar(db: Database, sql: str, params: tuple = ()) -> object:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(sql, params)
        row = await cursor.fetchone()
        return row["n"] if row is not None else None


async def test_ledger_entries_are_append_only(db: Database):
    tx_id = UUID("00000000-0000-0000-0000-0000000000d1")
    await _insert_completed_tx(db, tx_id, "test-guards-0001")

    for sql in (
        "UPDATE ledger_entries SET amount_minor = 1 WHERE transaction_id = %s",
        "DELETE FROM ledger_entries WHERE transaction_id = %s",
        "TRUNCATE ledger_entries",
    ):
        with pytest.raises(psycopg.Error) as excinfo:
            async with db.transaction(actor="test-guards") as conn:
                await conn.execute(sql, (tx_id,) if "%s" in sql else ())
        assert "append-only" in str(excinfo.value)

    # The blocked mutations changed nothing.
    assert await _scalar(
        db, "SELECT count(*) AS n FROM ledger_entries WHERE transaction_id = %s", (tx_id,)
    ) == 2


async def test_completed_to_processing_transition_is_rejected(db: Database):
    tx_id = UUID("00000000-0000-0000-0000-0000000000d2")
    await _insert_completed_tx(db, tx_id, "test-guards-0002")

    with pytest.raises(psycopg.Error) as excinfo:
        async with db.transaction(actor="test-guards") as conn:
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'PROCESSING', lease_owner = 'x',
                    lease_expires_at = now() + interval '30 seconds'
                WHERE id = %s
                """,
                (tx_id,),
            )
    assert "illegal status transition" in str(excinfo.value)
    assert await _scalar(db, "SELECT count(*) AS n FROM transactions WHERE id = %s AND status = 'COMPLETED'", (tx_id,)) == 1


async def test_completed_without_ledger_is_rejected_at_commit(db: Database):
    tx_id = UUID("00000000-0000-0000-0000-0000000000d3")
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-client', 'test-guards-0003', %s, %s, %s, %s, 'VND')
            """,
            (tx_id, "d" * 64, ALICE_ID, MERCHANT_ID, _AMOUNT),
        )

    # Claim it, then try to complete without any ledger entries: the
    # deferred constraint trigger fires at COMMIT and rejects the tx.
    async with db.transaction(actor="test-guards") as conn:
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'PROCESSING', lease_owner = 'test-worker',
                lease_expires_at = now() + interval '30 seconds',
                fencing_token = fencing_token + 1
            WHERE id = %s
            """,
            (tx_id,),
        )

    with pytest.raises(psycopg.Error) as excinfo:
        async with db.transaction(actor="test-guards") as conn:
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'COMPLETED', lease_owner = NULL,
                    lease_expires_at = NULL, finished_at = now()
                WHERE id = %s
                """,
                (tx_id,),
            )
    assert "without valid balanced ledger entries" in str(excinfo.value)
    assert await _scalar(db, "SELECT count(*) AS n FROM transactions WHERE id = %s AND status = 'PROCESSING'", (tx_id,)) == 1


# ---------------------------------------------------------------------------
# AUD-P1-15 -- the COMPLETED/ledger guard must also cover direct INSERTs
# ---------------------------------------------------------------------------


async def test_completed_insert_without_ledger_is_rejected_at_commit(db: Database):
    """A direct INSERT with status=COMPLETED must not bypass the guard."""
    tx_id = UUID("00000000-0000-0000-0000-0000000000d4")

    with pytest.raises(psycopg.Error) as excinfo:
        async with db.transaction(actor="test-guards") as conn:
            await conn.execute(
                """
                INSERT INTO transactions (
                  id, client_id, idempotency_key, request_hash,
                  source_account_id, destination_account_id, amount_minor, currency,
                  status, finished_at
                ) VALUES (%s, 'test-client', %s, %s, %s, %s, %s, 'VND',
                          'COMPLETED', now())
                """,
                (tx_id, "test-guards-0004", "e" * 64, ALICE_ID, MERCHANT_ID, _AMOUNT),
            )
    assert "without valid balanced ledger entries" in str(excinfo.value)
    assert (
        await _scalar(db, "SELECT count(*) AS n FROM transactions WHERE id = %s", (tx_id,))
        == 0
    )


# ---------------------------------------------------------------------------
# AUD-P1-21 -- transaction_events must be append-only against TRUNCATE too
# ---------------------------------------------------------------------------


async def test_transaction_events_cannot_be_truncated(db: Database):
    tx_id = UUID("00000000-0000-0000-0000-0000000000d5")
    await _insert_completed_tx(db, tx_id, "test-guards-0005")

    with pytest.raises(psycopg.Error) as excinfo:
        async with db.transaction(actor="test-guards") as conn:
            await conn.execute("TRUNCATE transaction_events")
    assert "append-only" in str(excinfo.value)
    assert (
        await _scalar(
            db,
            "SELECT count(*) AS n FROM transaction_events WHERE transaction_id = %s",
            (tx_id,),
        )
        >= 1
    )


async def test_transaction_events_cannot_be_updated_or_deleted(db: Database):
    tx_id = UUID("00000000-0000-0000-0000-0000000000d6")
    await _insert_completed_tx(db, tx_id, "test-guards-0006")

    for sql in (
        "UPDATE transaction_events SET actor = 'tampered' WHERE transaction_id = %s",
        "DELETE FROM transaction_events WHERE transaction_id = %s",
    ):
        with pytest.raises(psycopg.Error) as excinfo:
            async with db.transaction(actor="test-guards") as conn:
                await conn.execute(sql, (tx_id,))
        assert "append-only" in str(excinfo.value)


# ---------------------------------------------------------------------------
# AUD-P2-10 -- provider evidence is immutable once the tx is terminal
# ---------------------------------------------------------------------------


async def test_provider_attempt_is_immutable_after_terminal(db: Database):
    tx_id = UUID("00000000-0000-0000-0000-0000000000d7")
    await _insert_completed_tx(db, tx_id, "test-guards-0007")
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO provider_attempts
              (transaction_id, fencing_token, provider_request_id, status)
            VALUES (%s, 1, %s, 'SUCCEEDED')
            """,
            (tx_id, str(tx_id)),
        )

    for sql in (
        "UPDATE provider_attempts SET status = 'DECLINED' WHERE transaction_id = %s",
        "DELETE FROM provider_attempts WHERE transaction_id = %s",
    ):
        with pytest.raises(psycopg.Error) as excinfo:
            async with db.transaction(actor="test-guards") as conn:
                await conn.execute(sql, (tx_id,))
        assert "already COMPLETED" in str(excinfo.value)

    assert (
        await _scalar(
            db,
            "SELECT count(*) AS n FROM provider_attempts WHERE transaction_id = %s",
            (tx_id,),
        )
        == 1
    )


async def test_provider_attempt_can_still_change_before_terminal(db: Database):
    """The guard must not freeze evidence while the outcome is open."""
    tx_id = UUID("00000000-0000-0000-0000-0000000000d8")
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            """
            INSERT INTO transactions (
              id, client_id, idempotency_key, request_hash,
              source_account_id, destination_account_id, amount_minor, currency
            ) VALUES (%s, 'test-client', %s, %s, %s, %s, %s, 'VND')
            """,
            (tx_id, "test-guards-0008", "f" * 64, ALICE_ID, MERCHANT_ID, _AMOUNT),
        )
        await conn.execute(
            """
            INSERT INTO provider_attempts
              (transaction_id, fencing_token, provider_request_id, status)
            VALUES (%s, 1, %s, 'SENT')
            """,
            (tx_id, str(tx_id)),
        )

    async with db.transaction(actor="test-guards") as conn:
        await conn.execute(
            "UPDATE provider_attempts SET status = 'TIMEOUT' WHERE transaction_id = %s",
            (tx_id,),
        )
    assert (
        await _scalar(
            db,
            "SELECT status AS n FROM provider_attempts WHERE transaction_id = %s",
            (tx_id,),
        )
        == "TIMEOUT"
    )


# ---------------------------------------------------------------------------
# AUD-P2-06 -- startup must prove connectivity, not return an empty pool
# ---------------------------------------------------------------------------


async def test_connect_fails_fast_when_database_is_unreachable():
    """A dead database must fail at connect(), not 30s later on query #1."""
    settings = make_settings(
        database_url="postgresql://payment:payment@127.0.0.1:1/payment_none",
        db_connect_timeout=1.0,
        db_pool_min_size=1,
        db_pool_max_size=1,
    )
    database = Database(settings)

    started = time.monotonic()
    with pytest.raises((RuntimeError, psycopg.Error, TimeoutError)):
        await database.connect()
    elapsed = time.monotonic() - started

    # The old behaviour returned a healthy-looking pool here and only
    # raised PoolTimeout (30s) on the first query.
    assert elapsed < 10.0, f"connect() took {elapsed:.1f}s; expected fail-fast"
    assert database.pool is None, "a failed connect() must not leave a pool behind"
    await database.close()  # idempotent no-op, must not raise


# ---------------------------------------------------------------------------
# AUD-P1-02 -- the harness must refuse to wipe a live database
# ---------------------------------------------------------------------------


def test_fixture_refuses_a_live_database():
    """A non-test DSN is rejected before any table is truncated."""
    from conftest import database_name, require_isolated_database

    assert database_name("postgresql://user:pw@host:5432/payment") == "payment"
    assert database_name("postgresql://user:pw@host:5432/payment_test?ssl=disable") == (
        "payment_test"
    )

    with pytest.raises(RuntimeError, match="refusing to run the test suite"):
        require_isolated_database("postgresql://payment:payment@host:5432/payment")

    # Test-like names pass without any environment override.
    require_isolated_database("postgresql://payment:payment@host:5432/payment_audit_test")

    # Explicit escape hatch for a deliberately disposable database.
    os.environ["PAYMENT_TESTS_ALLOW_DB"] = "payment"
    try:
        require_isolated_database("postgresql://payment:payment@host:5432/payment")
    finally:
        del os.environ["PAYMENT_TESTS_ALLOW_DB"]
    with pytest.raises(RuntimeError, match="refusing to run the test suite"):
        require_isolated_database("postgresql://payment:payment@host:5432/payment")
