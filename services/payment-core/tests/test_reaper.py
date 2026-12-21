"""Reaper SQL regression (closes the F-13 reaper coverage gap).

The reaper must re-emit ``payment.requested`` for an expired
PROCESSING lease and for a PENDING transaction older than five minutes,
exactly once per event window, with a contract-shaped payload.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

from conftest import ALICE_ID, MERCHANT_ID

from app.common.db import Database
from app.reaper import prune_published_outbox, reap_once

_TX_ID = UUID("00000000-0000-0000-0000-0000000000c1")


async def _insert(
    db: Database,
    *,
    status: str,
    lease_expires_at: datetime | None,
    updated_at: datetime | None,
    key: str,
) -> None:
    columns = (
        "id, client_id, idempotency_key, request_hash, "
        "source_account_id, destination_account_id, amount_minor, currency, status"
    )
    values: list[object] = [
        _TX_ID,
        "test-reaper",
        key,
        "c" * 64,
        ALICE_ID,
        MERCHANT_ID,
        1000,
        "VND",
        status,
    ]
    extra_columns = ""
    if lease_expires_at is not None:
        extra_columns += ", lease_owner, lease_expires_at"
        values.extend(["test-reaper-worker", lease_expires_at])
    if updated_at is not None:
        extra_columns += ", updated_at"
        values.append(updated_at)
    placeholders = ", ".join(["%s"] * len(values))
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            f"INSERT INTO transactions ({columns}{extra_columns}) "
            f"VALUES ({placeholders})",
            tuple(values),
        )


async def _scalar(db: Database, sql: str, params: tuple = ()) -> object:
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(sql, params)
        row = await cursor.fetchone()
        return None if row is None else next(iter(row.values()))


async def test_reaper_reemits_expired_processing_lease_once(db: Database):
    now = datetime.now(UTC)
    await _insert(
        db,
        status="PROCESSING",
        lease_expires_at=now - timedelta(seconds=20),
        updated_at=None,
        key="test-reaper-processing-01",
    )

    assert await reap_once(db, "test-reaper") == 1
    assert (
        await _scalar(
            db,
            "SELECT count(*) AS n FROM outbox_events "
            "WHERE aggregate_id = %s AND event_type = 'payment.requested'",
            (_TX_ID,),
        )
        == 1
    )
    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT payload FROM outbox_events WHERE aggregate_id = %s", (_TX_ID,)
        )
        payload = (await cursor.fetchone())["payload"]
    assert payload["transaction_id"] == str(_TX_ID)
    assert payload["v"] == 1
    assert payload["metadata"]["reason"] == "reaper"

    # An unpublished event already exists: no duplicate.
    assert await reap_once(db, "test-reaper") == 0

    # A recent publish suppresses re-emission for five minutes...
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            "UPDATE outbox_events SET published_at = now() WHERE aggregate_id = %s",
            (_TX_ID,),
        )
    assert await reap_once(db, "test-reaper") == 0

    # ...but an old publish does not.
    async with db.transaction(actor="test-setup") as conn:
        await conn.execute(
            "UPDATE outbox_events SET published_at = now() - interval '6 minutes' "
            "WHERE aggregate_id = %s",
            (_TX_ID,),
        )
    assert await reap_once(db, "test-reaper") == 1


async def test_reaper_reemits_old_pending_transaction(db: Database):
    now = datetime.now(UTC)
    await _insert(
        db,
        status="PENDING",
        lease_expires_at=None,
        updated_at=now - timedelta(minutes=6),
        key="test-reaper-pending-01",
    )

    assert await reap_once(db, "test-reaper") == 1
    assert (
        await _scalar(
            db,
            "SELECT count(*) AS n FROM outbox_events "
            "WHERE aggregate_id = %s AND event_type = 'payment.requested'",
            (_TX_ID,),
        )
        == 1
    )
    assert await reap_once(db, "test-reaper") == 0


async def test_reaper_prunes_only_old_published_outbox_rows(db: Database):
    now = datetime.now(UTC)
    await _insert(
        db,
        status="PENDING",
        lease_expires_at=None,
        updated_at=now,
        key="test-reaper-prune-01",
    )
    async with db.transaction(actor="test-setup") as conn:
        # 1 old published (should be pruned), 1 fresh published, 1 unpublished
        await conn.execute(
            """
            INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload, published_at)
            VALUES
              (%s, 'payment.requested', 'payment.process', '{"v":1}'::jsonb, now() - interval '10 days'),
              (%s, 'payment.requested', 'payment.process', '{"v":1}'::jsonb, now() - interval '1 day'),
              (%s, 'payment.requested', 'payment.process', '{"v":1}'::jsonb, NULL)
            """,
            (_TX_ID, _TX_ID, _TX_ID),
        )

    assert await prune_published_outbox(db, "test-reaper", retention_days=0) == 0
    assert await prune_published_outbox(db, "test-reaper", retention_days=7) == 1
    assert (
        await _scalar(
            db, "SELECT count(*) AS n FROM outbox_events WHERE aggregate_id = %s", (_TX_ID,)
        )
        == 2
    )
