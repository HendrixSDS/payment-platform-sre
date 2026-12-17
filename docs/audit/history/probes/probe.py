"""Phase 2 deep-probe harness (isolated DB payment_p2).

Run as: python /probes/probe.py <probe>
Each probe prints a JSON object with the observed evidence.
"""

from __future__ import annotations

import asyncio
import json
import sys
import uuid
from typing import Any
from uuid import UUID

import psycopg

from app.common.config import Settings
from app.common.db import Database
from app.common.mq import validate_payload
import app.dlq_handler as dlq
import app.reconciler as rec
import app.reaper as reaper
import app.sweeper as sweeper
import app.worker as worker

SYSTEM_ID = UUID("00000000-0000-0000-0000-00000000000f")
ALICE_ID = UUID("00000000-0000-0000-0000-0000000000a1")
BOB_ID = UUID("00000000-0000-0000-0000-0000000000a2")
MERCHANT_ID = UUID("00000000-0000-0000-0000-0000000000b1")
SEED_TX_ID = UUID("00000000-0000-0000-0000-0000000000ff")
H64 = "a" * 64


def settings(**over: Any) -> Settings:
    base = dict(
        database_url="postgresql://payment:payment@postgres:5432/payment_p2",
        rabbitmq_url="amqp://guest:guest@rabbitmq:5672/",
        instance_id="probe-1",
        db_pool_max_size=over.pop("db_pool_max_size", 20),
    )
    base.update(over)
    return Settings(_env_file=None, **base)


_SEED = [
    """INSERT INTO accounts (id, owner_ref, kind, currency, balance_minor, allow_negative) VALUES
      ('00000000-0000-0000-0000-00000000000f','funding','SYSTEM','VND',0,true),
      ('00000000-0000-0000-0000-0000000000a1','alice','CUSTOMER','VND',0,false),
      ('00000000-0000-0000-0000-0000000000a2','a2','CUSTOMER','VND',0,false),
      ('00000000-0000-0000-0000-0000000000b1','shop','MERCHANT','VND',0,false)""",
    """INSERT INTO transactions (id, client_id, idempotency_key, request_hash,
        source_account_id, destination_account_id, amount_minor, currency, status)
       VALUES ('00000000-0000-0000-0000-0000000000ff','seed-local','seed-funding-0000001',
        'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
        '00000000-0000-0000-0000-00000000000f','00000000-0000-0000-0000-0000000000a1',
        10000000,'VND','PENDING')""",
    """UPDATE transactions SET status='PROCESSING', lease_owner='test-seed',
        lease_expires_at=now()+interval '30 seconds', fencing_token=fencing_token+1,
        attempt_count=attempt_count+1 WHERE id='00000000-0000-0000-0000-0000000000ff'""",
    "UPDATE accounts SET balance_minor=balance_minor-10000000 WHERE id='00000000-0000-0000-0000-00000000000f'",
    "UPDATE accounts SET balance_minor=balance_minor+10000000 WHERE id='00000000-0000-0000-0000-0000000000a1'",
    """INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
       VALUES ('00000000-0000-0000-0000-0000000000ff','DEBIT','00000000-0000-0000-0000-00000000000f','VND',10000000,-10000000),
              ('00000000-0000-0000-0000-0000000000ff','CREDIT','00000000-0000-0000-0000-0000000000a1','VND',10000000,10000000)""",
    """UPDATE transactions SET status='COMPLETED', lease_owner=NULL, lease_expires_at=NULL,
        finished_at=now() WHERE id='00000000-0000-0000-0000-0000000000ff'""",
]


async def reset(db: Database) -> None:
    async with db.transaction(actor="probe-reset") as conn:
        await conn.execute("ALTER TABLE ledger_entries DISABLE TRIGGER trg_ledger_no_truncate")
        await conn.execute(
            "TRUNCATE ledger_entries, transaction_events, dead_letter_messages, "
            "provider_attempts, outbox_events, transactions CASCADE"
        )
        await conn.execute("ALTER TABLE ledger_entries ENABLE TRIGGER trg_ledger_no_truncate")
        await conn.execute("DELETE FROM accounts")
        for stmt in _SEED:
            await conn.execute(stmt)


async def create_tx(
    db: Database, src: UUID, dst: UUID, amount: int, key: str, *, client: str = "probe"
) -> UUID:
    async with db.transaction(actor="probe-setup") as conn:
        cur = await conn.execute(
            """INSERT INTO transactions (client_id, idempotency_key, request_hash,
                 source_account_id, destination_account_id, amount_minor, currency)
               VALUES (%s,%s,%s,%s,%s,%s,'VND') RETURNING id""",
            (client, f"probe-{key}", H64, src, dst, amount),
        )
        return (await cur.fetchone())["id"]


async def scalar(db: Database, sql: str, params: tuple = ()) -> Any:
    async with db.transaction(actor="probe-read") as conn:
        cur = await conn.execute(sql, params)
        row = await cur.fetchone()
        return None if row is None else next(iter(row.values()))


async def all_rows(db: Database, sql: str, params: tuple = ()) -> list[dict]:
    async with db.transaction(actor="probe-read") as conn:
        cur = await conn.execute(sql, params)
        return list(await cur.fetchall())


class FakeExchange:
    def __init__(self) -> None:
        self.published: list[dict] = []

    async def publish(self, message, routing_key=None, mandatory=False) -> None:
        self.published.append(
            {
                "routing_key": routing_key,
                "message_id": getattr(message, "message_id", None),
                "headers": dict(getattr(message, "headers", {}) or {}),
                "body": bytes(getattr(message, "body", b"")),
            }
        )


class FakeChannel:
    def __init__(self) -> None:
        self.default_exchange = FakeExchange()

    async def get_exchange(self, name: str) -> FakeExchange:
        return self.default_exchange

    async def set_qos(self, **kwargs) -> None:
        return None


class FakeMessage:
    def __init__(self, body: bytes, headers=None, message_id=None, delivery_count=1):
        self.body = body
        self.headers = headers or {}
        self.message_id = message_id
        self.delivery_count = delivery_count
        self.content_type = "application/json"
        self.acked = False
        self.rejected = False
        self.nacked = False
        self.requeue = None

    async def ack(self) -> None:
        self.acked = True

    async def reject(self, requeue: bool = False) -> None:
        self.rejected = True
        self.requeue = requeue

    async def nack(self, requeue: bool = False) -> None:
        self.nacked = True
        self.requeue = requeue


def body_for(tx_id: UUID) -> bytes:
    return json.dumps({"transaction_id": str(tx_id), "v": 1}).encode()


# --------------------------------------------------------------------------
# 2.1 deadlock / lock ordering
# --------------------------------------------------------------------------
async def probe_deadlock() -> dict:
    s = settings(db_pool_max_size=24)
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        n = 40
        amount = 1000
        txs: list[tuple[UUID, int]] = []
        for i in range(n):
            a = await create_tx(db, ALICE_ID, SYSTEM_ID, amount, f"dl-a2s-{i:03d}")
            b = await create_tx(db, SYSTEM_ID, ALICE_ID, amount, f"dl-s2a-{i:03d}")
            txs.append((a, 0))
            txs.append((b, 1))

        errors: list[str] = []
        lock_timeouts = 0

        async def run(tx_id: UUID) -> None:
            nonlocal lock_timeouts
            try:
                token = await worker._claim(db, s, tx_id)
                if token is None:
                    errors.append("claim_miss")
                    return
                outcome = await worker._commit_ledger(db, s, tx_id, token)
                if outcome != "completed":
                    errors.append(f"outcome={outcome}")
            except psycopg.errors.DeadlockDetected:
                errors.append("DeadlockDetected")
            except psycopg.errors.LockNotAvailable:
                lock_timeouts += 1
                errors.append("LockNotAvailable")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{type(exc).__name__}: {exc}")

        await asyncio.gather(*(run(t[0]) for t in txs))

        completed = await scalar(
            db, "SELECT count(*) FROM transactions WHERE id <> %s AND status='COMPLETED'", (SEED_TX_ID,)
        )
        pairs = await scalar(
            db,
            """SELECT count(*) FROM (SELECT transaction_id FROM ledger_entries
                 WHERE transaction_id <> %s GROUP BY transaction_id
                 HAVING count(*)=2 AND count(DISTINCT entry_type)=2) x""",
            (SEED_TX_ID,),
        )
        alice = await scalar(db, "SELECT balance_minor FROM accounts WHERE id=%s", (ALICE_ID,))
        total = await scalar(db, "SELECT sum(balance_minor) FROM accounts")
        mismatch = await scalar(db, "SELECT count(*) FROM v_account_balance_mismatch")
        orphans = await scalar(db, "SELECT count(*) FROM v_ledger_orphans")
        return {
            "probe": "deadlock",
            "concurrent_transfers": len(txs),
            "completed": completed,
            "balanced_pairs": pairs,
            "alice_balance": alice,
            "total_balance": total,
            "mismatch_rows": mismatch,
            "orphan_rows": orphans,
            "errors": errors[:10],
            "error_count": len(errors),
            "lock_timeouts": lock_timeouts,
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.1 fencing / zombie
# --------------------------------------------------------------------------
async def probe_fencing() -> dict:
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        tx_id = await create_tx(db, ALICE_ID, MERCHANT_ID, 1000, "fence-1")
        token_a = await worker._claim(db, s, tx_id)
        # freeze worker A: its heartbeat stops, the lease expires
        async with db.transaction(actor="probe") as conn:
            await conn.execute(
                "UPDATE transactions SET lease_expires_at=now()-interval '60 seconds' WHERE id=%s",
                (tx_id,),
            )
        token_b = await worker._claim(db, s, tx_id)
        out_b = await worker._commit_ledger(db, s, tx_id, token_b)
        # zombie A wakes up and tries to commit with its old token
        out_a = await worker._commit_ledger(db, s, tx_id, int(token_a))
        pairs = await scalar(
            db, "SELECT count(*) FROM ledger_entries WHERE transaction_id=%s", (tx_id,)
        )
        alice = await scalar(db, "SELECT balance_minor FROM accounts WHERE id=%s", (ALICE_ID,))
        merch = await scalar(db, "SELECT balance_minor FROM accounts WHERE id=%s", (MERCHANT_ID,))
        row = (await all_rows(db, "SELECT status, fencing_token FROM transactions WHERE id=%s", (tx_id,)))[0]
        return {
            "probe": "fencing",
            "token_a": int(token_a),
            "token_b": int(token_b),
            "worker_b_outcome": out_b,
            "zombie_a_outcome": out_a,
            "ledger_entries": pairs,
            "alice": alice,
            "merchant": merch,
            "final_status": row["status"],
            "final_token": int(row["fencing_token"]),
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.1 ACK/NACK matrix + commit ambiguity
# --------------------------------------------------------------------------
async def probe_ack() -> dict:
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        ch = FakeChannel()

        # a) normal success -> ACK, one ledger pair, one completed event
        tx1 = await create_tx(db, ALICE_ID, MERCHANT_ID, 500, "ack-1")
        m1 = FakeMessage(body_for(tx1), message_id=str(uuid.uuid4()))
        await worker.handle_message(db, s, ch, m1)
        a_pairs = await scalar(db, "SELECT count(*) FROM ledger_entries WHERE transaction_id=%s", (tx1,))
        a_events = await scalar(
            db, "SELECT count(*) FROM outbox_events WHERE aggregate_id=%s AND event_type='payment.completed'", (tx1,)
        )

        # b) duplicate delivery of a COMPLETED tx -> ACK, no new effects
        m1b = FakeMessage(body_for(tx1), message_id=str(uuid.uuid4()))
        await worker.handle_message(db, s, ch, m1b)
        b_pairs = await scalar(db, "SELECT count(*) FROM ledger_entries WHERE transaction_id=%s", (tx1,))
        b_events = await scalar(
            db, "SELECT count(*) FROM outbox_events WHERE aggregate_id=%s AND event_type='payment.completed'", (tx1,)
        )

        # c) missing transaction -> reject(requeue=False)
        m2 = FakeMessage(body_for(uuid.uuid4()))
        await worker.handle_message(db, s, ch, m2)

        # d) malformed payload -> reject
        m3 = FakeMessage(b"{not json")
        await worker.handle_message(db, s, ch, m3)

        # e) oversized payload -> reject
        m4 = FakeMessage(b"x" * 70000)
        await worker.handle_message(db, s, ch, m4)

        # f) live lease held by someone else -> republish to retry + ACK
        tx2 = await create_tx(db, ALICE_ID, MERCHANT_ID, 600, "ack-2")
        await worker._claim(db, s, tx2)
        m5 = FakeMessage(body_for(tx2), headers={"x-retry-count": 0})
        await worker.handle_message(db, s, ch, m5)

        # g) retry budget exhausted -> reject (to DLX)
        m6 = FakeMessage(body_for(tx2), headers={"x-retry-count": 5})
        await worker.handle_message(db, s, ch, m6)

        # h) commit failure -> transient: republish to retry then ACK
        tx3 = await create_tx(db, ALICE_ID, MERCHANT_ID, 700, "ack-3")
        original = worker._commit_ledger

        async def boom(*args, **kwargs):
            raise RuntimeError("simulated commit failure")

        worker._commit_ledger = boom
        try:
            m7 = FakeMessage(body_for(tx3))
            await worker.handle_message(db, s, ch, m7)
        finally:
            worker._commit_ledger = original

        # i) republish failure -> NACK with requeue=True (never ACK)
        tx4 = await create_tx(db, ALICE_ID, MERCHANT_ID, 800, "ack-4")
        await worker._claim(db, s, tx4)  # live lease -> transient path

        class DeadChannel(FakeChannel):
            def __init__(self) -> None:
                self.default_exchange = DeadExchange()

            async def get_exchange(self, name):
                return self.default_exchange

        class DeadExchange(FakeExchange):
            async def publish(self, *a, **k):
                raise RuntimeError("broker down")

        m8 = FakeMessage(body_for(tx4))
        await worker.handle_message(db, s, DeadChannel(), m8)
        await worker.handle_message(db, s, DeadChannel(), m8)

        return {
            "probe": "ack",
            "success": {"acked": m1.acked, "pairs": a_pairs, "completed_events": a_events},
            "duplicate": {"acked": m1b.acked, "pairs": b_pairs, "completed_events": b_events},
            "missing_tx": {"rejected": m2.rejected, "requeue": m2.requeue},
            "malformed": {"rejected": m3.rejected, "requeue": m3.requeue},
            "oversized": {"rejected": m4.rejected, "requeue": m4.requeue},
            "lease_busy": {"acked": m5.acked, "nacked": m5.nacked, "requeue": m5.requeue},
            "retry_exhausted": {"rejected": m6.rejected, "requeue": m6.requeue},
            "commit_error": {"acked": m7.acked, "nacked": m7.nacked},
            "republish_fail": {"acked": m8.acked, "nacked": m8.nacked, "requeue": m8.requeue},
            "published_to_retry": [p["routing_key"] for p in ch.default_exchange.published],
            "tx2_status": await scalar(db, "SELECT status FROM transactions WHERE id=%s", (tx2,)),
            "tx3_status": await scalar(db, "SELECT status FROM transactions WHERE id=%s", (tx3,)),
            "tx4_status": await scalar(db, "SELECT status FROM transactions WHERE id=%s", (tx4,)),
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.1 destination unavailable -> no debit left behind
# --------------------------------------------------------------------------
async def probe_destination_unavailable() -> dict:
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        async with db.transaction(actor="probe") as conn:
            await conn.execute("UPDATE accounts SET status='FROZEN' WHERE id=%s", (MERCHANT_ID,))
        tx_id = await create_tx(db, ALICE_ID, MERCHANT_ID, 900, "dest-1")
        token = await worker._claim(db, s, tx_id)
        outcome = await worker._commit_ledger(db, s, tx_id, token)
        alice = await scalar(db, "SELECT balance_minor FROM accounts WHERE id=%s", (ALICE_ID,))
        entries = await scalar(db, "SELECT count(*) FROM ledger_entries WHERE transaction_id=%s", (tx_id,))
        row = (await all_rows(db, "SELECT status, failure_code FROM transactions WHERE id=%s", (tx_id,)))[0]
        return {
            "probe": "destination_unavailable",
            "outcome": outcome,
            "alice_balance": alice,
            "ledger_entries": entries,
            "status": row["status"],
            "failure_code": row["failure_code"],
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.2 sweeper partial batch failure (100 rows, #41 fails)
# --------------------------------------------------------------------------
async def probe_sweeper() -> dict:
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        ids = []
        async with db.transaction(actor="probe-setup") as conn:
            for i in range(100):
                cur = await conn.execute(
                    """INSERT INTO transactions (client_id, idempotency_key, request_hash,
                         source_account_id, destination_account_id, amount_minor, currency)
                       VALUES ('probe',%s,%s,%s,%s,1,'VND') RETURNING id""",
                    (f"probe-sw-{i:03d}", H64, ALICE_ID, MERCHANT_ID),
                )
                tx = (await cur.fetchone())["id"]
                cur = await conn.execute(
                    """INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
                       VALUES (%s,'payment.requested','payment.process',%s) RETURNING id""",
                    (tx, json.dumps({"transaction_id": str(tx), "v": 1})),
                )
                ids.append((await cur.fetchone())["id"])

        class FlakyExchange(FakeExchange):
            def __init__(self, fail_on: int) -> None:
                super().__init__()
                self.fail_on = fail_on
                self.calls = 0

            async def publish(self, message, routing_key=None, mandatory=False) -> None:
                self.calls += 1
                if self.calls == self.fail_on:
                    raise RuntimeError(f"injected failure on publish #{self.calls}")
                await super().publish(message, routing_key, mandatory)

        class FlakyChannel(FakeChannel):
            def __init__(self, fail_on: int) -> None:
                self.default_exchange = FlakyExchange(fail_on)

            async def get_exchange(self, name):
                return self.default_exchange

        ch = FlakyChannel(41)
        processed = await sweeper.publish_batch(db, ch, s)
        stats = (
            await all_rows(
                db,
                """SELECT count(*) FILTER (WHERE published_at IS NOT NULL) AS published,
                          count(*) FILTER (WHERE published_at IS NULL) AS unpublished,
                          count(*) FILTER (WHERE last_error IS NOT NULL) AS failures,
                          max(publish_attempts) AS max_attempts
                   FROM outbox_events""",
            )
        )[0]
        failed = await all_rows(
            db,
            "SELECT publish_attempts, last_error, next_attempt_at > now() AS backed_off FROM outbox_events WHERE published_at IS NULL",
        )
        return {
            "probe": "sweeper",
            "rows_selected": processed,
            "broker_confirm_attempts": ch.default_exchange.calls,
            **stats,
            "failed_rows": failed,
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.3 DLQ redelivery after crash between INSERT and ACK
# --------------------------------------------------------------------------
async def probe_dlq() -> dict:
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        tx_id = await create_tx(db, ALICE_ID, MERCHANT_ID, 100, "dlq-1")
        stop = asyncio.Event()
        msg_id = str(uuid.uuid4())
        msg = FakeMessage(
            body_for(tx_id),
            headers={"x-death": [{"reason": "rejected", "count": 1}], "x-correlation-id": "corr-1"},
            message_id=msg_id,
        )
        await dlq._handle_message(db, s, msg, stop)
        first = (await all_rows(db, "SELECT count(*) AS n FROM dead_letter_messages"))[0]["n"]
        status1 = await scalar(db, "SELECT status FROM transactions WHERE id=%s", (tx_id,))
        # broker redelivers the very same message (crash between INSERT and ACK)
        msg2 = FakeMessage(
            body_for(tx_id),
            headers={"x-death": [{"reason": "rejected", "count": 1}], "x-correlation-id": "corr-1"},
            message_id=msg_id,
        )
        await dlq._handle_message(db, s, msg2, stop)
        second = (await all_rows(db, "SELECT count(*) AS n FROM dead_letter_messages"))[0]["n"]
        status2 = await scalar(db, "SELECT status FROM transactions WHERE id=%s", (tx_id,))
        rows = await all_rows(
            db,
            "SELECT message_id, transaction_id::text AS tx, reason, status FROM dead_letter_messages ORDER BY id",
        )
        return {
            "probe": "dlq_redelivery",
            "after_first_delivery": first,
            "after_redelivery": second,
            "tx_status_after_first": status1,
            "tx_status_after_second": status2,
            "rows": rows,
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.3 payload validation (raw bytes before JSON parsing)
# --------------------------------------------------------------------------
async def probe_payloads() -> dict:
    good = json.dumps({"transaction_id": str(uuid.uuid4()), "v": 1}).encode()
    cases: list[tuple[str, bytes]] = [
        ("oversized", b"x" * 65537),
        ("non_utf8", b'{"transaction_id":"\xff\xfe"}'),
        ("invalid_json", b"{oops"),
        ("missing_transaction_id", b'{"v":1}'),
        ("missing_v", json.dumps({"transaction_id": str(uuid.uuid4())}).encode()),
        ("wrong_type_tx", json.dumps({"transaction_id": 5, "v": 1}).encode()),
        ("wrong_type_v", json.dumps({"transaction_id": str(uuid.uuid4()), "v": "1"}).encode()),
        ("wrong_version", json.dumps({"transaction_id": str(uuid.uuid4()), "v": 2}).encode()),
        ("extra_property", json.dumps({"transaction_id": str(uuid.uuid4()), "v": 1, "x": 1}).encode()),
        ("top_level_array", b"[]"),
        ("too_many_metadata", json.dumps({"transaction_id": str(uuid.uuid4()), "v": 1, "metadata": {str(i): i for i in range(21)}}).encode()),
        ("deep_nesting", b'{"transaction_id":"' + str(uuid.uuid4()).encode() + b'","v":1,"metadata":' + b"[" * 5000 + b"]" * 5000 + b"}"),
        ("deep_nesting_20k", b'{"transaction_id":"' + str(uuid.uuid4()).encode() + b'","v":1,"x":' + b"[" * 20000 + b"]" * 20000 + b"}"),
        ("good", good),
    ]
    out = {}
    for name, body in cases:
        try:
            validate_payload(body)
            out[name] = "accepted"
        except Exception as exc:  # noqa: BLE001
            out[name] = f"{type(exc).__name__}"
    return {"probe": "payloads", "results": out}


# --------------------------------------------------------------------------
# 2.4 reconciler: provider charged, internal funds now insufficient
# --------------------------------------------------------------------------
async def probe_reconcile_funds() -> dict:
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        tx_id = await create_tx(db, ALICE_ID, MERCHANT_ID, 9_000_000, "rec-funds")
        token = await worker._claim(db, s, tx_id)
        await worker._provider_timeout_path(db, s, tx_id, token)
        # meanwhile alice spends most of her balance on another payment
        tx2 = await create_tx(db, ALICE_ID, SYSTEM_ID, 5_000_000, "rec-drain")
        t2 = await worker._claim(db, s, tx2)
        await worker._commit_ledger(db, s, tx2, t2)
        alice = await scalar(db, "SELECT balance_minor FROM accounts WHERE id=%s", (ALICE_ID,))
        attempts_before = await all_rows(
            db, "SELECT status FROM provider_attempts WHERE transaction_id=%s", (tx_id,)
        )
        outcome = await rec.reconcile_one(db, "probe", tx_id)
        row = (await all_rows(
            db, "SELECT status, failure_code FROM transactions WHERE id=%s", (tx_id,)
        ))[0]
        entries = await scalar(db, "SELECT count(*) FROM ledger_entries WHERE transaction_id=%s", (tx_id,))
        # does any invariant view see this?
        mismatch = await scalar(db, "SELECT count(*) FROM v_account_balance_mismatch")
        orphans = await scalar(db, "SELECT count(*) FROM v_ledger_orphans")
        return {
            "probe": "reconcile_funds",
            "alice_before_reconcile": alice,
            "provider_attempts": attempts_before,
            "reconcile_outcome": outcome,
            "final_status": row["status"],
            "failure_code": row["failure_code"],
            "ledger_entries": entries,
            "mismatch_rows": mismatch,
            "orphan_rows": orphans,
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.4 reconciler: UNKNOWN with no evidence
# --------------------------------------------------------------------------
async def probe_reconcile_no_evidence() -> dict:
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        tx_id = await create_tx(db, ALICE_ID, MERCHANT_ID, 1000, "rec-noev")
        token = await worker._claim(db, s, tx_id)
        async with db.transaction(actor="probe") as conn:
            await conn.execute(
                "UPDATE transactions SET status='UNKNOWN', lease_owner=NULL, lease_expires_at=NULL WHERE id=%s",
                (tx_id,),
            )
        outcome = await rec.reconcile_one(db, "probe", tx_id)
        row = (await all_rows(db, "SELECT status FROM transactions WHERE id=%s", (tx_id,)))[0]
        events = await scalar(
            db, "SELECT count(*) FROM outbox_events WHERE aggregate_id=%s AND event_type='payment.requested'", (tx_id,)
        )
        return {
            "probe": "reconcile_no_evidence",
            "reconcile_outcome": outcome,
            "final_status": row["status"],
            "requested_events": events,
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.4 reaper: no duplicate flood
# --------------------------------------------------------------------------
async def probe_reaper() -> dict:
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        tx_id = await create_tx(db, ALICE_ID, MERCHANT_ID, 1000, "reap-1")
        async with db.transaction(actor="probe") as conn:
            await conn.execute(
                """UPDATE transactions
                   SET status='PROCESSING', lease_owner='dead-worker',
                       lease_expires_at=now()-interval '60 seconds'
                   WHERE id=%s""",
                (tx_id,),
            )
        n1 = await reaper.reap_once(db, "probe")
        n2 = await reaper.reap_once(db, "probe")
        n3 = await reaper.reap_once(db, "probe")
        total = await scalar(
            db, "SELECT count(*) FROM outbox_events WHERE aggregate_id=%s", (tx_id,)
        )
        return {"probe": "reaper", "cycle1": n1, "cycle2": n2, "cycle3": n3, "events_for_tx": total}
    finally:
        await db.close()


# --------------------------------------------------------------------------
# 2.1 retry header parsing
# --------------------------------------------------------------------------
async def probe_retry_headers() -> dict:
    cases = {
        "missing": {},
        "int": {"x-retry-count": 3},
        "str": {"x-retry-count": "3"},
        "bytes": {"x-retry-count": b"4"},
        "negative": {"x-retry-count": "-2"},
        "garbage": {"x-retry-count": "abc"},
        "none": {"x-retry-count": None},
        "huge": {"x-retry-count": "9" * 100},
        "float_str": {"x-retry-count": "3.7"},
    }
    out = {}
    for name, headers in cases.items():
        m = FakeMessage(b"{}", headers=headers)
        try:
            out[name] = worker._retry_count(m)
        except Exception as exc:  # noqa: BLE001
            out[name] = f"{type(exc).__name__}"
    return {"probe": "retry_headers", "results": out}


async def probe_poison() -> dict:
    """A ~40KB JSON nested 20000 deep: does the worker's gate reject it?"""
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        body = (
            b'{"transaction_id":"' + str(uuid.uuid4()).encode()
            + b'","v":1,"x":' + b"[" * 20000 + b"]" * 20000 + b"}"
        )
        msg = FakeMessage(body)
        exc_name = None
        try:
            await worker._handle_message(db, s, FakeChannel(), msg)
        except BaseException as exc:  # noqa: BLE001
            exc_name = type(exc).__name__
        return {
            "probe": "poison",
            "payload_bytes": len(body),
            "exception": exc_name,
            "acked": msg.acked,
            "rejected": msg.rejected,
            "nacked": msg.nacked,
            "stays_unacked": not (msg.acked or msg.rejected or msg.nacked),
        }
    finally:
        await db.close()


async def probe_sweeper_ambiguity() -> dict:
    """Broker confirmed, DB mark lost: republish must reuse the message_id."""
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        async with db.transaction(actor="probe-setup") as conn:
            cur = await conn.execute(
                """INSERT INTO transactions (client_id, idempotency_key, request_hash,
                     source_account_id, destination_account_id, amount_minor, currency)
                   VALUES ('probe','probe-amb-1',%s,%s,%s,1,'VND') RETURNING id""",
                (H64, ALICE_ID, MERCHANT_ID),
            )
            tx = (await cur.fetchone())["id"]
            cur = await conn.execute(
                """INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
                   VALUES (%s,'payment.requested','payment.process',%s) RETURNING id""",
                (tx, json.dumps({"transaction_id": str(tx), "v": 1})),
            )
            outbox_id = (await cur.fetchone())["id"]

        class AmbiguousExchange(FakeExchange):
            async def publish(self, message, routing_key=None, mandatory=False) -> None:
                await super().publish(message, routing_key, mandatory)
                # broker took the message, then the client "crashed"
                raise RuntimeError("connection lost after broker confirm")

        class AmbiguousChannel(FakeChannel):
            def __init__(self) -> None:
                self.default_exchange = AmbiguousExchange()

            async def get_exchange(self, name):
                return self.default_exchange

        ch1 = AmbiguousChannel()
        await sweeper.publish_batch(db, ch1, s)
        after_first = (
            await all_rows(
                db,
                "SELECT published_at IS NULL AS unpublished, publish_attempts, last_error "
                "FROM outbox_events WHERE id=%s",
                (outbox_id,),
            )
        )[0]
        async with db.transaction(actor="probe") as conn:
            await conn.execute(
                "UPDATE outbox_events SET next_attempt_at=now() WHERE id=%s", (outbox_id,)
            )
        ch2 = FakeChannel()
        await sweeper.publish_batch(db, ch2, s)
        after_retry = (
            await all_rows(
                db, "SELECT published_at IS NOT NULL AS published FROM outbox_events WHERE id=%s", (outbox_id,)
            )
        )[0]
        ids = [p["message_id"] for p in ch1.default_exchange.published + ch2.default_exchange.published]
        return {
            "probe": "sweeper_ambiguity",
            "first_attempt_unpublished": after_first["unpublished"],
            "first_attempt_attempts": after_first["publish_attempts"],
            "first_attempt_error": after_first["last_error"],
            "retry_published": after_retry["published"],
            "published_message_ids": ids,
            "same_id_reused": len(set(ids)) == 1 and ids[0] == str(outbox_id),
        }
    finally:
        await db.close()


async def probe_sweeper_concurrent() -> dict:
    """Two sweepers, one row set: no row may be published twice."""
    s = settings()
    db = Database(s)
    await db.connect()
    try:
        await reset(db)
        async with db.transaction(actor="probe-setup") as conn:
            for i in range(30):
                cur = await conn.execute(
                    """INSERT INTO transactions (client_id, idempotency_key, request_hash,
                         source_account_id, destination_account_id, amount_minor, currency)
                       VALUES ('probe',%s,%s,%s,%s,1,'VND') RETURNING id""",
                    (f"probe-conc-{i:03d}", H64, ALICE_ID, MERCHANT_ID),
                )
                tx = (await cur.fetchone())["id"]
                await conn.execute(
                    """INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
                       VALUES (%s,'payment.requested','payment.process',%s)""",
                    (tx, json.dumps({"transaction_id": str(tx), "v": 1})),
                )

        class SlowExchange(FakeExchange):
            async def publish(self, message, routing_key=None, mandatory=False) -> None:
                await asyncio.sleep(0.005)
                await super().publish(message, routing_key, mandatory)

        class SlowChannel(FakeChannel):
            def __init__(self) -> None:
                self.default_exchange = SlowExchange()

            async def get_exchange(self, name):
                return self.default_exchange

        ch1, ch2 = SlowChannel(), SlowChannel()

        async def second() -> int:
            await asyncio.sleep(0.01)
            return await sweeper.publish_batch(db, ch2, s)

        counts = await asyncio.gather(
            sweeper.publish_batch(db, ch1, s),
            second(),
        )
        ids1 = [p["message_id"] for p in ch1.default_exchange.published]
        ids2 = [p["message_id"] for p in ch2.default_exchange.published]
        published = await scalar(
            db, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL"
        )
        return {
            "probe": "sweeper_concurrent",
            "batch1_selected": counts[0],
            "batch2_selected": counts[1],
            "batch1_published": len(ids1),
            "batch2_published": len(ids2),
            "db_published_rows": published,
            "duplicates": sorted({x for x in ids1 + ids2 if (ids1 + ids2).count(x) > 1}),
        }
    finally:
        await db.close()


PROBES = {
    "deadlock": probe_deadlock,
    "fencing": probe_fencing,
    "ack": probe_ack,
    "destination": probe_destination_unavailable,
    "sweeper": probe_sweeper,
    "sweeper_ambiguity": probe_sweeper_ambiguity,
    "sweeper_concurrent": probe_sweeper_concurrent,
    "dlq": probe_dlq,
    "payloads": probe_payloads,
    "poison": probe_poison,
    "reconcile_funds": probe_reconcile_funds,
    "reconcile_no_evidence": probe_reconcile_no_evidence,
    "reaper": probe_reaper,
    "retry_headers": probe_retry_headers,
}


async def main() -> None:
    name = sys.argv[1]
    result = await PROBES[name]()
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    asyncio.run(main())
