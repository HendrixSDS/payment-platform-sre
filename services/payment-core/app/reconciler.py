"""Reconciler: resolves UNKNOWN transactions against the provider.

A worker parks a transaction in UNKNOWN when the (mock) provider call
times out — the money may or may not have moved. Every
``RECONCILER_INTERVAL_SECONDS`` (15s) this process scans UNKNOWN rows
(``FOR UPDATE SKIP LOCKED``, safe with several reconcilers), asks the
provider what happened to ``provider_request_id`` (= transaction id,
so the provider answers idempotently; in this lab the mock provider's
record is the latest ``provider_attempts`` row), and settles:

* provider answered **explicitly** ``SUCCEEDED`` -> write the ledger and
  mark COMPLETED;
* provider answered **explicitly** ``DECLINED`` -> mark FAILED with
  ``finished_at``;
* no provider attempt exists at all -> back to PENDING with a fresh
  ``payment.requested`` outbox event so a worker retries the charge
  under the same idempotency key;
* the attempt is ``SENT`` / ``TIMEOUT`` / ``ERROR`` -> **stay UNKNOWN**.
  These statuses are ambiguous: they record that a call was attempted,
  not what the provider decided. Settling on them would invent a
  financial outcome (AUD-P2-01). The row stays visible in
  ``v_stuck_transactions`` until provider evidence arrives;
* provider charged but the wallet can no longer fund it -> leave the
  row UNKNOWN (never FAILED: that would hide a real liability) and log
  an error for manual reconciliation.

Fairness (AUD-P2-03): candidates are ordered by ``updated_at`` and every
evaluation that leaves the row UNKNOWN refreshes ``updated_at``, so a
blocked row moves to the back of the queue instead of permanently
occupying the ``LIMIT 100`` window and starving newer rows.
"""

from __future__ import annotations

import asyncio
import logging
import signal
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from app.common.config import get_settings
from app.common.db import Database
from app.common.log_setup import configure_logging
from app.common.metrics import TRANSACTIONS_TOTAL, start_metrics, stop_metrics_task

logger = logging.getLogger(__name__)

_CANDIDATES_SQL = """
SELECT id FROM transactions
WHERE status = 'UNKNOWN'
ORDER BY updated_at
LIMIT 100
"""

# AUD-P2-02: only provider evidence written under the transaction's
# CURRENT fencing token may be used to settle it. A zombie worker from
# an older token can still write provider_attempts rows; those must not
# decide the outcome of a transaction that has since been re-claimed.
_LOCKED_SQL = """
SELECT t.id, t.source_account_id, t.destination_account_id,
       t.amount_minor, t.currency, t.fencing_token,
       pa.status AS attempt_status
FROM transactions t
LEFT JOIN LATERAL (
  SELECT status FROM provider_attempts
  WHERE transaction_id = t.id
    AND fencing_token = t.fencing_token
  ORDER BY id DESC
  LIMIT 1
) pa ON true
WHERE t.id = %s AND t.status = 'UNKNOWN'
FOR UPDATE OF t SKIP LOCKED
"""


def _provider_verdict(attempt_status: str | None) -> str:
    """Classify the evidence held by the latest in-token provider attempt.

    ``completed`` / ``failed`` require an explicit provider answer.
    ``pending`` means the provider was never called for this token, so a
    retry is safe. Everything else is ambiguous and must not settle
    (AUD-P2-01).
    """
    if attempt_status == "SUCCEEDED":
        return "completed"
    if attempt_status == "DECLINED":
        return "failed"
    if attempt_status is None:
        return "pending"
    # SENT / TIMEOUT / ERROR: the call was attempted but the provider
    # never gave a definitive answer. Keep the row UNKNOWN.
    return "unknown"


async def reconcile_one(db: Database, actor: str, tx_id: UUID) -> str:
    async with db.transaction(actor=actor) as conn:
        cursor = await conn.execute(_LOCKED_SQL, (tx_id,))
        tx = await cursor.fetchone()
        if tx is None:
            return "skipped"

        verdict = _provider_verdict(tx.get("attempt_status"))

        if verdict == "pending":
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'PENDING', lease_owner = NULL, lease_expires_at = NULL,
                    failure_code = NULL, failure_message = NULL
                WHERE id = %s AND status = 'UNKNOWN'
                """,
                (tx_id,),
            )
            await conn.execute(
                """
                INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
                VALUES (%s, 'payment.requested', 'payment.process', %s)
                """,
                (
                    tx_id,
                    Jsonb(
                        {
                            "transaction_id": str(tx_id),
                            "v": 1,
                            "metadata": {
                                "event_type": "payment.requested",
                                "reason": "retry",
                                "correlation_id": str(tx_id),
                            },
                        }
                    ),
                ),
            )
            return "pending"

        if verdict == "failed":
            await conn.execute(
                """
                UPDATE transactions
                SET status = 'FAILED', failure_code = 'PROVIDER_DECLINED',
                    failure_message = %s,
                    lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
                WHERE id = %s AND status = 'UNKNOWN'
                """,
                (f"provider attempt status={tx.get('attempt_status')}", tx_id),
            )
            return "failed"

        if verdict == "unknown":
            # Ambiguous evidence (SENT/TIMEOUT/ERROR): no state change.
            # AUD-P2-03: refresh updated_at so this row leaves the
            # front of the ORDER BY updated_at candidate window and
            # newer UNKNOWN rows get their turn.
            await conn.execute(
                """
                UPDATE transactions SET updated_at = now()
                WHERE id = %s AND status = 'UNKNOWN'
                """,
                (tx_id,),
            )
            logger.info(
                "reconciliation deferred tx=%s: provider attempt status=%s is "
                "ambiguous; leaving UNKNOWN for provider evidence",
                tx_id,
                tx.get("attempt_status"),
            )
            return "unknown"

        # Provider answered SUCCEEDED for the current fencing token:
        src = tx["source_account_id"]
        dst = tx["destination_account_id"]
        amount = int(tx["amount_minor"])
        currency = tx["currency"]

        await conn.execute(
            "SELECT id FROM accounts WHERE id IN (%s, %s) ORDER BY id FOR UPDATE",
            (src, dst),
        )
        cursor = await conn.execute(
            """
            UPDATE accounts
            SET balance_minor = balance_minor - %s, version = version + 1
            WHERE id = %s AND status = 'ACTIVE'
              AND (allow_negative OR balance_minor >= %s)
            RETURNING balance_minor
            """,
            (amount, src, amount),
        )
        debit = await cursor.fetchone()
        if debit is None:
            # The provider already recorded the charge (SUCCEEDED/TIMEOUT
            # is the evidence that got us here), but the internal wallet
            # can no longer fund it. Marking FAILED would hide a real
            # liability: the customer was charged and no ledger entry
            # exists. Keep the row UNKNOWN ("needs reconciliation") so
            # settlement is retried after a top-up and stays visible in
            # v_stuck_transactions. The root cause is DESIGN.md #6's
            # "reserve funds before calling the provider" rule, which
            # this lab's mock provider call does not enforce.
            logger.error(
                "reconciliation blocked tx=%s: provider charged but source %s "
                "cannot fund %s; leaving UNKNOWN for manual reconciliation",
                tx_id,
                src,
                amount,
            )
            # AUD-P2-03: same fairness bookkeeping as the ambiguous path,
            # so a permanently blocked row cannot pin the candidate window.
            await conn.execute(
                """
                UPDATE transactions SET updated_at = now()
                WHERE id = %s AND status = 'UNKNOWN'
                """,
                (tx_id,),
            )
            return "needs_funds"

        cursor = await conn.execute(
            """
            UPDATE accounts
            SET balance_minor = balance_minor + %s, version = version + 1
            WHERE id = %s AND status = 'ACTIVE'
            RETURNING balance_minor
            """,
            (amount, dst),
        )
        credit = await cursor.fetchone()
        if credit is None:
            raise RuntimeError(f"destination account unavailable for tx={tx_id}")

        await conn.execute(
            """
            INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
            VALUES (%s, 'DEBIT', %s, %s, %s, %s),
                   (%s, 'CREDIT', %s, %s, %s, %s)
            """,
            (
                tx_id, src, currency, amount, int(debit["balance_minor"]),
                tx_id, dst, currency, amount, int(credit["balance_minor"]),
            ),
        )
        await conn.execute(
            """
            UPDATE transactions
            SET status = 'COMPLETED', lease_owner = NULL,
                lease_expires_at = NULL, finished_at = now()
            WHERE id = %s AND status = 'UNKNOWN'
            """,
            (tx_id,),
        )
        await conn.execute(
            """
            INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
            VALUES (%s, 'payment.completed', 'payment.events', %s)
            """,
            (
                tx_id,
                Jsonb(
                    {
                        "transaction_id": str(tx_id),
                        "v": 1,
                        "metadata": {
                            "event_type": "payment.completed",
                            "status": "COMPLETED",
                            "correlation_id": str(tx_id),
                        },
                    }
                ),
            ),
        )
        return "completed"


async def reconcile_once(db: Database, actor: str) -> dict[str, int]:
    async with db.transaction(actor=actor) as conn:
        cursor = await conn.execute(_CANDIDATES_SQL)
        candidates: list[dict[str, Any]] = await cursor.fetchall()
    outcomes: dict[str, int] = {}
    for row in candidates:
        tx_id = row["id"]
        try:
            outcome = await reconcile_one(db, actor, tx_id)
        except Exception:
            logger.exception("reconciliation failed tx=%s (will retry next cycle)", tx_id)
            outcome = "error"
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
        if outcome in ("completed", "failed", "pending", "needs_funds"):
            TRANSACTIONS_TOTAL.labels(status=outcome).inc()
        if outcome != "unknown":
            # "unknown" is an evaluation result, not a state transition,
            # so it is not counted in TRANSACTIONS_TOTAL; the row stays
            # visible through v_stuck_transactions instead.
            logger.info("reconciled tx=%s -> %s", tx_id, outcome)
    return outcomes


async def run_reconciler(
    db: Database, interval_seconds: int, actor: str, stop_event: asyncio.Event
) -> None:
    while not stop_event.is_set():
        try:
            await reconcile_once(db, actor)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("reconciler cycle failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            pass


async def main() -> None:
    settings = get_settings()
    configure_logging(settings, "reconciler")
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)

    db = Database(settings)
    await db.connect()
    metrics_task = start_metrics(settings, db, stop_event)
    logger.info(
        "reconciler started instance=%s interval=%ss",
        settings.instance_id,
        settings.reconciler_interval_seconds,
    )
    try:
        await run_reconciler(
            db,
            settings.reconciler_interval_seconds,
            f"reconciler-{settings.instance_id}",
            stop_event,
        )
    finally:
        # run_reconciler above finished its current cycle before
        # exiting (the loop only re-checks stop_event between cycles).
        stop_event.set()
        await stop_metrics_task(metrics_task)
        await db.close()
        logger.info("reconciler stopped instance=%s", settings.instance_id)


if __name__ == "__main__":
    asyncio.run(main())
