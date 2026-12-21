"""Reaper: DB-level safety net that re-emits ``payment.requested``.

Runs every ``REAPER_INTERVAL_SECONDS`` (30s) with the query of
DESIGN.md section 5: transactions stuck in PROCESSING past their
lease (+10s grace) or PENDING for over 5 minutes (by ``updated_at``)
get a fresh outbox event, unless an unpublished or recently published
event already exists for them — so a merely backlogged system is not
flooded with duplicates. The payload is written in contract shape
(``transaction_id`` + ``v`` + ``metadata.reason=reaper``) so the
worker's schema validation accepts it.
"""

from __future__ import annotations

import asyncio
import logging
import signal

from app.common.config import get_settings
from app.common.db import Database
from app.common.log_setup import configure_logging
from app.common.metrics import start_metrics, stop_metrics_task

logger = logging.getLogger(__name__)

_REAPER_SQL = """
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
SELECT t.id, 'payment.requested', 'payment.process',
       jsonb_build_object('transaction_id', t.id, 'v', 1,
                          'metadata', jsonb_build_object('event_type', 'payment.requested',
                                                         'reason', 'reaper',
                                                         'correlation_id', t.id::text))
FROM transactions t
WHERE ((t.status = 'PROCESSING' AND t.lease_expires_at < now() - interval '10 seconds')
    OR (t.status = 'PENDING'    AND t.updated_at       < now() - interval '5 minutes'))
  AND NOT EXISTS (SELECT 1 FROM outbox_events o
                   WHERE o.aggregate_id = t.id
                     AND (o.published_at IS NULL OR o.published_at > now() - interval '5 minutes'))
ORDER BY t.created_at
LIMIT 100
FOR UPDATE OF t SKIP LOCKED
"""


_PRUNE_OUTBOX_SQL = """
WITH old AS (
  SELECT id FROM outbox_events
  WHERE published_at IS NOT NULL
    AND published_at < now() - make_interval(days => %s)
  ORDER BY published_at
  LIMIT %s
  FOR UPDATE SKIP LOCKED
)
DELETE FROM outbox_events
WHERE id IN (SELECT id FROM old)
"""


async def reap_once(db: Database, actor: str) -> int:
    async with db.transaction(actor=actor) as conn:
        cursor = await conn.execute(_REAPER_SQL)
        return cursor.rowcount


async def prune_published_outbox(
    db: Database, actor: str, retention_days: int, limit: int = 500
) -> int:
    """Delete already-published outbox rows older than ``retention_days``."""
    if retention_days <= 0:
        return 0
    async with db.transaction(actor=actor) as conn:
        cursor = await conn.execute(_PRUNE_OUTBOX_SQL, (retention_days, limit))
        return cursor.rowcount


async def run_reaper(
    db: Database,
    interval_seconds: int,
    actor: str,
    stop_event: asyncio.Event,
    retention_days: int = 7,
) -> None:
    while not stop_event.is_set():
        try:
            inserted = await reap_once(db, actor)
            if inserted:
                logger.info("reaper re-emitted %s payment.requested event(s)", inserted)
            pruned = await prune_published_outbox(db, actor, retention_days)
            if pruned:
                logger.info(
                    "reaper pruned %s published outbox event(s) older than %sd",
                    pruned,
                    retention_days,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("reaper cycle failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            pass


async def main() -> None:
    settings = get_settings()
    configure_logging(settings, "reaper")
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)

    db = Database(settings)
    await db.connect()
    metrics_task = start_metrics(settings, db, stop_event)
    logger.info("reaper started instance=%s interval=%ss", settings.instance_id, settings.reaper_interval_seconds)
    try:
        await run_reaper(
            db,
            settings.reaper_interval_seconds,
            f"reaper-{settings.instance_id}",
            stop_event,
            retention_days=settings.outbox_retention_days,
        )
    finally:
        # run_reaper above finished its current cycle before exiting
        # (the loop only re-checks stop_event between cycles).
        stop_event.set()
        await stop_metrics_task(metrics_task)
        await db.close()
        logger.info("reaper stopped instance=%s", settings.instance_id)


if __name__ == "__main__":
    asyncio.run(main())
