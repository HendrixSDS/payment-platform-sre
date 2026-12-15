"""Prometheus metrics for every payment-core entrypoint.

Business metrics:

* ``payment_transactions_total`` — processed transactions by outcome.
* ``payment_processing_duration_seconds`` — worker processing latency.
* ``outbox_publish_errors_total`` — sweeper publish failures.
* ``dlq_messages_total`` — messages persisted by the DLQ handler.

Every entrypoint exposes the HTTP server on ``METRICS_PORT``. The
background collector that every 15 seconds runs the invariant queries
of DESIGN.md section 8 (row counts of ``v_account_balance_mismatch``,
``v_ledger_orphans`` and ``v_stuck_transactions``, plus
``SUM(balance_minor)`` over all accounts, which must stay 0) is a
separate opt-in: it only runs when ``ENABLE_INVARIANT_COLLECTOR=true``
(set on the reconciler in docker-compose). Running it in every pod
would multiply those queries against PostgreSQL as workers scale.

The invariant gauges are therefore registered *lazily*, only when the
collector first runs (see :func:`_get_invariant_gauges`): defining them
at module level would make ``prometheus_client`` export them (with the
default 0 value) from every single pod, collector or not.
"""

from __future__ import annotations

import asyncio
import logging

from prometheus_client import Counter, Gauge, Histogram, start_http_server

from app.common.config import Settings
from app.common.db import Database

logger = logging.getLogger(__name__)

TRANSACTIONS_TOTAL = Counter(
    "payment_transactions_total",
    "Total payment transactions processed, by outcome status.",
    ["status"],
)
PROCESSING_DURATION = Histogram(
    "payment_processing_duration_seconds",
    "Worker processing time per claimed transaction, by outcome status.",
    ["status"],
)
OUTBOX_PUBLISH_ERRORS_TOTAL = Counter(
    "outbox_publish_errors_total",
    "Total outbox publish failures in the sweeper.",
)
DLQ_MESSAGES_TOTAL = Counter(
    "dlq_messages_total",
    "Total messages persisted to dead_letter_messages by the DLQ handler.",
)

# Invariant gauges, created lazily by _get_invariant_gauges() the
# first time the collector runs. Processes without the collector
# never create them, so their /metrics output does not contain the
# invariant series at all (only the collector pod exports them).
_invariant_gauges: dict[str, Gauge] | None = None


def _get_invariant_gauges() -> dict[str, Gauge]:
    """Create (once) and return the invariant-view gauges."""
    global _invariant_gauges
    if _invariant_gauges is None:
        _invariant_gauges = {
            "mismatch": Gauge(
                "payment_account_balance_mismatch_rows",
                "Rows in v_account_balance_mismatch (cached balance != ledger sum); must be 0.",
            ),
            "orphans": Gauge(
                "payment_ledger_orphans_rows",
                "Rows in v_ledger_orphans (COMPLETED without exactly 2 ledger entries); must be 0.",
            ),
            "stuck": Gauge(
                "payment_stuck_transactions_rows",
                "Rows in v_stuck_transactions (pending too long, expired lease, UNKNOWN or DEAD_LETTERED).",
            ),
            "total_balance": Gauge(
                "payment_total_balance_minor",
                "SUM(balance_minor) over all accounts; must stay 0.",
            ),
        }
    return _invariant_gauges

_started = False


def start_metrics_server(settings: Settings) -> None:
    """Expose /metrics on METRICS_PORT (idempotent per process)."""
    global _started
    if _started:
        return
    start_http_server(settings.metrics_port, addr="0.0.0.0")
    _started = True
    logger.info("prometheus metrics listening on port %s", settings.metrics_port)


async def collect_invariants_once(db: Database, instance_id: str) -> None:
    async with db.transaction(actor=f"metrics-{instance_id}") as conn:
        mismatch = await (
            await conn.execute("SELECT count(*) AS n FROM v_account_balance_mismatch")
        ).fetchone()
        orphans = await (
            await conn.execute("SELECT count(*) AS n FROM v_ledger_orphans")
        ).fetchone()
        stuck = await (
            await conn.execute("SELECT count(*) AS n FROM v_stuck_transactions")
        ).fetchone()
        total = await (
            await conn.execute("SELECT COALESCE(SUM(balance_minor), 0) AS n FROM accounts")
        ).fetchone()
    gauges = _get_invariant_gauges()
    gauges["mismatch"].set(int(mismatch["n"]))
    gauges["orphans"].set(int(orphans["n"]))
    gauges["stuck"].set(int(stuck["n"]))
    gauges["total_balance"].set(int(total["n"]))


async def invariant_collector(db: Database, settings: Settings, stop_event: asyncio.Event) -> None:
    """Refresh the invariant gauges every 15 seconds until stopped."""
    while not stop_event.is_set():
        try:
            await collect_invariants_once(db, settings.instance_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("invariant metrics collection failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=15)
        except TimeoutError:
            continue


def start_metrics(
    settings: Settings,
    db: Database | None = None,
    stop_event: asyncio.Event | None = None,
) -> asyncio.Task | None:
    """Start the HTTP server; start the invariant collector only if enabled.

    The HTTP server always starts (every entrypoint must be scrapeable
    on METRICS_PORT). The collector task is created only when a db,
    a stop_event *and* ``ENABLE_INVARIANT_COLLECTOR=true`` are present,
    so scaled-out workers never duplicate the invariant queries.
    Returns the collector task (or None) for graceful shutdown.
    """
    start_metrics_server(settings)
    if db is None or stop_event is None or not settings.enable_invariant_collector:
        return None
    logger.info(
        "invariant collector enabled instance=%s (15s interval)",
        settings.instance_id,
    )
    task = asyncio.create_task(invariant_collector(db, settings, stop_event))
    task.set_name("invariant-metrics-collector")
    return task


async def stop_metrics_task(task: asyncio.Task | None) -> None:
    """Cancel the invariant collector and wait for it to actually stop.

    Entrypoints must call this *before* closing the database pool, so
    the collector can never query a pool that is already closing.
    """
    if task is None:
        return
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
