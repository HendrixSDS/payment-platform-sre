"""Async PostgreSQL access via a psycopg v3 connection pool.

Every unit of work must run inside :meth:`Database.transaction`, which
executes ``SELECT set_config('app.actor', %s, true)`` as the first
statement of the transaction (``true`` = transaction-local, the
``$actor`` placeholder in the design doc). The ``transactions_audit``
trigger reads ``app.actor`` and therefore attributes every status
change to the process that performed it (``worker-<instance>``,
``api-<instance>``, ``dlq-handler-<instance>``, ...).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.common.config import Settings

logger = logging.getLogger(__name__)


class Database:
    """Thin wrapper around a psycopg ``AsyncConnectionPool``."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.pool: AsyncConnectionPool | None = None

    async def connect(self) -> AsyncConnectionPool:
        """Open the pool and prove it works (idempotent).

        Rows come back as dicts. ``open()`` alone is not enough: the
        pool worker starts even when the database is unreachable, so the
        caller used to get a healthy-looking object and only discover
        the outage 30s later on the first query (AUD-P2-06).
        """
        if self.pool is None:
            # NOTE: psycopg-pool has no `connect_timeout` constructor
            # parameter; the libpq connection timeout travels in
            # `kwargs`, which the pool forwards to
            # AsyncConnection.connect() for every new connection.
            self.pool = AsyncConnectionPool(
                conninfo=self.settings.database_url,
                min_size=self.settings.db_pool_min_size,
                max_size=self.settings.db_pool_max_size,
                open=False,
                kwargs={
                    "row_factory": dict_row,
                    "connect_timeout": self.settings.db_connect_timeout,
                },
            )
        try:
            await self.pool.open()
            await self._verify_connectivity()
        except BaseException:
            # A pool that cannot serve a single statement is useless;
            # drop it so a later connect() retries from scratch instead
            # of reusing a worker that is already in a failure loop.
            await self.close()
            raise
        logger.info(
            "postgres pool open (min=%s max=%s connect_timeout=%s)",
            self.settings.db_pool_min_size,
            self.settings.db_pool_max_size,
            self.settings.db_connect_timeout,
        )
        return self.pool

    async def _verify_connectivity(self) -> None:
        """Fail fast at startup instead of hanging on the first query.

        One real round trip, bounded by ``db_connect_timeout`` plus a
        small margin (the pool checkout itself waits up to
        ``PoolTimeout``, 30s by default, which is the delay this guard
        exists to remove). Any failure is re-raised with the underlying
        cause so the container log names the actual problem.
        """
        pool = self._require_pool()
        budget = max(self.settings.db_connect_timeout, 1.0) + 2.0
        try:
            async with asyncio.timeout(budget):
                async with pool.connection() as conn:
                    await conn.execute("SELECT 1")
        except Exception as exc:
            raise RuntimeError(
                "postgres is not reachable at startup "
                f"(database_url host check, budget={budget:.1f}s): {exc!r}"
            ) from exc

    async def close(self) -> None:
        if self.pool is not None:
            await self.pool.close()
            self.pool = None
            logger.info("postgres pool closed")

    def _require_pool(self) -> AsyncConnectionPool:
        if self.pool is None:
            raise RuntimeError("database pool is not open; call await db.connect() first")
        return self.pool

    @asynccontextmanager
    async def connection(self, actor: str | None = None) -> AsyncIterator:
        """Yield a pooled connection, tagging it with the audit actor.

        The caller owns transaction boundaries on the yielded
        connection; prefer :meth:`transaction` for units of work.
        """
        pool = self._require_pool()
        async with pool.connection() as conn:
            if actor is not None:
                await conn.execute("SELECT set_config('app.actor', %s, true)", (actor,))
            await self._set_lock_timeout(conn)
            yield conn

    @asynccontextmanager
    async def transaction(self, actor: str) -> AsyncIterator:
        """Run the wrapped block in one DB transaction tagged with ``actor``.

        ``set_config('app.actor', ..., true)`` is executed first, inside
        the transaction, so the audit trigger sees this process as the
        actor for every change made by the block. Leaving the block
        normally commits; any exception rolls everything back.

        ``lock_timeout`` bounds every row/advisory lock wait. Without it a
        worker that blocks on an account lock also stops heartbeating
        (its heartbeat UPDATE needs the transaction row it already
        locked), and the whole pipeline can wedge until the blocker
        finishes. On timeout PostgreSQL aborts the transaction, the
        worker treats it as transient and retries.
        """
        pool = self._require_pool()
        async with pool.connection() as conn, conn.transaction():
            await conn.execute("SELECT set_config('app.actor', %s, true)", (actor,))
            await self._set_lock_timeout(conn)
            yield conn

    async def _set_lock_timeout(self, conn) -> None:
        if self.settings.db_lock_timeout_ms > 0:
            await conn.execute(
                "SELECT set_config('lock_timeout', %s, true)",
                (f"{self.settings.db_lock_timeout_ms}ms",),
            )


async def create_pool(settings: Settings) -> AsyncConnectionPool:
    """Convenience helper: open and return a ready-to-use pool."""
    db = Database(settings)
    return await db.connect()


@asynccontextmanager
async def db_transaction(pool: AsyncConnectionPool, actor: str) -> AsyncIterator:
    """Transaction helper for callers that hold a bare pool."""
    async with pool.connection() as conn, conn.transaction():
        await conn.execute("SELECT set_config('app.actor', %s, true)", (actor,))
        yield conn
