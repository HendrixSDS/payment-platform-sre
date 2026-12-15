"""Pool lifecycle / exhaustion probe."""

from __future__ import annotations

import asyncio
import json
import time

from app.common.config import Settings
from app.common.db import Database


async def main() -> None:
    s = Settings(
        _env_file=None,
        database_url="postgresql://payment:payment@postgres:5432/payment_p2",
        instance_id="probe-pool",
        db_pool_min_size=1,
        db_pool_max_size=2,
        db_lock_timeout_ms=1000,
    )
    db = Database(s)
    await db.connect()
    errors: list[str] = []
    started = time.monotonic()

    async def work(i: int) -> None:
        try:
            async with db.transaction(actor=f"pool-{i}") as conn:
                await conn.execute("SELECT pg_sleep(0.30)")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{type(exc).__name__}: {exc}")

    await asyncio.gather(*(work(i) for i in range(10)))
    elapsed = time.monotonic() - started
    stats = db.pool.get_stats()
    # closing must wait for in-use connections instead of pulling them away
    holder_started = time.monotonic()

    async def hold() -> None:
        async with db.transaction(actor="holder") as conn:
            await conn.execute("SELECT pg_sleep(0.5)")

    holder = asyncio.create_task(hold())
    await asyncio.sleep(0.05)
    await db.close()
    close_elapsed = time.monotonic() - holder_started
    await holder
    print(
        json.dumps(
            {
                "probe": "pool",
                "ten_tasks_pool_size_2_elapsed_s": round(elapsed, 2),
                "errors": errors,
                "pool_stats": stats,
                "close_waited_for_in_use_s": round(close_elapsed, 2),
                "pool_after_close": db.pool,
            },
            indent=2,
            default=str,
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
