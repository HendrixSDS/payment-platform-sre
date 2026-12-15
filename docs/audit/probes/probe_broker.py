"""Live broker probe: publisher confirm + mandatory routing semantics."""

from __future__ import annotations

import asyncio
import json

import aio_pika

from app.common.config import Settings
from app.common.mq import connect_robust, get_channel


async def main() -> None:
    s = Settings(
        _env_file=None,
        rabbitmq_url="amqp://guest:guest@rabbitmq:5672/",
        instance_id="probe-broker",
    )
    conn = await connect_robust(s)
    try:
        ch = await get_channel(conn, publisher_confirms=True)
        exchange = await ch.get_exchange("payment.exchange")
        outcome = None
        try:
            await asyncio.wait_for(
                exchange.publish(
                    aio_pika.Message(body=b'{"transaction_id":"x"}'),
                    routing_key="no.such.routing.key",
                    mandatory=True,
                ),
                timeout=5,
            )
            outcome = "accepted (routing not enforced!)"
        except Exception as exc:  # noqa: BLE001
            outcome = type(exc).__name__
        print(json.dumps({"probe": "broker", "unroutable_publish": outcome}, indent=2))
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
