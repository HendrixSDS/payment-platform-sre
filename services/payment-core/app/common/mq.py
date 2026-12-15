"""RabbitMQ access via aio-pika robust connections.

Design points enforced here (DESIGN.md 4.2, 4.4):

* Robust connection: the broker connection is re-established
  automatically, so a dropped TCP/AMQP connection does not kill the
  process; channels are re-created by aio-pika on recovery.
* Publisher confirms + ``mandatory=True`` + persistent delivery mode:
  ``publish`` only returns once the broker confirms, and channels are
  created with ``on_return_raises=True`` so an unroutable message
  raises ``PublishError`` instead of vanishing silently.
* Consumers are created with ``prefetch_count=10`` and manual ack
  (aio-pika default ``no_ack=False``).
* Incoming payloads are validated **before** any processing: at most
  64KB and conforming to ``contracts/payment-event.schema.json``
  (only ``transaction_id``, ``v`` and optional ``metadata``).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Awaitable, Callable
from functools import lru_cache
from pathlib import Path
from typing import Any

import aio_pika
from aio_pika import DeliveryMode, RobustConnection
from aio_pika.abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractIncomingMessage,
    AbstractQueue,
)
from jsonschema import Draft202012Validator

from app.common.config import Settings

logger = logging.getLogger(__name__)

# aio-pika >= 9.5 dropped the ``BasicMessage`` top-level alias; the
# message class is ``aio_pika.Message``. Normalise once here.
BasicMessage = getattr(aio_pika, "BasicMessage", aio_pika.Message)

MAX_PAYLOAD_BYTES = 65536  # 64KB, same limit as ck_outbox_payload_size.

_EXCHANGE_NAME = "payment.exchange"

# Minimal fallback used only when the contract file cannot be found at
# runtime (e.g. unit tests importing this module outside the image).
# The image ships the real contract at /app/contracts/... and the repo
# layout is searched first.
_FALLBACK_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "additionalProperties": False,
    "maxProperties": 3,
    "required": ["transaction_id", "v"],
    "properties": {
        "transaction_id": {
            "type": "string",
            "format": "uuid",
            "pattern": "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
        },
        "v": {"type": "integer", "const": 1},
        "metadata": {"type": "object", "maxProperties": 20},
    },
}


def _load_schema() -> dict[str, Any]:
    candidates: list[Path] = []
    env_path = os.environ.get("PAYMENT_EVENT_SCHEMA_PATH")
    if env_path:
        candidates.append(Path(env_path))
    here = Path(__file__).resolve()
    candidates.append(Path.cwd() / "contracts" / "payment-event.schema.json")
    # Image layout: /app/app/common/mq.py -> parents[2] is /app.
    # Repo layout: services/payment-core/app/common/mq.py -> parents[4]
    # is the repo root. Guard both: parents[] raises IndexError past
    # the filesystem root (the image layout has fewer ancestors).
    if len(here.parents) > 2:
        candidates.append(here.parents[2] / "contracts" / "payment-event.schema.json")
    if len(here.parents) > 4:
        candidates.append(here.parents[4] / "contracts" / "payment-event.schema.json")
    candidates.append(Path("/app/contracts/payment-event.schema.json"))
    for path in candidates:
        try:
            if path.is_file():
                schema = json.loads(path.read_text(encoding="utf-8"))
                logger.info("loaded payment-event schema from %s", path)
                return schema
        except Exception:  # pragma: no cover - fall through to next candidate
            logger.warning("could not read schema at %s", path, exc_info=True)
    logger.warning("payment-event schema file not found; using built-in fallback schema")
    return _FALLBACK_SCHEMA


@lru_cache(maxsize=1)
def _validator() -> Draft202012Validator:
    schema = _load_schema()
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def validate_payload(body: bytes) -> dict[str, Any]:
    """Validate a raw message body; return the parsed payload dict.

    Raises ``ValueError`` for anything that must be dead-lettered
    immediately: oversized body, non-UTF-8/non-JSON body, or a payload
    that does not conform to the payment-event JSON Schema.
    """
    if len(body) > MAX_PAYLOAD_BYTES:
        raise ValueError(f"payload exceeds {MAX_PAYLOAD_BYTES} bytes (got {len(body)})")
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"payload is not valid UTF-8 JSON: {exc}") from exc
    except RecursionError as exc:
        # A body can be under the 64KB size gate yet nest tens of
        # thousands of arrays/objects deep. The C JSON scanner then
        # raises RecursionError, which is not a ValueError and would
        # escape the permanent-error gate, leaving the AMQP message
        # unacked (a poison message that wedges the consumer). Treat it
        # exactly like any other malformed payload so it is rejected to
        # the DLQ.
        raise ValueError(f"payload nesting is too deep: {exc}") from exc
    errors = sorted(_validator().iter_errors(payload), key=lambda e: list(e.absolute_path))
    if errors:
        first = errors[0]
        location = ".".join(str(p) for p in first.absolute_path) or "<root>"
        raise ValueError(f"payload violates payment-event schema at {location}: {first.message}")
    return payload


async def connect_robust(settings: Settings) -> RobustConnection:
    """Open a robust (auto-reconnecting) AMQP connection."""
    logger.info("connecting to rabbitmq (robust)")
    return await aio_pika.connect_robust(settings.rabbitmq_url)


async def get_channel(
    connection: RobustConnection,
    *,
    publisher_confirms: bool = True,
    prefetch_count: int | None = None,
) -> AbstractChannel:
    """Create a channel, optionally with publisher confirms and QoS.

    Consumers must pass ``prefetch_count=10`` so at most ten unacked
    messages are held in memory per worker process.

    ``on_return_raises=True`` is essential: with aio-pika's default
    (``False``) an unroutable ``mandatory=True`` publish resolves with
    the returned message instead of raising, so the sweeper would mark
    an event ``published_at`` although the broker routed it nowhere.
    With it enabled, such a publish raises ``aiormq.PublishError`` and
    the caller retries with backoff (or NACKs the delivery).
    """
    channel = await connection.channel(
        publisher_confirms=publisher_confirms, on_return_raises=True
    )
    if prefetch_count is not None:
        await channel.set_qos(prefetch_count=prefetch_count)
    return channel


async def get_existing_queue(channel: AbstractChannel, name: str) -> AbstractQueue:
    """Fetch an already-declared queue without redeclaring it.

    The topology is declared once via definitions.json; redeclaring a
    quorum queue with default (classic) arguments would fail with
    PRECONDITION_FAILED, so queues are looked up passively. In
    aio-pika, ``get_queue(name)`` with its default ``ensure=True``
    already performs a passive declare.
    """
    return await channel.get_queue(name)


async def publish_message(
    channel: AbstractChannel,
    *,
    body: bytes,
    routing_key: str,
    exchange_name: str | None = _EXCHANGE_NAME,
    message_id: str | None = None,
    headers: dict[str, Any] | None = None,
    content_type: str = "application/json",
    timeout: float | None = None,
) -> None:
    """Publish one persistent message and wait for the broker confirm.

    With publisher confirms enabled on the channel, returning from
    this coroutine means the broker ACKed the publish; unroutable
    (``mandatory=True``) or nacked publishes raise ``UnroutableError``
    / ``NackError`` from aio-pika. ``exchange_name=None`` publishes via
    the default exchange (routing key = queue name), which is how the
    worker hands messages to ``payment.retry``.

    ``timeout`` bounds the wait for the broker confirm. A half-open
    connection would otherwise block forever while the caller holds
    outbox row locks; timing out leaves the message unconfirmed and the
    caller retries with the same ``message_id``.
    """
    message = BasicMessage(
        body=body,
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=message_id,
        headers=headers or {},
        content_type=content_type,
    )
    exchange: AbstractExchange
    if exchange_name is None:
        exchange = channel.default_exchange
    else:
        exchange = await channel.get_exchange(exchange_name)
    publish = exchange.publish(message, routing_key=routing_key, mandatory=True)
    if timeout is None:
        await publish
    else:
        await asyncio.wait_for(publish, timeout=timeout)


async def consume(
    channel: AbstractChannel,
    queue_name: str,
    callback: Callable[[AbstractIncomingMessage], Awaitable[None]],
    *,
    prefetch_count: int = 10,
) -> tuple[AbstractQueue, str]:
    """Start consuming ``queue_name`` with manual ack.

    Returns ``(queue, consumer_tag)``. Sets QoS ``prefetch_count=10``
    on the channel first, per DESIGN.md section 9.
    """
    await channel.set_qos(prefetch_count=prefetch_count)
    queue = await get_existing_queue(channel, queue_name)
    logger.info("consuming queue=%s prefetch_count=%s", queue_name, prefetch_count)
    consumer_tag = await queue.consume(callback)
    return queue, consumer_tag
