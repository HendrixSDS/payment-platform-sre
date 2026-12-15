"""Permanent-error gate: raw-byte payload validation before any DB work.

A body can be under the 64KB size limit yet deep enough to exhaust the
JSON parser's recursion limit. That must still be a permanent payload
error (reject to DLQ), never an exception that leaves the AMQP message
unacked and wedges the consumer.
"""

from __future__ import annotations

import json
from uuid import uuid4

import pytest
from conftest import FakeChannel, FakeMessage, make_settings

from app.common.db import Database
from app.common.mq import MAX_PAYLOAD_BYTES, validate_payload
from app.worker import handle_message


def _deep_body(depth: int) -> bytes:
    return (
        b'{"transaction_id":"'
        + str(uuid4()).encode()
        + b'","v":1,"x":'
        + b"[" * depth
        + b"]" * depth
        + b"}"
    )


def test_payload_at_size_limit_is_still_parsed():
    body = json.dumps({"transaction_id": str(uuid4()), "v": 1}).encode()
    body = body + b" " * (MAX_PAYLOAD_BYTES - len(body))
    assert len(body) == MAX_PAYLOAD_BYTES
    assert validate_payload(body)["v"] == 1


def test_deep_nesting_is_a_value_error_not_a_recursion_error():
    body = _deep_body(20_000)
    assert len(body) < MAX_PAYLOAD_BYTES
    with pytest.raises(ValueError, match="nesting is too deep"):
        validate_payload(body)


@pytest.mark.parametrize(
    "body",
    [
        b"x" * (MAX_PAYLOAD_BYTES + 1),
        b'{"transaction_id":"\xff\xfe"}',
        b"{not json",
        b'{"v":1}',
        b'{"transaction_id":5,"v":1}',
        b"[]",
    ],
)
def test_malformed_payloads_are_value_errors(body: bytes):
    with pytest.raises(ValueError):
        validate_payload(body)


async def test_worker_rejects_deeply_nested_poison_message(db: Database):
    message = FakeMessage(_deep_body(20_000))
    await handle_message(db, make_settings(instance_id="test-poison"), FakeChannel(), message)

    assert message.rejected is True
    assert message.requeue is False
    assert message.acked is False
    assert message.nacked is False
