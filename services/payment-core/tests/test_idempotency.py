"""Idempotency protocol of DESIGN.md 4.1, exercised through the API."""

from __future__ import annotations

from conftest import ALICE_ID, MERCHANT_ID

from app.common.db import Database

_KEY = "test-idem-key-0001"
_BODY = {
    "client_id": "test-client",
    "source_account_id": str(ALICE_ID),
    "destination_account_id": str(MERCHANT_ID),
    "amount_minor": 100_000,
    "currency": "VND",
}


def _headers(key: str = _KEY) -> dict[str, str]:
    return {"Idempotency-Key": key}


async def test_same_key_same_body_returns_single_transaction_and_outbox(api_client, db: Database):
    first = api_client.post("/payments", json=_BODY, headers=_headers())
    assert first.status_code == 202
    first_id = first.json()["transaction_id"]

    replay = api_client.post("/payments", json=_BODY, headers=_headers())
    assert replay.status_code == 202
    assert replay.json()["transaction_id"] == first_id

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM transactions "
            "WHERE client_id = %s AND idempotency_key = %s",
            (_BODY["client_id"], _KEY),
        )
        assert (await cursor.fetchone())["n"] == 1

        cursor = await conn.execute(
            "SELECT count(*) AS n FROM outbox_events WHERE aggregate_id = %s",
            (first_id,),
        )
        assert (await cursor.fetchone())["n"] == 1


async def test_same_key_different_body_returns_422(api_client, db: Database):
    first = api_client.post("/payments", json=_BODY, headers=_headers())
    assert first.status_code == 202

    conflict_body = dict(_BODY, amount_minor=999_999)
    conflict = api_client.post("/payments", json=conflict_body, headers=_headers())
    assert conflict.status_code == 422
    assert conflict.json()["detail"]["code"] == "IDEMPOTENCY_KEY_REUSED"

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM transactions WHERE client_id = %s",
            (_BODY["client_id"],),
        )
        assert (await cursor.fetchone())["n"] == 1


async def test_same_key_is_scoped_per_client(api_client, db: Database):
    """The unique scope is (client_id, idempotency_key), not the key alone."""
    first = api_client.post("/payments", json=_BODY, headers=_headers())
    assert first.status_code == 202

    other_client = dict(_BODY, client_id="test-client-2")
    second = api_client.post("/payments", json=other_client, headers=_headers())
    assert second.status_code == 202
    assert second.json()["transaction_id"] != first.json()["transaction_id"]

    async with db.transaction(actor="test-assert") as conn:
        cursor = await conn.execute(
            "SELECT count(*) AS n FROM transactions WHERE idempotency_key = %s",
            (_KEY,),
        )
        assert (await cursor.fetchone())["n"] == 2
