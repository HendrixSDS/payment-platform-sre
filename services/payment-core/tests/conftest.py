"""Shared fixtures for the payment-core integration tests.

The suite runs against real PostgreSQL/RabbitMQ services (compose
locally, GitHub service containers in CI). Every test starts from the
exact seed state of ``db/migrations/002_seed_local.sql``: the autouse
fixture truncates all business tables and re-seeds the four fixed
accounts, including the 10,000,000 VND funding transaction for
``ALICE_ID`` (SYSTEM ends at -10,000,000 so the system total stays 0).
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit
from uuid import UUID, uuid4

import aio_pika
import httpx
import pytest

from app.common.config import Settings
from app.common.db import Database

SYSTEM_ID = UUID("00000000-0000-0000-0000-00000000000f")
ALICE_ID = UUID("00000000-0000-0000-0000-0000000000a1")
BOB_ID = UUID("00000000-0000-0000-0000-0000000000a2")
MERCHANT_ID = UUID("00000000-0000-0000-0000-0000000000b1")
SEED_TX_ID = UUID("00000000-0000-0000-0000-0000000000ff")
SEED_AMOUNT = 10_000_000

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://payment:payment@localhost:5432/payment"
)
RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")


# --- AUD-P1-02: refuse to run against a live database ----------------------
# The autouse reset fixture TRUNCATEs every business table before each
# test. Running the suite against the application's own database (what
# the documented ``make test`` target did) destroys real data, so the
# session refuses to start unless the target database name looks like a
# throwaway test database. ``PAYMENT_TESTS_ALLOW_DB=<name>`` is the
# explicit escape hatch for a deliberately disposable database whose
# name does not contain "test" (e.g. a one-off CI container DB).


def database_name(url: str) -> str:
    """Database component of a DSN (path, minus any query string)."""
    return urlsplit(url).path.lstrip("/").split("?")[0]


def require_isolated_database(url: str) -> None:
    """Raise unless ``url`` points at a database that may be wiped."""
    name = database_name(url)
    if not name:
        raise RuntimeError(f"DATABASE_URL has no database name: {url!r}")
    allowed = os.environ.get("PAYMENT_TESTS_ALLOW_DB", "")
    if "test" in name.lower() or allowed == name:
        return
    raise RuntimeError(
        f"refusing to run the test suite against database {name!r}: every test "
        "truncates the business tables first (AUD-P1-02). Point DATABASE_URL at "
        "a database whose name contains 'test' (e.g. payment_test), or set "
        f"PAYMENT_TESTS_ALLOW_DB={name} if that database is disposable."
    )


@pytest.fixture(scope="session", autouse=True)
def _enforce_isolated_database() -> None:
    # Session scope: runs before the function-scoped reset fixture can
    # truncate anything.
    require_isolated_database(DATABASE_URL)

_TRUNCATE_SQL = (
    "TRUNCATE ledger_entries, transaction_events, dead_letter_messages, "
    "provider_attempts, outbox_events, transactions CASCADE"
)

_SEED_STATEMENTS = [
    """
    INSERT INTO accounts (id, owner_ref, kind, currency, balance_minor, allow_negative) VALUES
      ('00000000-0000-0000-0000-00000000000f', 'funding', 'SYSTEM', 'VND', 0, true),
      ('00000000-0000-0000-0000-0000000000a1', 'alice', 'CUSTOMER', 'VND', 0, false),
      ('00000000-0000-0000-0000-0000000000a2', 'customer-a2', 'CUSTOMER', 'VND', 0, false),
      ('00000000-0000-0000-0000-0000000000b1', 'shop-b', 'MERCHANT', 'VND', 0, false)
    """,
    """
    INSERT INTO transactions (
      id, client_id, idempotency_key, request_hash,
      source_account_id, destination_account_id, amount_minor, currency, status
    ) VALUES (
      '00000000-0000-0000-0000-0000000000ff', 'seed-local', 'seed-funding-0000001',
      'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
      '00000000-0000-0000-0000-00000000000f', '00000000-0000-0000-0000-0000000000a1',
      10000000, 'VND', 'PENDING'
    )
    """,
    """
    UPDATE transactions
    SET status = 'PROCESSING', lease_owner = 'test-seed',
        lease_expires_at = now() + interval '30 seconds',
        fencing_token = fencing_token + 1, attempt_count = attempt_count + 1
    WHERE id = '00000000-0000-0000-0000-0000000000ff'
    """,
    """
    UPDATE accounts SET balance_minor = balance_minor - 10000000
    WHERE id = '00000000-0000-0000-0000-00000000000f'
    """,
    """
    UPDATE accounts SET balance_minor = balance_minor + 10000000
    WHERE id = '00000000-0000-0000-0000-0000000000a1'
    """,
    """
    INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
    VALUES
      ('00000000-0000-0000-0000-0000000000ff', 'DEBIT',
       '00000000-0000-0000-0000-00000000000f', 'VND', 10000000, -10000000),
      ('00000000-0000-0000-0000-0000000000ff', 'CREDIT',
       '00000000-0000-0000-0000-0000000000a1', 'VND', 10000000, 10000000)
    """,
    """
    UPDATE transactions
    SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
    WHERE id = '00000000-0000-0000-0000-0000000000ff'
    """,
]


def make_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "database_url": DATABASE_URL,
        "rabbitmq_url": RABBITMQ_URL,
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


@pytest.fixture(scope="session")
def settings() -> Settings:
    return make_settings()


@pytest.fixture
async def db(settings: Settings) -> AsyncIterator[Database]:
    database = Database(settings)
    await database.connect()
    try:
        yield database
    finally:
        await database.close()


async def reset_database(db: Database) -> None:
    """Truncate all business tables and restore the seed state.

    ``ledger_entries`` and ``transaction_events`` carry ``BEFORE
    TRUNCATE`` guards that block truncation (append-only guard), so test
    cleanup — running as the table owner — disables those two triggers
    for the duration of the truncate and re-enables them in the same
    transaction. The guards themselves are verified by test_db_guards.py.
    """
    async with db.transaction(actor="test-cleanup") as conn:
        await conn.execute("ALTER TABLE ledger_entries DISABLE TRIGGER trg_ledger_no_truncate")
        await conn.execute(
            "ALTER TABLE transaction_events DISABLE TRIGGER trg_tx_events_no_truncate"
        )
        await conn.execute(_TRUNCATE_SQL)
        await conn.execute("ALTER TABLE ledger_entries ENABLE TRIGGER trg_ledger_no_truncate")
        await conn.execute(
            "ALTER TABLE transaction_events ENABLE TRIGGER trg_tx_events_no_truncate"
        )
        await conn.execute("DELETE FROM accounts")
        for statement in _SEED_STATEMENTS:
            await conn.execute(statement)


@pytest.fixture(autouse=True)
async def _reset_state(db: Database) -> AsyncIterator[None]:
    await reset_database(db)
    yield


@pytest.fixture
def api_client():
    """FastAPI TestClient; lifespan opens its own pool/metrics."""
    from fastapi.testclient import TestClient

    from app.api import app

    with TestClient(app) as client:
        yield client


class FakeMessage:
    """Minimal stand-in for aio_pika's AbstractIncomingMessage."""

    def __init__(
        self,
        body: bytes,
        *,
        headers: dict[str, Any] | None = None,
        message_id: str | None = None,
        content_type: str = "application/json",
    ) -> None:
        self.body = body
        self.headers = headers or {}
        self.message_id = message_id
        self.content_type = content_type
        self.acked = False
        self.rejected = False
        self.nacked = False
        self.requeue: bool | None = None

    async def ack(self) -> None:
        self.acked = True

    async def reject(self, requeue: bool = False) -> None:
        self.rejected = True
        self.requeue = requeue

    async def nack(self, requeue: bool = False) -> None:
        self.nacked = True
        self.requeue = requeue


class _FakeExchange:
    def __init__(self) -> None:
        self.published: list[tuple[Any, Any]] = []

    async def publish(self, message: Any, routing_key: Any = None, mandatory: bool = False) -> None:
        self.published.append((message, routing_key))


class FakeChannel:
    def __init__(self) -> None:
        self.default_exchange = _FakeExchange()

    async def get_exchange(self, name: str) -> _FakeExchange:
        # publish_message() looks up payment.exchange; tests only need
        # the recorded publish, not real routing.
        return self.default_exchange


@pytest.fixture
def fake_message_factory():
    def make(body: bytes, **kwargs: Any) -> FakeMessage:
        return FakeMessage(body, **kwargs)

    return make


@pytest.fixture
def fake_channel() -> FakeChannel:
    return FakeChannel()


# ---------------------------------------------------------------------------
# Real RabbitMQ helpers (Phase 3)
#
# The mandatory resilience tests must exercise the broker, not a fake
# exchange. Tests either publish to a uniquely routed queue on the
# default vhost (outbox crash) or create their own vhost so a worker
# subprocess can consume ``payment.process`` without competing with the
# running lab stack (graceful shutdown).
# ---------------------------------------------------------------------------


def management_url(rabbitmq_url: str) -> str:
    """Management API base URL derived from the AMQP URL.

    ``RABBITMQ_MANAGEMENT_URL`` overrides it when the management port
    is not the default 15672.
    """
    override = os.environ.get("RABBITMQ_MANAGEMENT_URL")
    if override:
        return override.rstrip("/")
    parts = urlsplit(rabbitmq_url)
    host = parts.hostname or "localhost"
    return f"http://{host}:15672"


def management_auth(rabbitmq_url: str) -> tuple[str, str]:
    parts = urlsplit(rabbitmq_url)
    return (parts.username or "guest", parts.password or "guest")


def amqp_url_for_vhost(rabbitmq_url: str, vhost: str) -> str:
    parts = urlsplit(rabbitmq_url)
    path = "/" + quote(vhost, safe="")
    return urlunsplit((parts.scheme, parts.netloc, path, parts.query, parts.fragment))


def management_client(rabbitmq_url: str) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=management_url(rabbitmq_url),
        auth=management_auth(rabbitmq_url),
        timeout=10,
    )


async def queue_metrics(rabbitmq_url: str, vhost: str, queue: str) -> dict[str, int]:
    """Return ``messages_ready``/``messages_unacknowledged`` from the API."""
    async with management_client(rabbitmq_url) as client:
        response = await client.get(
            f"/api/queues/{quote(vhost, safe='')}/{quote(queue, safe='')}"
        )
        response.raise_for_status()
        data = response.json()
    return {
        "messages_ready": int(data.get("messages_ready", 0)),
        "messages_unacknowledged": int(data.get("messages_unacknowledged", 0)),
    }


@pytest.fixture
async def amqp_connection(settings: Settings) -> AsyncIterator[aio_pika.RobustConnection]:
    """A real robust AMQP connection to the configured broker."""
    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    try:
        yield connection
    finally:
        await connection.close()


@pytest.fixture
async def isolated_vhost(
    settings: Settings,
) -> AsyncIterator[tuple[str, str, str]]:
    """Create an isolated RabbitMQ vhost for a real worker subprocess.

    Returns ``(vhost, amqp_url, management_url)`` and deletes the vhost
    afterwards. Guest has administrator permissions in the lab, so it
    can create/use the temporary vhost.
    """
    vhost = f"payment_test_{uuid4().hex[:12]}"
    mgmt = management_url(settings.rabbitmq_url)
    async with management_client(settings.rabbitmq_url) as client:
        response = await client.put(f"/api/vhosts/{vhost}")
        response.raise_for_status()
        response = await client.put(
            f"/api/permissions/{vhost}/guest",
            json={"configure": ".*", "write": ".*", "read": ".*"},
        )
        response.raise_for_status()
    try:
        yield vhost, amqp_url_for_vhost(settings.rabbitmq_url, vhost), mgmt
    finally:
        async with management_client(settings.rabbitmq_url) as client:
            # The worker is stopped before this fixture finalises; ignore
            # 404 if the vhost was already removed by an operator.
            await client.delete(f"/api/vhosts/{vhost}")
