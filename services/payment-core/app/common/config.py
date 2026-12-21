"""Environment configuration, read via pydantic-settings.

Every entrypoint shares one :class:`Settings` model. Values come from
real environment variables (docker compose injects them); a local
``.env`` file next to the working directory is honoured for host runs.
"""

from __future__ import annotations

import socket
from functools import lru_cache
from typing import Literal

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def _hostname() -> str:
    """INSTANCE_ID defaults to the container hostname."""
    return socket.gethostname() or "unknown-instance"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    # Connection strings (host.docker.internal-style defaults for host
    # runs; docker compose overrides them with service hostnames).
    database_url: str = "postgresql://payment:payment@localhost:5432/payment"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"

    # Identity of this process/container. Used as lease_owner by the
    # worker and as part of the app.actor audit attribution.
    instance_id: str = Field(default_factory=_hostname)

    # Deployment identity written to every structured log line.
    environment: str = Field(default="local")

    # "json" is the production shape (one object per line, stable field
    # names). "text" keeps the legacy human-readable single line.
    log_format: Literal["json", "text"] = Field(default="json")

    # Lease / heartbeat (DESIGN.md 4.3, 9): heartbeat = lease / 3.
    lease_seconds: int = Field(default=30, ge=1)
    heartbeat_seconds: int = Field(default=10, ge=1)

    # Outbox sweeper polling.
    outbox_poll_interval_ms: int = Field(default=500, ge=1)

    # A publish that never returns (half-open broker connection) must not
    # wedge the sweeper while it holds outbox row locks. The timeout turns
    # the attempt into a normal failure and the row is retried with backoff.
    rabbitmq_publish_timeout_seconds: float = Field(default=10.0, gt=0)

    # Safety-net scanners (DESIGN.md section 5).
    reaper_interval_seconds: int = Field(default=30, ge=1)
    reconciler_interval_seconds: int = Field(default=15, ge=1)
    # Retention for already-published outbox rows (0 disables pruning).
    outbox_retention_days: int = Field(default=7, ge=0)

    # Prometheus metrics endpoint.
    metrics_port: int = Field(default=9090, ge=1, le=65535)

    # Background invariant collector (queries of DESIGN.md section 8).
    # Off by default: every process exposes /metrics, but only ONE
    # process per deployment may run the collector, otherwise scaling
    # workers would multiply the same queries against PostgreSQL.
    # docker-compose enables it on the `reconciler` service only.
    enable_invariant_collector: bool = False

    # API bind port (only used when run as `python -m app.api`).
    api_port: int = Field(default=8000, ge=1, le=65535)

    # Chaos knobs (off by default; only flipped in chaos tests).
    chaos_delay_ms: int = Field(default=0, ge=0)
    chaos_crash_after_claim: bool = False
    chaos_provider_timeout: bool = False

    # Postgres pool sizing (env: DB_POOL_MIN_SIZE / DB_POOL_MAX_SIZE /
    # DB_CONNECT_TIMEOUT). Deliberately small defaults: total
    # connections = pods x max_size must stay well under
    # PostgreSQL max_connections when the worker scales on K8s.
    db_pool_min_size: int = Field(default=1, ge=1)
    db_pool_max_size: int = Field(default=5, ge=1)
    db_connect_timeout: float = Field(default=5.0, gt=0)

    # Upper bound on any lock acquisition inside a transaction. A worker
    # that waits forever on a row lock also stops heartbeating and holds
    # the transaction-row lock, so no other worker can steal the lease.
    # The timeout turns that liveness hazard into a normal rollback/retry.
    # 0 disables it (kept for emergency compatibility).
    db_lock_timeout_ms: int = Field(default=10_000, ge=0)

    @model_validator(mode="after")
    def _pool_sizes_consistent(self) -> Settings:
        if self.db_pool_min_size > self.db_pool_max_size:
            raise ValueError(
                "DB_POOL_MIN_SIZE "
                f"({self.db_pool_min_size}) must be <= DB_POOL_MAX_SIZE "
                f"({self.db_pool_max_size})"
            )
        if self.heartbeat_seconds >= self.lease_seconds:
            raise ValueError(
                "HEARTBEAT_SECONDS "
                f"({self.heartbeat_seconds}) must be < LEASE_SECONDS "
                f"({self.lease_seconds}); DESIGN.md section 9 uses lease / 3"
            )
        chaos_enabled = (
            self.chaos_crash_after_claim
            or self.chaos_provider_timeout
            or self.chaos_delay_ms > 0
        )
        if chaos_enabled and self.environment.lower() not in {
            "local",
            "test",
            "dev",
            "development",
        }:
            raise ValueError(
                f"Chaos flags must not be enabled when ENVIRONMENT={self.environment!r}"
            )
        return self

    @property
    def outbox_poll_interval_seconds(self) -> float:
        return self.outbox_poll_interval_ms / 1000.0


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
