"""Configuration invariants that protect lease/liveness assumptions."""

from __future__ import annotations

import pytest
from conftest import make_settings
from pydantic import ValidationError


def test_heartbeat_must_be_shorter_than_lease():
    with pytest.raises(ValidationError, match="HEARTBEAT_SECONDS"):
        make_settings(heartbeat_seconds=30, lease_seconds=30)


def test_default_lease_parameters_are_valid():
    settings = make_settings()
    assert settings.heartbeat_seconds < settings.lease_seconds


def test_pool_min_size_must_not_exceed_max_size():
    with pytest.raises(ValidationError, match="DB_POOL_MIN_SIZE"):
        make_settings(db_pool_min_size=10, db_pool_max_size=5)
