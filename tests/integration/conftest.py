"""Fixtures for integration tests requiring a real TimescaleDB instance."""

from __future__ import annotations

import json
import os

import asyncpg
import pytest
from pytest_socket import enable_socket

from .helpers import clean_db


@pytest.fixture(autouse=True)
def socket_enabled():
    """Re-enable real sockets for integration tests.

    pytest-homeassistant-custom-component's pytest_runtest_setup hook calls
    disable_socket() on every test. This fixture runs after that hook and
    restores the real socket so integration tests can reach TimescaleDB.
    The fixture name 'socket_enabled' also tells pytest-socket's own hook
    to skip its restrictions.
    """
    enable_socket()
    yield


@pytest.fixture
def expected_lingering_timers() -> bool:
    """Allow lingering timers from asyncpg pool internals."""
    return True


@pytest.fixture(scope="session")
def timescaledb_dsn() -> str:
    """Build the DSN for the TimescaleDB test instance.

    Uses environment variables (set by CI or docker-compose) with sensible defaults
    for local development: localhost:5432/homeassistant.
    """
    host = os.environ.get("TIMESCALEDB_HOST", "127.0.0.1")
    port = os.environ.get("TIMESCALEDB_PORT", "5432")
    user = os.environ.get("TIMESCALEDB_USER", "postgres")
    password = os.environ.get("TIMESCALEDB_PASSWORD", "postgres")
    db = os.environ.get("TIMESCALEDB_DB", "homeassistant")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


@pytest.fixture
async def db_pool(timescaledb_dsn: str):
    """Create a real asyncpg pool connected to TimescaleDB.

    Cleans up test tables before and after each test.
    """

    async def init_conn(conn: asyncpg.Connection) -> None:
        await conn.set_type_codec(
            "jsonb",
            encoder=json.dumps,
            decoder=json.loads,
            schema="pg_catalog",
        )

    pool = await asyncpg.create_pool(
        dsn=timescaledb_dsn,
        min_size=1,
        max_size=5,
        init=init_conn,
    )

    # Clean slate before test
    await clean_db(timescaledb_dsn)

    yield pool

    # Cleanup after test
    await clean_db(timescaledb_dsn)

    await pool.close()
    pool.terminate()
