"""Integration tests for the connection supervisor (WP3) against a real TimescaleDB."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock
from urllib.parse import urlsplit

import asyncpg
import pytest

from custom_components.timescaledb_exporter.const import SupervisorState, WriterState
from custom_components.timescaledb_exporter.db import (
    connection as connection_module,
    writer as writer_module,
)
from custom_components.timescaledb_exporter.db.connection import ConnectionSupervisor
from custom_components.timescaledb_exporter.db.writer import StateChange, TimescaleExporter

from .helpers import OutageProxy, clean_db

pytestmark = pytest.mark.integration

READY_TIMEOUT = 120  # seconds; a full migration from scratch takes a few


def _event(seq: int, base: datetime) -> StateChange:
    return StateChange(
        time=base + timedelta(milliseconds=seq),
        entity_id=f"sensor.s{seq % 5}",
        state=str(seq),
        state_numeric=float(seq),
        attributes={"unit_of_measurement": "W"},
        context_id=None,
        is_state_change=True,
    )


def _entry(dsn: str, *, port: int | None = None, password: str | None = None) -> MagicMock:
    parts = urlsplit(dsn)
    entry = MagicMock()
    entry.title = "TimescaleDB (test)"
    entry.data = {
        "host": "127.0.0.1" if port else parts.hostname,
        "port": port or parts.port or 5432,
        "database": parts.path.lstrip("/"),
        "username": parts.username,
        "password": password if password is not None else parts.password,
        "ssl": False,
    }
    entry.options = {}
    entry.async_create_background_task.side_effect = lambda hass, coro, name: (
        asyncio.get_running_loop().create_task(coro, name=name)
    )
    return entry


class Harness:
    """An exporter and a supervisor wired together as async_setup_entry does."""

    def __init__(self, entry: MagicMock) -> None:
        self.entry = entry
        self.exporter = TimescaleExporter(
            pool=None,
            batch_size=100,
            flush_interval=0.2,
            on_undefined_table=lambda: self.supervisor.request_remigrate(),
        )
        self.supervisor = ConnectionSupervisor(MagicMock(), entry, self.exporter)

    async def start(self) -> None:
        await self.exporter.start()
        self.supervisor.start()

    async def stop(self) -> None:
        await self.supervisor.stop()
        await self.exporter.stop()
        await self.supervisor.close()

    async def wait_written(self) -> None:
        """Wait until the writer has a pool and the queue is empty."""
        async with asyncio.timeout(READY_TIMEOUT):
            while self.exporter.queue_size or self.exporter.state != WriterState.CONNECTED:  # noqa: ASYNC110
                await asyncio.sleep(0.1)


@pytest.fixture(autouse=True)
def _fast_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(connection_module, "backoff_delay", lambda attempt: 0.2)
    monkeypatch.setattr(writer_module, "backoff_delay", lambda attempt: 0.2)


@pytest.fixture
async def proxy(timescaledb_dsn: str) -> AsyncIterator[OutageProxy]:
    parts = urlsplit(timescaledb_dsn)
    proxy = OutageProxy(parts.hostname or "127.0.0.1", parts.port or 5432)
    await proxy.start()
    yield proxy
    await proxy.close()


async def test_db_down_at_startup_then_up(
    db_pool: asyncpg.Pool, timescaledb_dsn: str, proxy: OutageProxy
) -> None:
    """Acceptance test for WP3: start with the DB down, then bring it up.

    The supervisor becomes READY without a reload (migrating a fresh database),
    and the events captured during the downtime are written.
    """
    proxy.cut()
    harness = Harness(_entry(timescaledb_dsn, port=proxy.port))
    base = datetime.now(UTC)
    try:
        await harness.start()
        for seq in range(50):
            assert harness.exporter.enqueue(_event(seq, base))
        await asyncio.sleep(1)
        assert harness.supervisor.state is SupervisorState.CONNECTING
        assert harness.exporter.state is WriterState.STARTING
        assert harness.exporter.queue_size == 50

        proxy.restore()
        async with asyncio.timeout(READY_TIMEOUT):
            await harness.supervisor.wait_ready()
        for seq in range(50, 60):
            assert harness.exporter.enqueue(_event(seq, base))
        await harness.wait_written()
    finally:
        await harness.stop()

    async with db_pool.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == 60
        assert await conn.fetchval("SELECT MAX(version) FROM schema_migrations") >= 8
    assert harness.exporter.stats.total_dropped == 0


async def test_remigrates_after_database_is_wiped(
    db_pool: asyncpg.Pool, timescaledb_dsn: str
) -> None:
    """A write hitting a missing table re-runs migrations, then writes the row."""
    harness = Harness(_entry(timescaledb_dsn))
    base = datetime.now(UTC)
    try:
        await harness.start()
        async with asyncio.timeout(READY_TIMEOUT):
            await harness.supervisor.wait_ready()
        harness.exporter.enqueue(_event(0, base))
        await harness.wait_written()

        await clean_db(timescaledb_dsn)  # as if the database was recreated

        harness.exporter.enqueue(_event(1, base))
        await harness.wait_written()
        assert harness.supervisor.state is SupervisorState.READY
    finally:
        await harness.stop()

    async with db_pool.acquire() as conn:
        rows = await conn.fetch("SELECT state FROM ha_states")
    assert [r["state"] for r in rows] == ["1"]
    assert harness.exporter.stats.total_dropped == 0
    assert harness.exporter.stats.total_dead_lettered == 0


async def test_wrong_password_starts_reauth(db_pool: asyncpg.Pool, timescaledb_dsn: str) -> None:
    """The server rejecting the password stops retrying and starts reauth."""
    harness = Harness(_entry(timescaledb_dsn, password="definitely-wrong"))
    try:
        await harness.start()
        async with asyncio.timeout(30):
            while harness.supervisor.state is not SupervisorState.AUTH_FAILED:  # noqa: ASYNC110
                await asyncio.sleep(0.05)
        harness.entry.async_start_reauth.assert_called_once()
        assert harness.supervisor.pool is None
        assert harness.exporter.state is WriterState.STARTING
    finally:
        await harness.stop()
