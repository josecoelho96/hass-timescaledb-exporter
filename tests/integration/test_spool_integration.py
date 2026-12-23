"""Integration tests for the disk spool (WP4) against a real TimescaleDB."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

from custom_components.timescaledb_exporter.const import WriterState
from custom_components.timescaledb_exporter.db import writer as writer_module
from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.writer import StateChange, TimescaleExporter
from custom_components.timescaledb_exporter.spool import DiskSpool

from .helpers import OUTAGE_POOL, OutageProxy, migrate

pytestmark = pytest.mark.integration


class FakeHass:
    """Just enough of HomeAssistant for DiskSpool: a real executor."""

    async def async_add_executor_job(self, func: Callable[..., Any], *args: Any) -> Any:
        return await asyncio.get_running_loop().run_in_executor(None, func, *args)


def make_spool(directory: Path) -> DiskSpool:
    return DiskSpool(FakeHass(), str(directory), 64 * 1024 * 1024)  # type: ignore[arg-type]


def sc(seq: int, base: datetime, entity_id: str | None = None) -> StateChange:
    return StateChange(
        time=base + timedelta(milliseconds=seq),
        entity_id=entity_id or f"sensor.s{seq % 10}",
        state=str(seq),
        state_numeric=float(seq),
        attributes={"unit_of_measurement": "W", "friendly_name": f"Sensor {seq % 10}"},
        context_id=f"ctx_{seq}",
        is_state_change=True,
    )


async def wait_for(predicate: Callable[[], bool], limit: float = 60) -> None:
    async with asyncio.timeout(limit):
        while not predicate():  # noqa: ASYNC110 - polling test state
            await asyncio.sleep(0.05)


@pytest.fixture
async def migrated(db_pool: asyncpg.Pool) -> asyncpg.Pool:
    await migrate(MigrationManager(db_pool))
    return db_pool


@pytest.fixture
async def outage_proxy(timescaledb_dsn: str) -> AsyncIterator[tuple[OutageProxy, str]]:
    parts = urlsplit(timescaledb_dsn)
    proxy = OutageProxy(parts.hostname or "127.0.0.1", parts.port or 5432)
    await proxy.start()
    netloc = f"{parts.username}:{parts.password}@127.0.0.1:{proxy.port}"
    yield proxy, urlunsplit(parts._replace(netloc=netloc))
    await proxy.close()


async def test_replay_writes_spooled_rows_exactly_once(
    migrated: asyncpg.Pool, tmp_path: Path
) -> None:
    base = datetime.now(UTC) - timedelta(minutes=30)
    items = [sc(i, base) for i in range(250)]
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append(items)
    # Some rows were already written before the outage: replay must skip them.
    head = TimescaleExporter(pool=migrated, batch_size=100)
    for item in items[:40]:
        head.enqueue(item)
    await head.flush()

    exporter = TimescaleExporter(pool=migrated, batch_size=60, flush_interval=0.05, spool=spool)
    await exporter.start()
    try:
        await wait_for(lambda: spool.pending_records == 0)
    finally:
        await exporter.stop()

    assert exporter.stats.total_replayed == 250
    assert exporter.stats.total_writes == 210
    assert exporter.stats.total_duplicates == 40
    assert spool.size_bytes == 0
    async with migrated.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == 250
        # Replayed attributes hash to the same id as live writes (one per sensor).
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_state_attributes") == 10
        assert await conn.fetchval("SELECT COUNT(DISTINCT origin) FROM ha_states") == 1


async def test_replaying_old_rows_refreshes_the_aggregates(
    migrated: asyncpg.Pool, tmp_path: Path
) -> None:
    base = (datetime.now(UTC) - timedelta(days=3)).replace(minute=0, second=0, microsecond=0)
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(i, base, entity_id="sensor.old") for i in range(20)])

    exporter = TimescaleExporter(pool=migrated, batch_size=50, flush_interval=0.05, spool=spool)
    await exporter.start()
    try:
        await wait_for(lambda: spool.pending_records == 0)
        await wait_for(lambda: exporter._refresh_task is not None and exporter._refresh_task.done())
    finally:
        await exporter.stop()

    async with migrated.acquire() as conn:
        # The caggs are materialized-only, and their policies don't reach back
        # 3 days, so these rows are there only because of the explicit refresh.
        five_min = await conn.fetchval(
            "SELECT SUM(sample_count) FROM ha_states_5min WHERE entity_id = 'sensor.old'"
        )
        hourly = await conn.fetchval(
            "SELECT COUNT(*) FROM ha_states_hourly WHERE entity_id = 'sensor.old'"
        )
        changes = await conn.fetchval(
            "SELECT SUM(state_change_count) FROM ha_state_changes_hourly "
            "WHERE entity_id = 'sensor.old'"
        )
        daily = await conn.fetchval(
            "SELECT SUM(sample_count) FROM ha_states_daily WHERE entity_id = 'sensor.old'"
        )
    assert five_min == 20
    assert hourly == 1
    assert changes == 20
    assert daily == 20


async def test_outage_and_restart_lose_nothing(
    migrated: asyncpg.Pool,
    outage_proxy: tuple[OutageProxy, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acceptance test for WP4.

    With the DB down, more events than max_queue_size arrive, HA restarts (the
    spool persists), then the DB comes back: every event is in ha_states once.
    """
    monkeypatch.setattr(writer_module, "MAX_BACKOFF", 0.5)
    monkeypatch.setattr(writer_module, "DISCONNECTED_AFTER", 0.5)
    proxy, dsn = outage_proxy
    max_queue = 200
    base = datetime.now(UTC) - timedelta(hours=1)
    produced = 0

    async def produce(exporter: TimescaleExporter, count: int) -> None:
        # HA produces events over time; keep under the queue cap meanwhile.
        nonlocal produced
        for _ in range(count):
            while exporter.queue_size >= max_queue - 5:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
            exporter.enqueue(sc(produced, base))
            produced += 1
            if produced % 25 == 0:
                await asyncio.sleep(0.005)

    # ── First run: the DB goes away and stays away. ──
    pool = await asyncpg.create_pool(dsn=dsn, **OUTAGE_POOL)
    spool = make_spool(tmp_path)
    await spool.load()
    exporter = TimescaleExporter(
        pool=pool, batch_size=20, flush_interval=0.05, max_queue_size=max_queue, spool=spool
    )
    await exporter.start()
    proxy.cut()
    await produce(exporter, 1)
    await wait_for(lambda: exporter.state == WriterState.DISCONNECTED)
    await produce(exporter, 1000)
    assert produced > max_queue
    await wait_for(lambda: exporter.stats.total_spooled > 0)

    # HA stops: what's left in memory goes to the spool.
    leftover = await exporter.stop(drain_timeout=0.5)
    await exporter.spool_leftovers(leftover)
    pool.terminate()
    assert exporter.stats.total_dropped == 0

    # ── Second run: HA starts while the DB is still down. ──
    spool2 = make_spool(tmp_path)
    await spool2.load()
    # The states, and the db_outage marker of the outage still going on at the stop.
    assert getattr(leftover[-1], "event", None) == "db_outage"
    assert spool2.pending_records == produced + 1
    exporter2 = TimescaleExporter(
        pool=None, batch_size=20, flush_interval=0.05, max_queue_size=max_queue, spool=spool2
    )
    await exporter2.start()
    await produce(exporter2, 300)  # spooled again while STARTING
    await wait_for(lambda: exporter2.stats.total_spooled > 0)

    # The DB comes back.
    proxy.restore()
    pool2 = await asyncpg.create_pool(dsn=dsn, **OUTAGE_POOL)
    try:
        exporter2.set_pool(pool2)
        await wait_for(lambda: spool2.pending_records == 0 and exporter2.queue_size == 0)
        await exporter2.stop()
    finally:
        await pool2.close()

    assert exporter2.stats.total_dropped == 0
    async with migrated.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == produced
        times = await conn.fetchval(
            "SELECT COUNT(DISTINCT time) FROM ha_states WHERE time >= $1", base
        )
    assert times == produced
