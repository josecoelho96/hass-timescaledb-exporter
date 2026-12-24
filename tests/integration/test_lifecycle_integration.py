"""Integration tests for the HA lifecycle handling (WP6) against a real TimescaleDB.

These run the whole integration in a test Home Assistant.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

import asyncpg
from homeassistant.const import (
    EVENT_HOMEASSISTANT_FINAL_WRITE,
    EVENT_HOMEASSISTANT_STARTED,
    EVENT_HOMEASSISTANT_STOP,
)
from homeassistant.core import CoreState, HomeAssistant
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter import lifecycle as lifecycle_module
from custom_components.timescaledb_exporter.const import DOMAIN, WriterState
from custom_components.timescaledb_exporter.db import (
    connection as connection_module,
    writer as writer_module,
)
from custom_components.timescaledb_exporter.db.aggregates import refresh_aggregates
from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager

from .helpers import OutageProxy, migrate

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _fast(monkeypatch: pytest.MonkeyPatch) -> None:
    for module in (connection_module, writer_module, lifecycle_module):
        monkeypatch.setattr(module, "backoff_delay", lambda attempt: 0.1)
    monkeypatch.setattr(lifecycle_module, "SPOOL_POLL", 0.1)


@pytest.fixture
async def migrated(db_pool: asyncpg.Pool) -> asyncpg.Pool:
    await migrate(MigrationManager(db_pool))
    return db_pool


@pytest.fixture
async def proxy(timescaledb_dsn: str) -> AsyncIterator[OutageProxy]:
    parts = urlsplit(timescaledb_dsn)
    proxy = OutageProxy(parts.hostname or "127.0.0.1", parts.port or 5432)
    await proxy.start()
    yield proxy
    await proxy.close()


@pytest.fixture
def entry(hass: HomeAssistant, timescaledb_dsn: str, proxy: OutageProxy) -> MockConfigEntry:
    """A config entry that reaches the database through the proxy."""
    parts = urlsplit(timescaledb_dsn)
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={
            "host": "127.0.0.1",
            "port": proxy.port,
            "database": parts.path.lstrip("/"),
            "username": parts.username,
            "password": parts.password,
            "ssl": False,
        },
        options={"excluded_domains": ["automation"]},
    )
    entry.add_to_hass(hass)
    return entry


async def _wait_for(check: Callable[[], Awaitable[bool]], limit: float = 60) -> None:
    async with asyncio.timeout(limit):
        while not await check():  # noqa: ASYNC110 - polling the database
            await asyncio.sleep(0.05)


async def _start(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    """Set the entry up and wait until the previous run has been checked."""
    assert await hass.config_entries.async_setup(entry.entry_id)
    async with asyncio.timeout(60):
        await entry.runtime_data.supervisor.wait_ready()
        while (task := entry.runtime_data.lifecycle._unclean_check_task) is None:  # noqa: ASYNC110
            await asyncio.sleep(0.05)
        await task
    await entry.runtime_data.exporter.flush()


async def _unload(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def _events(pool: asyncpg.Pool) -> list[str]:
    rows = await pool.fetch("SELECT event FROM ha_lifecycle ORDER BY time")
    return [r["event"] for r in rows]


async def test_snapshot_fills_gaps_without_duplicates(
    hass: HomeAssistant, migrated: asyncpg.Pool, entry: MockConfigEntry
) -> None:
    """States set before the listener get a row; those already captured don't get another."""
    hass.set_state(CoreState.not_running)
    hass.states.async_set("sensor.before", "1")
    hass.states.async_set("automation.before", "on")
    await _start(hass, entry)
    hass.states.async_set("sensor.live", "2")
    await entry.runtime_data.exporter.flush()
    duplicates = entry.runtime_data.exporter.stats.total_duplicates

    hass.set_state(CoreState.running)
    hass.bus.async_fire(EVENT_HOMEASSISTANT_STARTED)
    await hass.async_block_till_done(wait_background_tasks=False)
    await entry.runtime_data.lifecycle._snapshot_task
    await entry.runtime_data.exporter.flush()
    assert entry.runtime_data.exporter.stats.total_duplicates > duplicates

    rows = await migrated.fetch(
        "SELECT entity_id, time, state, origin, is_state_change FROM ha_states "
        "WHERE entity_id LIKE '%.before' OR entity_id = 'sensor.live' ORDER BY entity_id"
    )
    assert [tuple(r) for r in rows] == [
        ("sensor.before", hass.states.get("sensor.before").last_updated, "1", "snapshot", None),
        ("sensor.live", hass.states.get("sensor.live").last_updated, "2", "live", True),
    ]
    await _unload(hass, entry)


async def test_unclean_shutdown_detection(
    hass: HomeAssistant, migrated: asyncpg.Pool, entry: MockConfigEntry
) -> None:
    """A run without a stop marker is reported once, by the next run."""
    now = datetime.now(UTC)
    crash = now - timedelta(minutes=30)
    started = crash - timedelta(hours=2)
    await migrated.execute(
        """
        INSERT INTO ha_lifecycle (time, event, detail) VALUES
            -- crashed, and the run after it ended before checking
            ($1, 'exporter_start', '{"run": "crashed", "instance": "ENTRY", "spool": true}'),
            ($2, 'ha_started', '{"run": "crashed"}'),
            ($3, 'exporter_start', '{"run": "short", "instance": "ENTRY", "spool": true}'),
            ($4, 'exporter_stop', '{"run": "short"}'),
            -- ended cleanly, with the clock ahead of this run's
            ($5, 'exporter_start', '{"run": "ahead", "instance": "ENTRY", "spool": true}'),
            ($6, 'exporter_stop', '{"run": "ahead"}'),
            -- no spool: a missing stop marker proves nothing
            ($7, 'exporter_start', '{"run": "no_spool", "instance": "ENTRY", "spool": false}'),
            -- still running on another instance
            ($8, 'exporter_start', '{"run": "other", "instance": "other", "spool": true}')
        """.replace("ENTRY", entry.entry_id),
        started - timedelta(seconds=10),
        started,
        now - timedelta(minutes=20),
        now - timedelta(minutes=19),
        now - timedelta(minutes=10),
        now + timedelta(minutes=10),
        now - timedelta(minutes=15),
        now - timedelta(minutes=14),
    )
    await migrated.execute(
        "INSERT INTO ha_states (time, entity_id, state) VALUES ($1, 'sensor.x', '1')", crash
    )
    # Set in this run, before exporter_start: must not count as the last state.
    hass.states.async_set("sensor.early", "1")

    await _start(hass, entry)
    details = await migrated.fetch(
        "SELECT detail FROM ha_lifecycle WHERE event = 'unclean_shutdown'"
    )
    assert [r["detail"] for r in details] == [
        {
            "run": entry.runtime_data.lifecycle.run_id,
            "crashed_run": "crashed",
            "last_event": "ha_started",
            "last_event_time": started.isoformat(),
            "last_state_time": crash.isoformat(),
        }
    ]

    # That run ends with a normal unload, so the next one reports nothing.
    await _unload(hass, entry)
    await _start(hass, entry)
    await _unload(hass, entry)
    events = await _events(migrated)
    assert events.count("unclean_shutdown") == 1
    assert events.count("exporter_stop") == 4


async def test_shutdown_with_db_down_is_not_unclean(
    hass: HomeAssistant,
    migrated: asyncpg.Pool,
    entry: MockConfigEntry,
    proxy: OutageProxy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stop markers wait in the spool; the next run replays them before checking."""
    monkeypatch.setattr(writer_module, "STOP_DRAIN_TIMEOUT", 0.2)
    await _start(hass, entry)
    proxy.cut()
    hass.states.async_set("sensor.last", "42")
    hass.bus.async_fire(EVENT_HOMEASSISTANT_STOP)
    hass.bus.async_fire(EVENT_HOMEASSISTANT_FINAL_WRITE)
    await hass.async_block_till_done()
    assert entry.runtime_data.spool.pending_records >= 3
    assert "ha_stop" not in await _events(migrated)
    await _unload(hass, entry)

    proxy.restore()
    await _start(hass, entry)
    await _unload(hass, entry)
    assert await _events(migrated) == [
        "exporter_start",
        "ha_started",
        "ha_stop",
        "exporter_stop",
        "exporter_start",
        "ha_started",
        "exporter_stop",
    ]
    assert (
        await migrated.fetchval(
            "SELECT COUNT(*) FROM ha_states WHERE entity_id = 'sensor.last' AND state = '42'"
        )
        == 1
    )


async def test_db_outage_is_recorded_after_reconnecting(
    hass: HomeAssistant,
    migrated: asyncpg.Pool,
    entry: MockConfigEntry,
    proxy: OutageProxy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(writer_module, "DISCONNECTED_AFTER", 0)
    await _start(hass, entry)
    exporter = entry.runtime_data.exporter
    exporter._spool_threshold = 20
    exporter._batch_size = 10

    before = datetime.now(UTC)
    proxy.cut()
    for i in range(100):
        hass.states.async_set(f"sensor.s{i}", str(i))

    async def spooled() -> bool:
        return exporter.state == WriterState.DISCONNECTED and exporter.stats.total_spooled > 0

    await _wait_for(spooled)
    proxy.restore()

    async def recorded() -> bool:
        return "db_outage" in await _events(migrated)

    await _wait_for(recorded)
    rows = await migrated.fetch("SELECT time, detail FROM ha_lifecycle WHERE event = 'db_outage'")
    assert len(rows) == 1
    detail = rows[0]["detail"]
    assert before <= datetime.fromisoformat(detail["from"]) <= datetime.fromisoformat(detail["to"])
    assert rows[0]["time"] == datetime.fromisoformat(detail["to"])
    assert detail["spooled"] == exporter.stats.total_spooled

    async def replayed() -> bool:
        return entry.runtime_data.spool.pending_records == 0

    await _wait_for(replayed)
    await _unload(hass, entry)
    assert (
        await migrated.fetchval(
            "SELECT COUNT(DISTINCT entity_id) FROM ha_states WHERE entity_id ~ '^sensor.s[0-9]+$'"
        )
        == 100
    )


async def test_reload_with_db_down_keeps_the_live_rows(
    hass: HomeAssistant,
    migrated: asyncpg.Pool,
    entry: MockConfigEntry,
    proxy: OutageProxy,
) -> None:
    """The new run's snapshot must not replace live rows waiting in the spool."""
    await _start(hass, entry)
    proxy.cut()
    hass.states.async_set("sensor.x", "1", {"a": 1})
    hass.states.async_set("sensor.x", "1", {"a": 2})
    await _unload(hass, entry)
    assert await hass.config_entries.async_setup(entry.entry_id)
    proxy.restore()
    async with asyncio.timeout(60):
        await entry.runtime_data.lifecycle._snapshot_task
    await entry.runtime_data.exporter.flush()
    rows = await migrated.fetch(
        "SELECT origin, is_state_change FROM ha_states WHERE entity_id = 'sensor.x' ORDER BY time"
    )
    assert [tuple(r) for r in rows] == [("live", True), ("live", False)]
    await _unload(hass, entry)
    assert "unclean_shutdown" not in await _events(migrated)


async def _aggregated(pool: asyncpg.Pool, entity_id: str) -> bool:
    return bool(
        await pool.fetchval(
            "SELECT count(*) FROM ha_state_changes_daily WHERE entity_id = $1", entity_id
        )
    )


async def test_old_snapshot_states_reach_the_aggregates(
    hass: HomeAssistant,
    migrated: asyncpg.Pool,
    entry: MockConfigEntry,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even if the run that wrote them ends before the refresh."""
    old = datetime.now(UTC) - timedelta(days=10)
    hass.states.async_set("sensor.old", "5", timestamp=old.timestamp())
    with monkeypatch.context() as patched:
        patched.setattr(writer_module.TimescaleExporter, "refresh_from", lambda *args: None)
        await _start(hass, entry)
        await entry.runtime_data.lifecycle._snapshot_task
        await _unload(hass, entry)
    assert await migrated.fetchval("SELECT count(*) FROM ha_states WHERE entity_id = 'sensor.old'")
    assert not await _aggregated(migrated, "sensor.old")

    await _start(hass, entry)
    await _wait_for(lambda: _aggregated(migrated, "sensor.old"))
    await _unload(hass, entry)


@pytest.mark.parametrize("retention", [30, 0])
async def test_snapshot_keeps_aggregates_older_than_the_raw_data(
    hass: HomeAssistant, migrated: asyncpg.Pool, entry: MockConfigEntry, retention: int
) -> None:
    """Refreshing buckets whose raw chunks were dropped would empty them.

    With a retention of 0 now, the raw data was dropped under an earlier setting.
    """
    now = datetime.now(UTC)
    hass.config_entries.async_update_entry(
        entry, options={**entry.options, "retention_raw_days": retention}
    )
    await migrated.execute(
        "INSERT INTO ha_states (time, entity_id, state, state_numeric) "
        "SELECT t, 'sensor.history', '1', 1 "
        "FROM generate_series($1::timestamptz, $2, INTERVAL '6 hours') t",
        now - timedelta(days=60),
        now,
    )
    async with migrated.acquire() as conn:
        await refresh_aggregates(conn, now - timedelta(days=60), now)
    await migrated.execute("SELECT drop_chunks('ha_states', $1::timestamptz)", now - timedelta(30))
    count = "SELECT count(*) FROM ha_states_daily WHERE entity_id = 'sensor.history'"
    before = await migrated.fetchval(count)
    # Just after midnight UTC, yesterday's bucket isn't refreshed yet (REFRESH_END_LAG).
    assert before >= 59

    for entity_id, days in (("sensor.ancient", 50), ("sensor.old", 20)):
        when = now - timedelta(days=days)
        hass.states.async_set(entity_id, "5", timestamp=when.timestamp())
    await _start(hass, entry)
    await _wait_for(lambda: _aggregated(migrated, "sensor.old"))
    await _unload(hass, entry)
    assert await migrated.fetchval(count) >= before
    assert not await migrated.fetchval(
        "SELECT count(*) FROM ha_states WHERE entity_id = 'sensor.ancient'"
    )
