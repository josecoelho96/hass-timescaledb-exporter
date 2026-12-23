"""Integration tests for entity renames and registry metadata (WP7)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import asyncpg
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter.const import DOMAIN
from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.writer import (
    EntityRename,
    StateChange,
    TimescaleExporter,
)
from custom_components.timescaledb_exporter.registry import RegistrySync

from .helpers import migrate

pytestmark = pytest.mark.integration

BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


def at(hours: float) -> datetime:
    return BASE_TIME + timedelta(hours=hours)


def rename(hours: float, old: str, new: str, unique_id: str | None = "uid") -> EntityRename:
    return EntityRename(at(hours), f"sensor.{old}", f"sensor.{new}", unique_id, "test", "event")


def state(hours: float, name: str, value: float) -> StateChange:
    return StateChange(at(hours), f"sensor.{name}", str(value), value, {}, None, True)


@pytest.fixture
async def migrated(db_pool: asyncpg.Pool) -> asyncpg.Pool:
    await migrate(MigrationManager(db_pool))
    return db_pool


async def write(pool: asyncpg.Pool, *items: StateChange | EntityRename) -> TimescaleExporter:
    exporter = TimescaleExporter(pool)
    for item in items:
        exporter.enqueue(item)
    await exporter.flush()
    assert exporter.stats.total_errors == 0
    assert exporter.stats.total_dead_lettered == 0
    return exporter


async def values(pool: asyncpg.Pool, name: str) -> list[float]:
    """Run the README's query across renames."""
    rows = await pool.fetch(
        """
        SELECT s.time, s.state_numeric
        FROM ha_entity_id_history($1) h
        JOIN ha_states s
          ON s.entity_id = h.entity_id AND s.time >= h.valid_from AND s.time < h.valid_to
        ORDER BY s.time
        """,
        f"sensor.{name}",
    )
    return [r["state_numeric"] for r in rows]


async def current(pool: asyncpg.Pool, name: str) -> str:
    return await pool.fetchval("SELECT ha_current_entity_id($1)", f"sensor.{name}")


async def renamed_to(pool: asyncpg.Pool) -> dict[str, str | None]:
    rows = await pool.fetch("SELECT entity_id, renamed_to FROM ha_entity_metadata")
    return {r["entity_id"]: r["renamed_to"] for r in rows}


# ── History functions ────────────────────────────────────────────────────────


async def test_history_follows_a_chain(migrated: asyncpg.Pool) -> None:
    """a -> b -> c: the history of c covers all three, current(x) is always c."""
    await write(
        migrated,
        state(0, "a", 1),
        rename(1, "a", "b"),
        state(1, "b", 2),
        rename(2, "b", "c"),
        state(3, "c", 3),
    )
    assert await values(migrated, "c") == [1, 2, 3]
    rows = await migrated.fetch(
        "SELECT * FROM ha_entity_id_history('sensor.c') ORDER BY valid_to DESC"
    )
    assert [r["entity_id"] for r in rows] == ["sensor.c", "sensor.b", "sensor.a"]
    assert [r["valid_from"] for r in rows][:2] == [at(2), at(1)]
    assert [r["valid_to"] for r in rows][1:] == [at(2), at(1)]
    for name in "abc":
        assert await current(migrated, name) == "sensor.c"
    assert await current(migrated, "unknown") == "sensor.unknown"


async def test_history_excludes_a_reused_id(migrated: asyncpg.Pool) -> None:
    """a -> b, then a new entity takes a: its rows aren't part of b's history."""
    await write(
        migrated, state(0, "a", 1), rename(1, "a", "b"), state(2, "a", 99), state(3, "b", 2)
    )
    assert await values(migrated, "b") == [1, 2]


async def test_history_resolves_a_cycle(migrated: asyncpg.Pool) -> None:
    """a -> b -> a."""
    await write(
        migrated,
        state(0, "a", 1),
        rename(1, "a", "b"),
        state(1.5, "b", 2),
        rename(2, "b", "a"),
        state(3, "a", 3),
    )
    assert await values(migrated, "a") == [1, 2, 3]
    assert await current(migrated, "a") == "sensor.a"
    assert await current(migrated, "b") == "sensor.a"


async def test_history_after_a_swap_at_one_time(migrated: asyncpg.Pool) -> None:
    """Offline renames share one time; a <-> b still resolves."""
    await write(migrated, state(0, "a", 1), state(0, "b", 10))
    await write(migrated, rename(1, "a", "b", "x"), rename(1, "b", "a", "y"))
    await write(migrated, state(2, "b", 2), state(2, "a", 20))
    assert await values(migrated, "b") == [1, 2]
    assert await values(migrated, "a") == [10, 20]
    assert await renamed_to(migrated) == {"sensor.a": None, "sensor.b": None}


# ── Writing renames ──────────────────────────────────────────────────────────


async def test_rename_sets_renamed_to_idempotently(migrated: asyncpg.Pool) -> None:
    await write(migrated, state(0, "a", 1), state(0, "b", 1))
    first = rename(1, "a", "b")
    await write(migrated, first)
    assert await renamed_to(migrated) == {"sensor.a": "sensor.b", "sensor.b": None}

    # Renamed back; then the first batch is written again (a replayed segment)
    await write(migrated, rename(2, "b", "a"))
    expected = {"sensor.a": None, "sensor.b": "sensor.a"}
    assert await renamed_to(migrated) == expected
    await write(migrated, first)
    assert await renamed_to(migrated) == expected
    assert await migrated.fetchval("SELECT count(*) FROM ha_entity_renames") == 2


async def test_late_older_rename_does_not_override(migrated: asyncpg.Pool) -> None:
    """Live items are written before spooled ones, so renames can arrive out of order."""
    await write(migrated, state(0, "a", 1), state(0, "b", 1))
    await write(migrated, rename(2, "b", "a"))
    await write(migrated, rename(1, "a", "b"))
    assert await renamed_to(migrated) == {"sensor.a": None, "sensor.b": "sensor.a"}


async def test_late_rename_leaves_a_reused_id_alone(migrated: asyncpg.Pool) -> None:
    await write(migrated, state(0, "a", 1))
    await migrated.execute(
        "UPDATE ha_entity_metadata SET platform = 'test', unique_id = 'new entity'"
    )
    await write(migrated, rename(1, "a", "b", "uid"))
    assert await renamed_to(migrated) == {"sensor.a": None}
    assert await migrated.fetchval("SELECT count(*) FROM ha_entity_renames") == 1


# ── Registry sync ────────────────────────────────────────────────────────────


async def test_registry_sync_and_offline_rename(
    hass: HomeAssistant, migrated: asyncpg.Pool
) -> None:
    """Sync, rename while the exporter is off, and detect it on the next READY."""
    entry = MockConfigEntry(domain=DOMAIN)
    entry.add_to_hass(hass)
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "test", "uid", suggested_object_id="a")
    entities.async_update_entity("sensor.a", labels={"y", "x"})
    entities.async_get_or_create("switch", "test", "uid", suggested_object_id="a")
    exporter = await write(migrated, state(0, "a", 1))

    async def run_until_synced(entity_id: str) -> None:
        sync = RegistrySync(hass, entry, exporter, debounce=0.05, rename_poll=0.05)
        await sync.async_on_ready(migrated)
        async with asyncio.timeout(10):
            while not await migrated.fetchval(  # noqa: ASYNC110 - polling the DB
                "SELECT unique_id IS NOT NULL FROM ha_entity_metadata WHERE entity_id = $1",
                entity_id,
            ):
                await asyncio.sleep(0.05)
        await sync.stop()
        await exporter.flush()

    await run_until_synced("sensor.a")
    row = await migrated.fetchrow("SELECT * FROM ha_entity_metadata WHERE entity_id = 'sensor.a'")
    assert (row["unique_id"], row["platform"], row["labels"]) == ("uid", "test", ["x", "y"])
    assert row["is_numeric"] is True  # state-derived columns are left alone
    row = await migrated.fetchrow("SELECT * FROM ha_entity_metadata WHERE entity_id = 'switch.a'")
    assert (row["domain"], row["labels"]) == ("switch", [])
    assert await migrated.fetchval("SELECT count(*) FROM ha_entity_renames") == 0

    entities.async_update_entity("sensor.a", new_entity_id="sensor.b")
    await run_until_synced("sensor.b")
    [recorded] = await migrated.fetch("SELECT * FROM ha_entity_renames")
    assert (recorded["old_entity_id"], recorded["new_entity_id"]) == ("sensor.a", "sensor.b")
    assert (recorded["unique_id"], recorded["source"]) == ("uid", "registry_diff")
    assert (await renamed_to(migrated))["sensor.a"] == "sensor.b"

    # Nothing left to detect; a removal is marked and then not reported
    sync = RegistrySync(hass, entry, exporter)
    sync._pool = migrated
    await sync.async_detect_offline_renames(at(1))
    assert exporter.queue_size == 0

    unsub = sync.async_setup_listeners()
    entities.async_remove("sensor.b")
    await hass.async_block_till_done()
    await sync._sync_pending()
    unsub()
    assert await migrated.fetchval(
        "SELECT removed_at IS NOT NULL FROM ha_entity_metadata WHERE entity_id = 'sensor.b'"
    )
