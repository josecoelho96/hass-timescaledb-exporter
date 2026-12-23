"""Integration tests for entity renames and registry metadata (WP7)."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import asyncpg
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter.const import DOMAIN, Origin
from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.writer import (
    EntityRename,
    LifecycleEvent,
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


async def test_history_of_a_reused_id_starts_at_the_reuse(migrated: asyncpg.Pool) -> None:
    """a -> b, then a new entity takes a, which is later renamed to c."""
    await write(migrated, state(0, "a", 1), rename(1, "a", "b"), state(2, "a", 99))
    assert await values(migrated, "a") == [99]
    await write(migrated, rename(3, "a", "c", "new"), state(4, "c", 100))
    assert await values(migrated, "c") == [99, 100]
    assert await values(migrated, "b") == [1]


async def test_history_with_a_rename_recorded_twice(migrated: asyncpg.Pool) -> None:
    await write(
        migrated,
        state(0, "a", 1),
        rename(1, "a", "b"),
        state(1, "b", 2),
        rename(2, "a", "b"),
        state(3, "b", 3),
    )
    assert 1 in await values(migrated, "b")  # not cut off by the first of the two


async def test_aggregates_across_a_rename(migrated: asyncpg.Pool) -> None:
    """The README's query for the aggregates returns every sample of the rename's hour."""
    await write(
        migrated,
        *(state(m / 60, "a", 10) for m in range(0, 40, 10)),
        rename(40 / 60, "a", "b"),
        *(state(m / 60, "b", 20) for m in range(40, 120, 10)),
    )
    for cagg in ("ha_states_5min", "ha_states_hourly"):
        await migrated.execute(f"CALL refresh_continuous_aggregate('{cagg}', NULL, NULL)")
    readme = (Path(__file__).parents[2] / "README.md").read_text()
    query = readme.split("-- Hourly averages of an entity across renames")[1].split("```")[0]
    query = query.replace("sensor.living_room_temperature", "sensor.b").replace(
        "NOW() - INTERVAL '30 days'", "'2025-12-01'"
    )
    rows = await migrated.fetch(query)
    assert [(r["bucket"], round(r["avg_value"], 2)) for r in rows] == [
        (at(0), round((4 * 10 + 2 * 20) / 6, 2)),
        (at(1), 20),
    ]


async def test_a_late_rename_replaces_the_one_the_diff_recorded(migrated: asyncpg.Pool) -> None:
    """The rename was in a spool that couldn't be read when the diff ran."""
    diffed = replace(rename(5, "a", "b"), source="registry_diff")
    await write(migrated, state(0, "a", 1), state(2, "b", 2), diffed)
    await write(migrated, rename(1, "a", "b"))
    rows = await migrated.fetch("SELECT time, source FROM ha_entity_renames")
    assert [tuple(r) for r in rows] == [(at(1), "event")]
    assert await values(migrated, "b") == [1, 2]

    # Not if the entity was renamed in between: then both happened
    await write(migrated, rename(6, "b", "a"), replace(diffed, time=at(7)))
    await write(migrated, rename(1.5, "a", "b"))
    assert await migrated.fetchval("SELECT count(*) FROM ha_entity_renames") == 4


async def test_manual_rename_links_histories(migrated: asyncpg.Pool) -> None:
    """As the README describes for renames from before the upgrade."""
    await write(migrated, state(0, "a", 1), state(2, "b", 2))
    await migrated.execute(
        "INSERT INTO ha_entity_renames (time, old_entity_id, new_entity_id, source) "
        "VALUES ($1, 'sensor.a', 'sensor.b', 'manual')",
        at(1),
    )
    assert await values(migrated, "b") == [1, 2]


async def test_history_functions_allow_parallel_plans(migrated: asyncpg.Pool) -> None:
    rows = await migrated.fetch(
        "SELECT proparallel::text FROM pg_proc "
        "WHERE proname IN ('ha_entity_id_history', 'ha_current_entity_id')"
    )
    assert [r["proparallel"] for r in rows] == ["s", "s"]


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
        unsub = sync.async_setup_listeners()
        await sync.async_on_ready(migrated)
        async with asyncio.timeout(10):
            while not await migrated.fetchval(  # noqa: ASYNC110 - polling the DB
                "SELECT unique_id IS NOT NULL FROM ha_entity_metadata WHERE entity_id = $1",
                entity_id,
            ):
                await asyncio.sleep(0.05)
        await sync.stop()
        unsub()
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
    unsub = sync.async_setup_listeners()
    await sync.async_detect_offline_renames()
    assert exporter.queue_size == 0

    entities.async_remove("sensor.b")
    await hass.async_block_till_done()
    await sync._sync_pending()
    unsub()
    assert await migrated.fetchval(
        "SELECT removed_at IS NOT NULL FROM ha_entity_metadata WHERE entity_id = 'sensor.b'"
    )


class Runs:
    """Runs of the exporter against one registry and database."""

    def __init__(self, hass: HomeAssistant, pool: asyncpg.Pool) -> None:
        self.hass = hass
        self.pool = pool
        self.entry = MockConfigEntry(domain=DOMAIN)
        self.entry.add_to_hass(hass)
        self.entities = er.async_get(hass)

    def create(self, unique_id: str, name: str) -> None:
        self.entities.async_get_or_create("sensor", "test", unique_id, suggested_object_id=name)

    async def rename(self, old: str, new: str) -> None:
        self.entities.async_update_entity(f"sensor.{old}", new_entity_id=f"sensor.{new}")
        await self.hass.async_block_till_done()

    async def value(self, name: str, value: float, origin: Origin = Origin.LIVE) -> None:
        now = datetime.now(UTC)
        await write(
            self.pool, StateChange(now, f"sensor.{name}", str(value), value, {}, None, True, origin)
        )

    def start(self) -> None:
        self.exporter = TimescaleExporter(self.pool)
        self.sync = RegistrySync(self.hass, self.entry, self.exporter)
        self.unsub = self.sync.async_setup_listeners()

    async def ready(self) -> None:
        self.sync._pool = self.pool
        await self.exporter.flush()
        await self.sync.async_detect_offline_renames()
        await self.exporter.flush()
        await self.sync._sync_all()

    async def stop(self) -> None:
        """Stop before the debounced sync."""
        self.unsub()
        self.exporter.enqueue(LifecycleEvent(datetime.now(UTC), "exporter_stop", "test", {}))
        await self.exporter.flush()

    async def recorded(self) -> list[tuple[str, str]]:
        rows = await self.pool.fetch("SELECT * FROM ha_entity_renames ORDER BY time, id")
        return [(r["old_entity_id"].split(".")[1], r["new_entity_id"].split(".")[1]) for r in rows]


@pytest.fixture
def runs(hass: HomeAssistant, migrated: asyncpg.Pool) -> Runs:
    return Runs(hass, migrated)


async def test_states_before_ready_belong_to_an_offline_rename(runs: Runs) -> None:
    """So do states from before the start, which the startup snapshot records."""
    runs.create("uid", "a")
    runs.start()
    await runs.ready()
    await runs.value("a", 1)
    await runs.stop()
    await runs.rename("a", "b")
    await runs.value("b", 2, Origin.SNAPSHOT)  # set before this run started
    runs.start()
    await runs.value("b", 3)  # the database isn't ready yet
    await runs.ready()
    await runs.value("b", 4)
    assert await values(runs.pool, "b") == [1, 2, 3, 4]


@pytest.mark.parametrize("live", ["c", "a"])
async def test_offline_rename_then_live_rename_before_the_diff(runs: Runs, live: str) -> None:
    runs.create("uid", "a")
    runs.start()
    await runs.ready()
    await runs.value("a", 1)
    await runs.stop()
    await runs.rename("a", "b")
    runs.start()
    await runs.value("b", 2)
    await runs.rename("b", live)
    await runs.value(live, 3)
    await runs.ready()
    assert await runs.recorded() == [("a", "b"), ("b", live)]
    assert await values(runs.pool, live) == [1, 2, 3]


async def test_restart_right_after_an_id_changes_hands(runs: Runs) -> None:
    """The target's row still has its previous owner's unique id at the next start."""
    runs.create("old", "a")
    runs.create("new", "x")
    runs.start()
    await runs.ready()
    await runs.value("a", 1)
    await runs.value("x", 10)
    await runs.rename("a", "a_old")
    await runs.rename("x", "a")
    await runs.value("a_old", 2)
    await runs.value("a", 20)
    await runs.stop()
    runs.start()
    await runs.ready()
    assert await runs.recorded() == [("a", "a_old"), ("x", "a")]
    assert await values(runs.pool, "a_old") == [1, 2]
    assert await values(runs.pool, "a") == [10, 20]


async def test_offline_rename_after_an_unsynced_live_one(runs: Runs) -> None:
    runs.create("uid", "a")
    runs.start()
    await runs.ready()
    await runs.value("a", 1)
    await runs.rename("a", "b")
    await runs.stop()
    await runs.rename("b", "c")
    for _ in range(2):  # and it's recorded once
        runs.start()
        await runs.ready()
        await runs.stop()
    assert await runs.recorded() == [("a", "b"), ("b", "c")]
    assert await values(runs.pool, "c") == [1]


async def test_full_sync_marks_unseen_removals(runs: Runs) -> None:
    runs.create("uid", "a")
    runs.create("kept", "kept")
    runs.start()
    await runs.ready()
    await runs.stop()
    runs.entities.async_remove("sensor.a")
    await runs.rename("kept", "moved")
    runs.start()
    await runs.ready()
    rows = await runs.pool.fetch("SELECT entity_id, removed_at, renamed_to FROM ha_entity_metadata")
    assert {r["entity_id"] for r in rows if r["removed_at"]} == {"sensor.a"}
    await runs.stop()

    # Registered again under another id: not a rename
    runs.entities.deleted_entities.clear()
    runs.create("uid", "again")
    runs.start()
    await runs.ready()
    assert await runs.recorded() == [("kept", "moved")]


async def test_sync_restores_a_renamed_to_it_cleared(runs: Runs) -> None:
    """The rename is written between building the sync's rows and running it."""
    runs.create("uid", "a")
    runs.start()
    await runs.ready()
    stale = runs.sync._registry_rows(None)
    await runs.rename("a", "b")
    await runs.exporter.flush()
    with patch.object(runs.sync, "_registry_rows", return_value=stale):
        await runs.sync._sync_pending()
    assert (await renamed_to(runs.pool))["sensor.a"] == "sensor.b"


async def test_seen_dates_start_with_the_first_state(runs: Runs) -> None:
    runs.create("uid", "a")
    runs.start()
    await runs.ready()
    seen = "SELECT first_seen, last_seen FROM ha_entity_metadata WHERE entity_id = 'sensor.a'"
    assert tuple(await runs.pool.fetchrow(seen)) == (None, None)
    await runs.value("a", 1)
    first, last = await runs.pool.fetchrow(seen)
    assert first is not None and first == last
    await runs.value("a", 2)
    assert (await runs.pool.fetchrow(seen))["first_seen"] == first


async def test_registry_diff_follows_renames_with_wrong_times(runs: Runs) -> None:
    """a -> b -> c, but the clock was wrong during the first: c is still the last id."""
    runs.create("uid", "c")
    await write(runs.pool, rename(5, "a", "b"), rename(1, "b", "c"))
    runs.start()
    await runs.ready()
    assert await runs.recorded() == [("b", "c"), ("a", "b")]


async def test_rename_and_new_unique_id_at_once(runs: Runs) -> None:
    """renamed_to is restored though the stored row has the old unique id."""
    runs.create("1", "a")
    runs.start()
    await runs.ready()
    stale = runs.sync._registry_rows(None)
    runs.entities.async_update_entity("sensor.a", new_entity_id="sensor.b", new_unique_id="2")
    await runs.hass.async_block_till_done()
    await runs.exporter.flush()
    with patch.object(runs.sync, "_registry_rows", return_value=stale):
        await runs.sync._sync_pending()
    assert (await renamed_to(runs.pool))["sensor.a"] == "sensor.b"


async def test_unregistered_entity_takes_over_an_id(runs: Runs) -> None:
    """It doesn't keep the platform, area and so on of the id's previous owner."""
    runs.create("uid", "a")
    runs.start()
    await runs.ready()
    await runs.value("a", 1)
    await runs.rename("a", "b")
    await runs.exporter.flush()
    runs.hass.states.async_set("sensor.a", "2")
    await runs.sync._sync_all()
    row = await runs.pool.fetchrow("SELECT * FROM ha_entity_metadata WHERE entity_id = 'sensor.a'")
    assert (row["unique_id"], row["platform"], row["labels"], row["renamed_to"]) == (None,) * 4
    assert row["last_seen"] is not None


async def test_very_long_unique_id(runs: Runs) -> None:
    """Longer than an index entry can be."""
    unique_id = "".join(chr(0x4E00 + (i * 7919) % 20000) for i in range(5000))
    runs.create(unique_id, "a")
    runs.start()
    await runs.ready()
    assert await runs.pool.fetchval("SELECT unique_id FROM ha_entity_metadata") == unique_id
