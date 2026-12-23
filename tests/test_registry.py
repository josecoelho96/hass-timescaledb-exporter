"""Unit tests for entity renames and registry metadata (WP7)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from homeassistant.const import EVENT_HOMEASSISTANT_STARTED
from homeassistant.core import CoreState, HomeAssistant, callback
from homeassistant.helpers import (
    area_registry as ar,
    device_registry as dr,
    entity_registry as er,
)
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter import registry as registry_module
from custom_components.timescaledb_exporter.const import DOMAIN
from custom_components.timescaledb_exporter.db.sql import (
    CLEAR_REGISTRY_METADATA_SQL,
    LAST_RUN_END_SQL,
    LAST_STATE_BETWEEN_SQL,
    MARK_MISSING_REMOVED_SQL,
    MARK_REMOVED_SQL,
    RESTORE_RENAMED_TO_SQL,
    SELECT_REGISTRY_IDS_SQL,
    UPSERT_REGISTRY_METADATA_SQL,
)
from custom_components.timescaledb_exporter.db.writer import EntityRename, TimescaleExporter
from custom_components.timescaledb_exporter.registry import RegistrySync

LAST_STOP = datetime(2026, 1, 1, tzinfo=UTC)


class FakeDB:
    """A mock pool that serves stored unique ids and records the sync writes."""

    def __init__(self) -> None:
        self.stored: list[dict[str, str]] = []
        self.synced: list[dict[str, tuple[Any, ...]]] = []  # one dict per upsert
        self.removed: list[str] = []
        self.calls: list[str] = []
        self.errors: list[Exception] = []  # raised by the next upserts
        self.on_fetch: Any = None
        self.last_run: dict[str, datetime | None] = {"last_event": LAST_STOP, "last_rename": None}
        self.last_state: datetime | None = None
        self.cleared: list[list[str]] = []
        self.missing_checked: list[set[tuple[str, ...]]] = []  # registry keys sent

        conn = MagicMock()
        conn.fetch = AsyncMock(side_effect=self._fetch)
        conn.execute = AsyncMock(side_effect=self._execute)
        conn.fetchrow = AsyncMock(side_effect=self._fetchrow)
        conn.fetchval = AsyncMock(side_effect=self._fetchval)
        ctx = MagicMock()
        ctx.__aenter__ = AsyncMock(return_value=conn)
        ctx.__aexit__ = AsyncMock(return_value=False)
        self.pool = MagicMock()
        self.pool.acquire.return_value = ctx

    def store(self, entity_id: str, platform: str, unique_id: str) -> None:
        self.stored.append({"entity_id": entity_id, "platform": platform, "unique_id": unique_id})

    async def _fetchrow(self, sql: str, *_: Any, **__: Any) -> dict[str, datetime | None]:
        assert sql == LAST_RUN_END_SQL
        return self.last_run

    async def _fetchval(self, sql: str, *_: Any, **__: Any) -> datetime | None:
        assert sql == LAST_STATE_BETWEEN_SQL
        return self.last_state

    async def _fetch(self, sql: str, *_: Any, **__: Any) -> list[dict[str, str]]:
        assert sql == SELECT_REGISTRY_IDS_SQL
        self.calls.append("diff")
        rows = list(self.stored)
        if self.on_fetch:
            self.on_fetch()
        return rows

    async def _execute(self, sql: str, *args: Any, **_: Any) -> str:
        if sql == MARK_REMOVED_SQL:
            self.removed += args[0]
            return "UPDATE 1"
        if sql == RESTORE_RENAMED_TO_SQL:
            return "UPDATE 0"
        if sql == CLEAR_REGISTRY_METADATA_SQL:
            self.cleared.append(args[0])
            return "UPDATE 0"
        if sql == MARK_MISSING_REMOVED_SQL:
            self.missing_checked.append(set(zip(*args[:3], strict=True)))
            return "UPDATE 0"
        assert sql == UPSERT_REGISTRY_METADATA_SQL
        self.calls.append("sync")
        if self.errors:
            raise self.errors.pop(0)
        self.synced.append({row[0]: row[1:] for row in zip(*args, strict=True)})
        return f"INSERT 0 {len(args[0])}"


@pytest.fixture
def db() -> FakeDB:
    return FakeDB()


@pytest.fixture
def exporter() -> TimescaleExporter:
    """An exporter without a pool: it only queues."""
    return TimescaleExporter(None, excluded_domains=["sensor"])


@pytest.fixture
def entry(hass: HomeAssistant) -> MockConfigEntry:
    entry = MockConfigEntry(domain=DOMAIN)
    entry.add_to_hass(hass)
    return entry


@pytest.fixture
async def sync(
    hass: HomeAssistant, entry: MockConfigEntry, exporter: TimescaleExporter
) -> AsyncIterator[RegistrySync]:
    sync = RegistrySync(hass, entry, exporter, debounce=0.02, rename_poll=0.01)
    unsub = sync.async_setup_listeners()
    with patch.object(registry_module, "backoff_delay", return_value=0):
        yield sync
        unsub()
        await sync.stop()


def renames(exporter: TimescaleExporter) -> list[EntityRename]:
    return [item for item in exporter._queue if isinstance(item, EntityRename)]


def restart(sync: RegistrySync, db: FakeDB) -> None:
    """Make the registry changes so far count as made before this run."""
    sync._pool = db.pool
    sync._take_snapshot()
    sync._own_renames = []
    sync._exporter._queue.clear()


async def wait_for(predicate: Any) -> None:
    async with asyncio.timeout(5):
        while not predicate():  # noqa: ASYNC110 - polling mocks
            await asyncio.sleep(0.005)


# ── Live renames ─────────────────────────────────────────────────────────────


async def test_rename_event_enqueues_entity_rename(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter
) -> None:
    """A rename is queued, even for an excluded domain and with the DB down."""
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "mqtt", "uid", suggested_object_id="a")
    fired: list[datetime] = []
    hass.bus.async_listen(
        er.EVENT_ENTITY_REGISTRY_UPDATED, callback(lambda event: fired.append(event.time_fired))
    )
    entities.async_update_entity("sensor.a", new_entity_id="sensor.b")
    await hass.async_block_till_done()

    [rename] = renames(exporter)
    assert (rename.old, rename.new) == ("sensor.a", "sensor.b")
    assert (rename.unique_id, rename.platform, rename.source) == ("uid", "mqtt", "event")
    assert rename.time == fired[0]  # not when the listener got to run
    assert exporter.has_unwritten_renames


async def test_other_entity_updates_enqueue_nothing(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter
) -> None:
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "mqtt", "uid", suggested_object_id="a")
    entities.async_update_entity("sensor.a", name="New name")
    entities.async_remove("sensor.a")
    await hass.async_block_till_done()
    assert exporter.queue_size == 0
    assert not exporter.has_unwritten_renames


# ── Offline renames ──────────────────────────────────────────────────────────


async def test_registry_diff_detects_offline_rename(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "mqtt", "1", suggested_object_id="new")
    entities.async_get_or_create("sensor", "mqtt", "2", suggested_object_id="same")
    db.store("sensor.old", "mqtt", "1")
    db.store("sensor.same", "mqtt", "2")
    db.store("sensor.gone", "mqtt", "3")
    restart(sync, db)

    await sync.async_detect_offline_renames()

    assert renames(exporter) == [
        EntityRename(
            LAST_STOP + timedelta(microseconds=1),
            "sensor.old",
            "sensor.new",
            "1",
            "mqtt",
            "registry_diff",
        )
    ]


async def test_registry_diff_ignores_same_unique_id_in_another_domain(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    """Unique ids are only unique per domain and platform."""
    entities = er.async_get(hass)
    for domain in ("sensor", "switch"):
        entities.async_get_or_create(domain, "mqtt", "1", suggested_object_id="plug")
        db.store(f"{domain}.plug", "mqtt", "1")
    restart(sync, db)

    await sync.async_detect_offline_renames()
    assert renames(exporter) == []


async def test_registry_diff_waits_for_unwritten_renames(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    """A rename still in the queue isn't recorded again by the diff."""
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "mqtt", "1", suggested_object_id="a")
    db.store("sensor.a", "mqtt", "1")
    entities.async_update_entity("sensor.a", new_entity_id="sensor.b")
    await hass.async_block_till_done()

    await sync.async_on_ready(db.pool)
    await asyncio.sleep(0.05)
    assert db.calls == []  # neither diffed nor synced

    exporter._queue.clear()  # written: the old id is marked as renamed
    db.stored.clear()
    await wait_for(lambda: db.synced)
    assert db.calls[:2] == ["diff", "sync"]
    assert renames(exporter) == []


async def test_registry_diff_waits_for_spooled_renames(
    sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    exporter._spool = MagicMock(pending_records=1)
    await sync.async_on_ready(db.pool)
    await asyncio.sleep(0.03)
    assert db.calls == []
    exporter._spool.pending_records = 0
    await wait_for(lambda: "diff" in db.calls)
    exporter._spool = None


async def test_registry_diff_when_unique_ids_move(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    """An integration gave a a new unique id, and a's old one to b. Neither was renamed."""
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "test", "1", suggested_object_id="a")
    db.store("sensor.a", "test", "1")
    entities.async_update_entity("sensor.a", new_unique_id="2")
    entities.async_get_or_create("sensor", "test", "1", suggested_object_id="b")
    restart(sync, db)
    await sync.async_detect_offline_renames()
    assert renames(exporter) == []


async def test_live_renames_stay_in_order_when_the_clock_goes_back(
    sync: RegistrySync, exporter: TimescaleExporter
) -> None:
    for hours, old, new in ((2, "a", "b"), (1, "b", "c")):
        event = MagicMock(
            data={
                "action": "update",
                "entity_id": f"sensor.{new}",
                "old_entity_id": f"sensor.{old}",
                "changes": {"entity_id": f"sensor.{old}"},
            },
            time_fired=LAST_STOP + timedelta(hours=hours),
        )
        sync._entity_updated(event)
    first, second = renames(exporter)
    assert (second.old, second.new) == ("sensor.b", "sensor.c")
    assert second.time == first.time + timedelta(microseconds=1)


async def test_sync_after_startup_clears_unregistered_entities(
    hass: HomeAssistant, entry: MockConfigEntry, exporter: TimescaleExporter, db: FakeDB
) -> None:
    """States set up during startup can come after the first full sync."""
    hass.set_state(CoreState.starting)
    sync = RegistrySync(hass, entry, exporter, debounce=0.02, rename_poll=0.01)
    unsub = sync.async_setup_listeners()
    await sync.async_on_ready(db.pool)
    await wait_for(lambda: db.calls)
    await asyncio.sleep(0.05)
    assert db.cleared == []
    hass.states.async_set("sensor.yaml", "1")
    hass.set_state(CoreState.running)
    hass.bus.async_fire(EVENT_HOMEASSISTANT_STARTED)
    await wait_for(lambda: db.cleared)
    assert db.cleared == [["sensor.yaml"]]
    unsub()
    await sync.stop()


async def test_registry_diff_waits_for_the_spool_scan(
    sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    scanned = asyncio.Event()

    async def _scan() -> None:
        await scanned.wait()

    sync.spool_load = asyncio.create_task(_scan())
    await sync.async_on_ready(db.pool)
    await asyncio.sleep(0.03)
    assert db.calls == []
    scanned.set()
    await wait_for(lambda: "diff" in db.calls)


async def test_registry_diff_looks_again_after_a_live_rename(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    """A rename that happens while the stored ids are read isn't recorded twice."""
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "mqtt", "1", suggested_object_id="a")
    db.store("sensor.a", "mqtt", "1")

    def _rename_and_write() -> None:
        db.on_fetch = None
        entities.async_update_entity("sensor.a", new_entity_id="sensor.b")
        exporter._queue.clear()
        db.stored.clear()

    db.on_fetch = _rename_and_write
    restart(sync, db)
    await sync.async_detect_offline_renames()
    assert db.calls == ["diff", "diff"]
    assert renames(exporter) == []


@pytest.mark.parametrize(
    ("last_event", "last_state", "last_rename", "expected"),
    [
        (1, None, 0, 1),
        (1, 2, None, 2),  # it crashed: no stop marker after its last state
        (1, None, 3, 3),  # the clock went back
    ],
)
async def test_offline_rename_is_dated_when_the_last_run_ended(
    hass: HomeAssistant,
    sync: RegistrySync,
    exporter: TimescaleExporter,
    db: FakeDB,
    last_event: int,
    last_state: int | None,
    last_rename: int | None,
    expected: int,
) -> None:
    def at(hours: int | None) -> datetime | None:
        return None if hours is None else LAST_STOP + timedelta(hours=hours)

    er.async_get(hass).async_get_or_create("sensor", "mqtt", "1", suggested_object_id="new")
    db.store("sensor.old", "mqtt", "1")
    db.last_run = {"last_event": at(last_event), "last_rename": at(last_rename)}
    db.last_state = at(last_state)
    restart(sync, db)
    await sync.async_detect_offline_renames()
    [rename] = renames(exporter)
    assert rename.time == at(expected) + timedelta(microseconds=1)


async def test_registry_diff_uses_the_registry_at_the_start(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    """a -> b offline, then b -> c live before the diff: a -> b is recorded, not a -> c."""
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "mqtt", "1", suggested_object_id="b")
    db.store("sensor.a", "mqtt", "1")
    restart(sync, db)
    entities.async_update_entity("sensor.b", new_entity_id="sensor.c")
    await hass.async_block_till_done()
    exporter._queue.clear()  # written
    await sync.async_detect_offline_renames()
    assert [(r.old, r.new) for r in renames(exporter)] == [("sensor.a", "sensor.b")]


async def test_registry_diff_runs_once_per_run(
    hass: HomeAssistant, sync: RegistrySync, db: FakeDB
) -> None:
    """The listeners see later renames, so a second READY only syncs."""
    er.async_get(hass).async_get_or_create("sensor", "test", "1")
    for i in (1, 2):
        await sync.async_on_ready(db.pool)
        await wait_for(lambda n=i: len(db.synced) == n)
    assert db.calls.count("diff") == 1


async def test_registry_diff_skips_unique_ids_that_look_the_same(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    """Home Assistant keeps 123 and "123" as two entries."""
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "test", 123, suggested_object_id="power")
    entities.async_get_or_create("sensor", "test", "123", suggested_object_id="power_2")
    db.store("sensor.power", "test", "123")
    db.store("sensor.power_2", "test", "123")
    restart(sync, db)
    await sync.async_detect_offline_renames()
    assert renames(exporter) == []


async def test_ready_again_does_not_swallow_its_cancellation(
    sync: RegistrySync, db: FakeDB
) -> None:
    """The supervisor stops while its second READY waits for the old task to end."""
    cancelled, release = asyncio.Event(), asyncio.Event()

    async def _slow_to_cancel() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            await release.wait()
            raise

    old = sync._task = asyncio.create_task(_slow_to_cancel())
    await asyncio.sleep(0)
    ready = asyncio.create_task(sync.async_on_ready(db.pool))
    async with asyncio.timeout(5):
        await cancelled.wait()
        ready.cancel()
        with pytest.raises(asyncio.CancelledError):
            await ready
        assert not old.done()
        release.set()
        await sync.stop()  # still knows the old task
    assert old.cancelled()


# ── Metadata sync ────────────────────────────────────────────────────────────


async def test_full_sync_derives_registry_metadata(
    hass: HomeAssistant, sync: RegistrySync, entry: MockConfigEntry, db: FakeDB
) -> None:
    """The entity's own area wins over its device's; labels are sorted."""
    areas = ar.async_get(hass)
    kitchen, office = areas.async_create("Kitchen"), areas.async_create("Office")
    device = dr.async_get(hass).async_get_or_create(
        config_entry_id=entry.entry_id, identifiers={("test", "1")}
    )
    dr.async_get(hass).async_update_device(device.id, area_id=kitchen.id)
    entities = er.async_get(hass)
    for name in ("own", "device"):
        entities.async_get_or_create(
            "sensor",
            "test",
            name,
            suggested_object_id=name,
            device_id=device.id,
            original_name=name,  # required for an area of its own
        )
    entities.async_get_or_create("light", "test", "bare", suggested_object_id="bare")
    entities.async_update_entity("sensor.own", area_id=office.id, labels={"b", "a"})

    await sync.async_on_ready(db.pool)
    await wait_for(lambda: db.synced)

    rows = db.synced[0]
    assert rows["sensor.device"] == (
        "sensor", "device", "test", device.id, kitchen.id, "Kitchen", "[]",
    )  # fmt: skip
    assert rows["sensor.own"][4:6] == (office.id, "Office")
    assert json.loads(rows["sensor.own"][6]) == ["a", "b"]
    assert rows["light.bare"] == ("light", "bare", "test", None, None, None, "[]")

    await wait_for(lambda: db.missing_checked)
    assert db.missing_checked == [
        {("sensor", "test", "own"), ("sensor", "test", "device"), ("light", "test", "bare")}
    ]


async def _ready(sync: RegistrySync, db: FakeDB) -> None:
    await sync.async_on_ready(db.pool)
    await wait_for(lambda: db.synced)
    await asyncio.sleep(0.06)  # changes made before the full sync
    db.synced.clear()


async def test_device_area_change_triggers_sync(
    hass: HomeAssistant, sync: RegistrySync, entry: MockConfigEntry, db: FakeDB
) -> None:
    devices, entities = dr.async_get(hass), er.async_get(hass)
    device = devices.async_get_or_create(
        config_entry_id=entry.entry_id, identifiers={("test", "1")}
    )
    entities.async_get_or_create(
        "sensor", "test", "1", suggested_object_id="a", device_id=device.id
    )
    entities.async_get_or_create("sensor", "test", "2", suggested_object_id="other")
    await _ready(sync, db)

    area = ar.async_get(hass).async_create("Kitchen")
    devices.async_update_device(device.id, name_by_user="No area change")
    devices.async_update_device(device.id, area_id=area.id)
    await wait_for(lambda: db.synced)
    assert list(db.synced[0]) == ["sensor.a"]
    assert db.synced[0]["sensor.a"][4:6] == (area.id, "Kitchen")

    # Renaming the area refreshes the entities in it through their device
    db.synced.clear()
    ar.async_get(hass).async_update(area.id, name="Cuisine")
    await wait_for(lambda: db.synced)
    assert list(db.synced[0]) == ["sensor.a"]
    assert db.synced[0]["sensor.a"][5] == "Cuisine"


@pytest.mark.skipif(
    not hasattr(dr, "async_get_effective_area_id"), reason="needs Home Assistant 2026.9"
)
async def test_child_device_inherits_the_area(
    hass: HomeAssistant, sync: RegistrySync, entry: MockConfigEntry, db: FakeDB
) -> None:
    devices, areas = dr.async_get(hass), ar.async_get(hass)
    kitchen, office = areas.async_create("Kitchen"), areas.async_create("Office")
    parent = devices.async_get_or_create(
        config_entry_id=entry.entry_id, identifiers={("test", "parent")}
    )
    devices.async_update_device(parent.id, area_id=kitchen.id)
    child = devices.async_get_or_create_child(
        config_entry_id=entry.entry_id,
        identifiers={("test", "child")},
        parent_device_id=parent.id,
        name="Outlet",
    )
    er.async_get(hass).async_get_or_create(
        "sensor", "test", "1", suggested_object_id="a", device_id=child.id
    )
    await sync.async_on_ready(db.pool)
    await wait_for(lambda: db.synced)
    assert db.synced[0]["sensor.a"][4:6] == (kitchen.id, "Kitchen")

    await asyncio.sleep(0.06)
    db.synced.clear()
    devices.async_update_device(parent.id, area_id=office.id)
    await wait_for(lambda: db.synced)
    assert db.synced[0]["sensor.a"][4:6] == (office.id, "Office")


async def test_changes_are_coalesced_and_removals_marked(
    hass: HomeAssistant, sync: RegistrySync, db: FakeDB
) -> None:
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "test", "0", suggested_object_id="gone")
    await _ready(sync, db)

    for i in range(3):
        entities.async_get_or_create("sensor", "test", f"n{i}", suggested_object_id=f"n{i}")
    entities.async_update_entity("sensor.n0", new_entity_id="sensor.renamed")
    entities.async_remove("sensor.gone")
    await wait_for(lambda: db.removed)

    assert [list(rows) for rows in db.synced] == [["sensor.n1", "sensor.n2", "sensor.renamed"]]
    assert db.removed == ["sensor.gone"]


async def test_failed_sync_is_retried(hass: HomeAssistant, sync: RegistrySync, db: FakeDB) -> None:
    """An outage doesn't make the supervisor READY again, so a sync retries itself."""
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "test", "0", suggested_object_id="first")
    await _ready(sync, db)

    db.errors = [OSError("down"), OSError("down")]
    entities.async_get_or_create("sensor", "test", "1", suggested_object_id="a")
    await wait_for(lambda: db.synced)
    assert list(db.synced[0]) == ["sensor.a"]
