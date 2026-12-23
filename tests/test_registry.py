"""Unit tests for entity renames and registry metadata (WP7)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from homeassistant.core import HomeAssistant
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
    MARK_REMOVED_SQL,
    SELECT_REGISTRY_IDS_SQL,
    UPSERT_REGISTRY_METADATA_SQL,
)
from custom_components.timescaledb_exporter.db.writer import EntityRename, TimescaleExporter
from custom_components.timescaledb_exporter.registry import RegistrySync

READY_AT = datetime(2026, 1, 1, tzinfo=UTC)


class FakeDB:
    """A mock pool that serves stored unique ids and records the sync writes."""

    def __init__(self) -> None:
        self.stored: list[dict[str, str]] = []
        self.synced: list[dict[str, tuple[Any, ...]]] = []  # one dict per upsert
        self.removed: list[str] = []
        self.calls: list[str] = []
        self.errors: list[Exception] = []  # raised by the next upserts
        self.on_fetch: Any = None

        conn = MagicMock()
        conn.fetch = AsyncMock(side_effect=self._fetch)
        conn.execute = AsyncMock(side_effect=self._execute)
        ctx = MagicMock()
        ctx.__aenter__ = AsyncMock(return_value=conn)
        ctx.__aexit__ = AsyncMock(return_value=False)
        self.pool = MagicMock()
        self.pool.acquire.return_value = ctx

    def store(self, entity_id: str, platform: str, unique_id: str) -> None:
        self.stored.append({"entity_id": entity_id, "platform": platform, "unique_id": unique_id})

    async def _fetch(self, sql: str, **_: Any) -> list[dict[str, str]]:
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
    entities.async_update_entity("sensor.a", new_entity_id="sensor.b")
    await hass.async_block_till_done()

    [rename] = renames(exporter)
    assert (rename.old, rename.new) == ("sensor.a", "sensor.b")
    assert (rename.unique_id, rename.platform, rename.source) == ("uid", "mqtt", "event")
    assert rename.time.tzinfo is not None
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
    sync._pool = db.pool

    await sync.async_detect_offline_renames(READY_AT)

    assert renames(exporter) == [
        EntityRename(READY_AT, "sensor.old", "sensor.new", "1", "mqtt", "registry_diff")
    ]


async def test_registry_diff_ignores_same_unique_id_in_another_domain(
    hass: HomeAssistant, sync: RegistrySync, exporter: TimescaleExporter, db: FakeDB
) -> None:
    """Unique ids are only unique per domain and platform."""
    entities = er.async_get(hass)
    for domain in ("sensor", "switch"):
        entities.async_get_or_create(domain, "mqtt", "1", suggested_object_id="plug")
        db.store(f"{domain}.plug", "mqtt", "1")
    sync._pool = db.pool

    await sync.async_detect_offline_renames(READY_AT)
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
    sync._pool = db.pool
    await sync.async_detect_offline_renames(READY_AT)
    assert db.calls == ["diff", "diff"]
    assert renames(exporter) == []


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
