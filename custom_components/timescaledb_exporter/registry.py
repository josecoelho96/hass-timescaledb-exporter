"""Entity registry: renames and metadata enrichment (WP7).

Three jobs:

- **Live renames** (7.2): an entity_id change is queued as an ``EntityRename``,
  so it's spooled and durable like a state change. The writer also sets
  ``ha_entity_metadata.renamed_to`` when it writes one.
- **Offline renames** (7.3): on every READY, the registry is compared with the
  ``unique_id`` values stored in ``ha_entity_metadata``. A rename made while the
  exporter wasn't running is recorded with ``source = 'registry_diff'`` and the
  time of the READY, which is only approximate: nobody saw the real one.
- **Metadata** (7.4): registry data (device, area, labels, ...) is written to
  ``ha_entity_metadata``, for all entries on every READY and then for the entries
  affected by registry changes. These are direct writes, not queue items.

Order matters: the diff needs the stored unique ids as the previous run left
them, so nothing is synced before the diff is done. The diff in turn waits until
earlier renames (queued, or spooled by a previous run) are written, or it would
record them a second time with a later time.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable
import contextlib
from datetime import datetime
import logging
from typing import TYPE_CHECKING, Any

from homeassistant.core import Event, HomeAssistant, callback, split_entity_id
from homeassistant.helpers import (
    area_registry as ar,
    device_registry as dr,
    entity_registry as er,
)
from homeassistant.util import dt as dt_util

from .db.serialize import json_dumps, sanitize_text
from .db.sql import (
    MARK_REMOVED_SQL,
    SELECT_REGISTRY_IDS_SQL,
    UPSERT_REGISTRY_METADATA_SQL,
)
from .db.writer import (
    EXPECTED_TRANSIENT_ERRORS,
    STATEMENT_TIMEOUT,
    EntityRename,
    TimescaleExporter,
    backoff_delay,
)

if TYPE_CHECKING:
    import asyncpg
    from homeassistant.config_entries import ConfigEntry

_LOGGER = logging.getLogger(__name__)

SYNC_DEBOUNCE = 5.0  # seconds; registry changes within this window share one sync
RENAME_POLL = 1.0  # seconds between checks that earlier renames are written


class RegistrySync:
    """Record entity renames and keep the registry columns of the metadata current."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        exporter: TimescaleExporter,
        *,
        debounce: float = SYNC_DEBOUNCE,
        rename_poll: float = RENAME_POLL,
    ) -> None:
        """Initialize; register ``async_on_ready`` as a supervisor ready callback."""
        self._hass = hass
        self._entry = entry
        self._exporter = exporter
        self._debounce = debounce
        self._rename_poll = rename_poll
        # The task that scans the disk spool; until it's done, renames spooled by
        # an earlier run aren't known.
        self.spool_load: asyncio.Task[None] | None = None
        self._task: asyncio.Task[None] | None = None
        self._pool: asyncpg.Pool | None = None
        self._changed = asyncio.Event()
        self._pending: set[str] = set()  # entity_ids whose metadata needs a refresh
        self._removed: dict[str, datetime] = {}  # entity_id -> when it was removed
        self._live_renames = 0  # rename events seen

    # ── Lifecycle ───────────────────────────────────────────────────────────

    @callback
    def async_setup_listeners(self) -> Callable[[], None]:
        """Listen for registry changes. Returns an unsubscribe callback."""
        bus = self._hass.bus
        unsubs = [
            bus.async_listen(er.EVENT_ENTITY_REGISTRY_UPDATED, self._entity_updated),
            bus.async_listen(dr.EVENT_DEVICE_REGISTRY_UPDATED, self._device_updated),
            bus.async_listen(ar.EVENT_AREA_REGISTRY_UPDATED, self._area_updated),
        ]

        @callback
        def _unsubscribe() -> None:
            for unsub in unsubs:
                unsub()

        return _unsubscribe

    async def async_on_ready(self, pool: asyncpg.Pool) -> None:
        """Supervisor ready callback: (re)start the diff and sync in the background."""
        await self.stop()
        self._pool = pool
        self._task = self._entry.async_create_background_task(
            self._hass, self._run(dt_util.utcnow()), "timescaledb_exporter registry sync"
        )

    async def stop(self) -> None:
        """Cancel the background task. The next READY's full sync catches up."""
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _run(self, ready_at: datetime) -> None:
        """Detect offline renames, sync everything, then sync changes as they come."""
        await self._until_done(lambda: self.async_detect_offline_renames(ready_at))
        await self._until_done(self._sync_all)
        while True:
            await self._changed.wait()
            await asyncio.sleep(self._debounce)
            await self._until_done(self._sync_pending)

    async def _until_done(self, step: Callable[[], Awaitable[None]]) -> None:
        """Run ``step``, retrying with backoff until it succeeds.

        An outage doesn't make the supervisor READY again (the pool reconnects by
        itself), so a failed sync has to be retried here.
        """
        attempt = 0
        while True:
            try:
                await step()
            except Exception as err:
                attempt += 1
                expected = isinstance(err, EXPECTED_TRANSIENT_ERRORS)
                if attempt == 1:
                    _LOGGER.warning(
                        "Couldn't sync the entity registry to TimescaleDB (%r); retrying",
                        err,
                        exc_info=not expected,
                    )
                else:
                    _LOGGER.debug("Registry sync attempt %d failed: %r", attempt, err)
                await asyncio.sleep(backoff_delay(attempt))
            else:
                if attempt:
                    _LOGGER.info("Synced the entity registry after %d failed attempt(s)", attempt)
                return

    # ── Registry events ─────────────────────────────────────────────────────

    @callback
    def _entity_updated(self, event: Event[er.EventEntityRegistryUpdatedData]) -> None:
        """Queue a rename, or schedule a metadata refresh.

        The exclusion filters don't apply: a rename can move an entity into or
        out of an excluded pattern.
        """
        data: dict[str, Any] = dict(event.data)
        entity_id: str = data["entity_id"]
        if data["action"] == "remove":
            self._removed[entity_id] = dt_util.utcnow()
            self._changed.set()
            return

        old_entity_id: str | None = data.get("old_entity_id")
        if old_entity_id is not None and old_entity_id != entity_id:
            self._live_renames += 1
            entry = er.async_get(self._hass).async_get(entity_id)
            self._exporter.enqueue(
                EntityRename(
                    time=dt_util.utcnow(),
                    old=old_entity_id,
                    new=entity_id,
                    unique_id=_unique_id(entry) if entry else None,
                    platform=entry.platform if entry else None,
                    source="event",
                )
            )
        # After a rename too: the new id needs its unique_id stored, or a later
        # offline rename of it couldn't be detected.
        self._schedule((entity_id,))

    @callback
    def _device_updated(self, event: Event[dr.EventDeviceRegistryUpdatedData]) -> None:
        """Refresh a device's entities when its area changes."""
        data: dict[str, Any] = dict(event.data)
        if data["action"] != "update" or "area_id" not in data["changes"]:
            return
        entries = er.async_entries_for_device(
            er.async_get(self._hass), data["device_id"], include_disabled_entities=True
        )
        self._schedule(entry.entity_id for entry in entries)

    @callback
    def _area_updated(self, event: Event[ar.EventAreaRegistryUpdatedData]) -> None:
        """Refresh an area's entities when it's renamed.

        Removing an area also updates its devices and entities, which fire their
        own events.
        """
        if event.data["action"] != "update":
            return
        area_id = event.data["area_id"]
        devices = dr.async_get(self._hass)
        self._schedule(
            entry.entity_id
            for entry in er.async_get(self._hass).entities.values()
            if _area_id(entry, devices) == area_id
        )

    @callback
    def _schedule(self, entity_ids: Iterable[str]) -> None:
        self._pending.update(entity_ids)
        if self._pending:
            self._changed.set()

    # ── Offline renames ─────────────────────────────────────────────────────

    async def async_detect_offline_renames(self, when: datetime) -> None:
        """Record renames made while the exporter wasn't running, dated ``when``."""
        assert self._pool is not None
        while True:
            await self._wait_renames_written()
            seen = self._live_renames
            async with self._pool.acquire() as conn:
                rows = await conn.fetch(SELECT_REGISTRY_IDS_SQL, timeout=STATEMENT_TIMEOUT)
            if seen == self._live_renames:
                break  # else a live rename may be missing from rows: look again

        # Home Assistant's unique ids are unique per domain and platform: two
        # entities of one platform in different domains can share one. A rename
        # never changes the domain.
        current = {
            _key(e.entity_id, sanitize_text(e.platform), _unique_id(e)): e.entity_id
            for e in er.async_get(self._hass).entities.values()
        }
        for row in rows:
            old = row["entity_id"]
            new = current.get(_key(old, row["platform"], row["unique_id"]))
            if new is None or new == old:
                continue
            _LOGGER.info("Entity %s was renamed to %s while the exporter wasn't running", old, new)
            # One time for all of them, so chains (a -> b, b -> c) resolve correctly.
            self._exporter.enqueue(
                EntityRename(
                    time=when,
                    old=old,
                    new=new,
                    unique_id=row["unique_id"],
                    platform=row["platform"],
                    source="registry_diff",
                )
            )

    async def _wait_renames_written(self) -> None:
        if self.spool_load is not None:
            await asyncio.wait([self.spool_load])
        while self._exporter.has_unwritten_renames:  # noqa: ASYNC110 - polling writer state
            await asyncio.sleep(self._rename_poll)

    # ── Metadata sync ───────────────────────────────────────────────────────

    async def _sync_all(self) -> None:
        """Sync every registry entry, plus the removals seen so far."""
        self._changed.clear()
        self._pending.clear()
        await self.async_sync_registry_metadata(None)
        await self._mark_removed()

    async def _sync_pending(self) -> None:
        """Sync the entries changed since the last sync; on failure they stay pending."""
        self._changed.clear()
        entity_ids, self._pending = self._pending, set()
        try:
            await self.async_sync_registry_metadata(entity_ids)
        except BaseException:
            self._pending |= entity_ids
            raise
        await self._mark_removed()

    async def async_sync_registry_metadata(self, entity_ids: set[str] | None) -> None:
        """Upsert the registry columns of ``entity_ids`` (None: every entry)."""
        if self._pool is None or (entity_ids is not None and not entity_ids):
            return
        async with self._pool.acquire() as conn:
            # Read the registry only now: an entry read before waiting for a
            # connection could have been renamed meanwhile.
            rows = self._registry_rows(entity_ids)
            if not rows:
                return
            await conn.execute(
                UPSERT_REGISTRY_METADATA_SQL,
                *(list(column) for column in zip(*rows, strict=True)),
                timeout=STATEMENT_TIMEOUT,
            )
        _LOGGER.debug("Synced registry metadata of %d entities", len(rows))

    def _registry_rows(self, entity_ids: set[str] | None) -> list[tuple[str | None, ...]]:
        """Return the UPSERT_REGISTRY_METADATA_SQL row of each registry entry."""
        entities = er.async_get(self._hass)
        devices = dr.async_get(self._hass)
        areas = ar.async_get(self._hass)
        if entity_ids is None:
            entries = list(entities.entities.values())
        else:
            found = (entities.async_get(entity_id) for entity_id in entity_ids)
            entries = [entry for entry in found if entry is not None]

        rows: list[tuple[str | None, ...]] = []
        for entry in sorted(entries, key=lambda e: e.entity_id):
            area_id = _area_id(entry, devices)
            area = areas.async_get_area(area_id) if area_id else None
            rows.append(
                (
                    entry.entity_id,
                    split_entity_id(entry.entity_id)[0],
                    _unique_id(entry),
                    sanitize_text(entry.platform),
                    entry.device_id,
                    area_id,
                    sanitize_text(area.name) if area else None,
                    json_dumps(sorted(entry.labels)),
                )
            )
        return rows

    async def _mark_removed(self) -> None:
        """Set removed_at for the entities removed from the registry."""
        if self._pool is None or not self._removed:
            return
        removed, self._removed = self._removed, {}
        entities = er.async_get(self._hass)
        gone = {e: when for e, when in removed.items() if entities.async_get(e) is None}
        if not gone:
            return
        try:
            async with self._pool.acquire() as conn:
                await conn.execute(
                    MARK_REMOVED_SQL, list(gone), list(gone.values()), timeout=STATEMENT_TIMEOUT
                )
        except BaseException:
            self._removed = gone | self._removed
            raise


def _key(entity_id: str, platform: str | None, unique_id: str | None) -> tuple[str | None, ...]:
    """Return what identifies a registry entry whatever its entity_id is."""
    return (split_entity_id(entity_id)[0], platform, unique_id)


def _unique_id(entry: er.RegistryEntry) -> str | None:
    """Return the unique id as text (a few integrations still use other types)."""
    return sanitize_text(str(entry.unique_id))


def _area_id(entry: er.RegistryEntry, devices: dr.DeviceRegistry) -> str | None:
    """Return the entity's own area, or else its device's."""
    if entry.area_id is not None:
        return entry.area_id
    device = devices.async_get(entry.device_id) if entry.device_id else None
    return device.area_id if device else None
