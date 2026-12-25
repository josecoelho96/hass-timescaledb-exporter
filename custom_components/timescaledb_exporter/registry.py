"""Entity registry: renames and metadata enrichment (WP7).

Three jobs:

- **Live renames** (7.2): an entity_id change is queued as an ``EntityRename``,
  so it's spooled and durable like a state change. The writer also sets
  ``ha_entity_metadata.renamed_to`` when it writes one.
- **Offline renames** (7.3): on the first READY of a run, the registry as it was
  when the run started is compared with what the previous runs stored. A rename
  made while the exporter wasn't running is recorded with
  ``source = 'registry_diff'`` and the time the previous run ended. That's only
  approximate, since nobody saw the real one, but no state of either id was
  recorded in between.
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
from datetime import datetime, timedelta
import logging
from typing import TYPE_CHECKING, Any

from homeassistant.core import Event, HomeAssistant, callback, split_entity_id
from homeassistant.helpers import (
    area_registry as ar,
    device_registry as dr,
    entity_registry as er,
)
from homeassistant.helpers.start import async_at_started
from homeassistant.util import dt as dt_util

from .db.serialize import json_dumps, sanitize_text
from .db.sql import (
    CLEAR_REGISTRY_METADATA_SQL,
    LAST_RUN_END_SQL,
    LAST_STATE_BETWEEN_SQL,
    MARK_MISSING_REMOVED_SQL,
    MARK_REMOVED_SQL,
    RESTORE_RENAMED_TO_SQL,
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
AREA_CHANGES = {"area_id", "parent_device_id"}  # device changes that can change its area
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
        # For the offline rename diff, which runs once: the registry entries when the
        # listeners were registered (_key -> entity_id), and the renames seen since.
        self._diffed = False
        self._started: datetime | None = None
        self._at_start: dict[tuple[str | None, ...], str] = {}
        self._previous_at_start: set[tuple[str, tuple[str | None, ...]]] = set()
        self._own_renames: list[EntityRename] = []
        self._last_rename: datetime | None = None

    # ── Lifecycle ───────────────────────────────────────────────────────────

    @callback
    def async_setup_listeners(self) -> Callable[[], None]:
        """Listen for registry changes. Returns an unsubscribe callback.

        Call it in the same event loop step as the state listener's setup: offline
        renames are the ones made before this.
        """
        self._started = dt_util.utcnow()
        self._take_snapshot()
        bus = self._hass.bus
        unsubs = [
            bus.async_listen(er.EVENT_ENTITY_REGISTRY_UPDATED, self._entity_updated),
            bus.async_listen(dr.EVENT_DEVICE_REGISTRY_UPDATED, self._device_updated),
            bus.async_listen(ar.EVENT_AREA_REGISTRY_UPDATED, self._area_updated),
            async_at_started(self._hass, self._ha_started),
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
            self._hass, self._run(), "timescaledb_exporter registry sync"
        )

    async def stop(self) -> None:
        """Cancel the background task. The next run's full sync catches up."""
        task = self._task
        if task is not None and not task.done():
            task.cancel()
            # Not "await task" with its CancelledError suppressed: that would also
            # swallow the cancellation of the caller (the supervisor's task).
            await asyncio.wait([task])
        self._task = None

    async def _run(self) -> None:
        """Detect offline renames, sync everything, then sync changes as they come."""
        if not self._diffed:  # later on, the listeners see every rename
            await self._until_done(self.async_detect_offline_renames)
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

    @callback
    def _ha_started(self, _hass: HomeAssistant) -> None:
        """Sync once more: now the entities without a registry entry exist too."""
        self._changed.set()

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
            entry = er.async_get(self._hass).async_get(entity_id)
            # Not the time now: Home Assistant's own listener may already have
            # written the new id's first state.
            when = event.time_fired
            if self._last_rename is not None and when <= self._last_rename:
                # The clock was set back. Out of order, renames can't be followed.
                when = self._last_rename + timedelta(microseconds=1)
            self._last_rename = when
            rename = EntityRename(
                time=when,
                old=old_entity_id,
                new=entity_id,
                unique_id=_unique_id(entry) if entry else None,
                platform=entry.platform if entry else None,
                source="event",
            )
            self._exporter.enqueue(rename)
            if not self._diffed:
                self._own_renames.append(rename)
        self._schedule((entity_id,))

    @callback
    def _device_updated(self, event: Event[dr.EventDeviceRegistryUpdatedData]) -> None:
        """Refresh a device's entities when its area changes.

        Also those of its child devices, which may inherit the area.
        """
        data: dict[str, Any] = dict(event.data)
        if data["action"] != "update" or not data["changes"].keys() & AREA_CHANGES:
            return
        device_ids: list[str] = [data["device_id"]]
        # Home Assistant 2026.9 and later
        if children := getattr(dr, "async_entries_for_parent_device", None):
            device_ids += [d.id for d in children(dr.async_get(self._hass), data["device_id"])]
        entities = er.async_get(self._hass)
        self._schedule(
            entry.entity_id
            for device_id in device_ids
            for entry in er.async_entries_for_device(
                entities, device_id, include_disabled_entities=True
            )
        )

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
            if entity_area_id(self._hass, entry, devices) == area_id
        )

    @callback
    def _schedule(self, entity_ids: Iterable[str]) -> None:
        self._pending.update(entity_ids)
        if self._pending:
            self._changed.set()

    # ── Offline renames ─────────────────────────────────────────────────────

    def _take_snapshot(self) -> None:
        """Remember the registry entries, for the offline rename diff."""
        self._at_start = self._registry_ids()
        self._previous_at_start = {
            (e.entity_id, _key(e.entity_id, sanitize_text(e.platform), previous))
            for e in er.async_get(self._hass).entities.values()
            if (previous := _previous_unique_id(e)) is not None
        }

    def _registry_ids(self) -> dict[tuple[str | None, ...], str]:
        """Return the entity_id of each registry entry, by _key.

        Home Assistant's unique ids are unique per domain and platform: two entities
        of one platform in different domains can share one. A rename never changes
        the domain. Entries that differ only in the type of their unique id (123 and
        "123") can't be told apart here, so they are left out.
        """
        ids: dict[tuple[str | None, ...], str] = {}
        ambiguous: set[tuple[str | None, ...]] = set()
        for entry in er.async_get(self._hass).entities.values():
            key = _key(entry.entity_id, sanitize_text(entry.platform), _unique_id(entry))
            if key in ids:
                ambiguous.add(key)
            ids[key] = entry.entity_id
        return {key: entity_id for key, entity_id in ids.items() if key not in ambiguous}

    async def async_detect_offline_renames(self) -> None:
        """Record the renames made before this run started."""
        assert self._pool is not None
        while True:
            await self._wait_renames_written()
            async with self._pool.acquire() as conn:
                own = self._own_rename_columns()
                rows = await conn.fetch(SELECT_REGISTRY_IDS_SQL, *own, timeout=STATEMENT_TIMEOUT)
            if len(own[0]) == len(self._own_renames):
                break  # else a rename of this run may have counted as an earlier one

        renamed = []
        for row in rows:
            old = row["entity_id"]
            key = _key(old, row["platform"], row["unique_id"])
            new = self._at_start.get(key)
            if (old, key) in self._previous_at_start:
                continue  # still there: its integration gave it a new unique id
            if new is not None and new != old:
                renamed.append((old, new, row))
        when = await self._previous_run_end() if renamed else None
        for old, new, row in renamed:
            assert when is not None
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
        self._diffed = True
        self._at_start = {}
        self._previous_at_start = set()
        self._own_renames = []

    def _own_rename_columns(self) -> tuple[list[datetime], list[str], list[str]]:
        """Return the time, old id and new id of the renames of this run."""
        own = self._own_renames
        return [r.time for r in own], [r.old for r in own], [r.new for r in own]

    async def _previous_run_end(self) -> datetime:
        """Return a time after everything earlier runs recorded.

        And before everything recorded for the new ids. The startup snapshot has rows
        from before this run started, so that time would be too late. A run that
        crashed has no stop marker: its last state counts then.
        """
        assert self._pool is not None and self._started is not None
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                LAST_RUN_END_SQL,
                self._started,
                *self._own_rename_columns(),
                timeout=STATEMENT_TIMEOUT,
            )
            last_event: datetime | None = row["last_event"]
            last_state: datetime | None = None
            if last_event is not None:
                last_state = await conn.fetchval(
                    LAST_STATE_BETWEEN_SQL, last_event, self._started, timeout=STATEMENT_TIMEOUT
                )
        if last_event is None:
            last_event = self._started
        times = [t for t in (last_event, last_state, row["last_rename"]) if t is not None]
        return max(times) + timedelta(microseconds=1)

    async def _wait_renames_written(self) -> None:
        if self.spool_load is not None:
            await asyncio.wait([self.spool_load])
        while self._exporter.has_unwritten_renames:  # noqa: ASYNC110 - polling writer state
            await asyncio.sleep(self._rename_poll)

    # ── Metadata sync ───────────────────────────────────────────────────────

    async def _sync_all(self) -> None:
        """Sync every registry entry, and mark the rows of those that are gone."""
        self._changed.clear()
        self._pending.clear()
        await self.async_sync_registry_metadata(None)
        await self._mark_removed()
        await self._mark_missing_removed()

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
        if self._pool is None:
            return
        async with self._pool.acquire() as conn:
            # Read the registry only now: an entry read before waiting for a
            # connection could have been renamed meanwhile.
            rows = self._registry_rows(entity_ids)
            if rows:
                await conn.execute(
                    UPSERT_REGISTRY_METADATA_SQL,
                    *(list(column) for column in zip(*rows, strict=True)),
                    timeout=STATEMENT_TIMEOUT,
                )
            # A rename written since the rows were read had its renamed_to cleared.
            entries = er.async_get(self._hass).entities
            in_use = {*entries, *self._hass.states.async_entity_ids()}
            previous = [(e.entity_id, _previous_unique_id(e)) for e in entries.values()]
            previous = [(entity_id, unique_id) for entity_id, unique_id in previous if unique_id]
            await conn.execute(
                RESTORE_RENAMED_TO_SQL,
                list(in_use),
                [entity_id for entity_id, _ in previous],
                [unique_id for _, unique_id in previous],
                timeout=STATEMENT_TIMEOUT,
            )
            entries = er.async_get(self._hass).entities
            unregistered = [
                entity_id
                for entity_id in self._hass.states.async_entity_ids()
                if entity_id not in entries
            ]
            if unregistered:
                await conn.execute(
                    CLEAR_REGISTRY_METADATA_SQL, unregistered, timeout=STATEMENT_TIMEOUT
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
            area_id = entity_area_id(self._hass, entry, devices)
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

    async def _mark_missing_removed(self) -> None:
        """Set removed_at for the entities removed without this being recorded.

        That's while the exporter wasn't running, or shortly before it stopped.
        """
        if self._pool is None:
            return
        async with self._pool.acquire() as conn:
            entries = er.async_get(self._hass).entities.values()
            keys = [_key(e.entity_id, sanitize_text(e.platform), _unique_id(e)) for e in entries]
            if not keys:
                return
            await conn.execute(
                MARK_MISSING_REMOVED_SQL,
                *(list(column) for column in zip(*keys, strict=True)),
                dt_util.utcnow(),
                timeout=STATEMENT_TIMEOUT,
            )


def _key(entity_id: str, platform: str | None, unique_id: str | None) -> tuple[str | None, ...]:
    """Return what identifies a registry entry whatever its entity_id is."""
    return (split_entity_id(entity_id)[0], platform, unique_id)


def _unique_id(entry: er.RegistryEntry) -> str | None:
    """Return the unique id as text (a few integrations still use other types)."""
    return sanitize_text(str(entry.unique_id))


def _previous_unique_id(entry: er.RegistryEntry) -> str | None:
    """Return the unique id the entry had before its last change of it, if any."""
    previous = entry.previous_unique_id
    return None if previous is None else sanitize_text(str(previous))


def entity_area_id(
    hass: HomeAssistant, entry: er.RegistryEntry, devices: dr.DeviceRegistry
) -> str | None:
    """Return the entity's own area, or else its device's."""
    if entry.area_id is not None:
        return entry.area_id
    device = devices.async_get(entry.device_id) if entry.device_id else None
    if device is None:
        return None
    # Home Assistant 2026.9 and later: a child device can inherit its parent's area.
    if effective_area_id := getattr(dr, "async_get_effective_area_id", None):
        inherited: str | None = effective_area_id(hass, device)
        return inherited
    return device.area_id
