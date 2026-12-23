"""Home Assistant lifecycle markers and the startup snapshot (WP6).

Restarts are recorded in ``ha_lifecycle``, through the writer queue like
everything else, so markers survive a database outage in the disk spool. Once
Home Assistant has started, the current state of every entity is queued too:
that gives a baseline row to entities whose state was set before the state
listener registered, and is a no-op for states already captured.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime
import logging
from typing import TYPE_CHECKING, Any

from homeassistant.const import EVENT_HOMEASSISTANT_STOP, __version__ as HA_VERSION
from homeassistant.core import Event, HomeAssistant, callback
from homeassistant.helpers.start import async_at_started

from .const import LifecycleEventType, Origin
from .db.sql import LAST_LIFECYCLE_BEFORE_SQL, LAST_STATE_BETWEEN_SQL
from .db.writer import LifecycleEvent, TimescaleExporter, backoff_delay
from .listener import state_change_from_state

if TYPE_CHECKING:
    import asyncpg
    from homeassistant.config_entries import ConfigEntry

    from .spool import DiskSpool

_LOGGER = logging.getLogger(__name__)

SNAPSHOT_CHUNK = 1000  # states queued before yielding to the event loop
SPOOL_POLL = 1.0  # seconds between checks while the spool is being replayed

# A run that ended with one of these was shut down properly.
CLEAN_EVENTS = frozenset({LifecycleEventType.HA_STOP, LifecycleEventType.EXPORTER_STOP})


class LifecycleTracker:
    """Record one run of the integration, from setup to unload or shutdown."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        exporter: TimescaleExporter,
        spool: DiskSpool,
    ) -> None:
        """Initialize the tracker (nothing is recorded until async_start)."""
        self._hass = hass
        self._entry = entry
        self._exporter = exporter
        self._spool = spool
        # Set once the spool left by earlier runs has been scanned.
        self.spool_loaded = asyncio.Event()
        self.started_at: datetime | None = None  # time of this run's exporter_start
        self.ha_started = False
        self._snapshot_task: asyncio.Task[None] | None = None
        self._unclean_check_task: asyncio.Task[None] | None = None

    # ── Recording ───────────────────────────────────────────────────────────

    @callback
    def async_start(self, version: str) -> None:
        """Record exporter_start, and follow Home Assistant starting and stopping."""
        self.started_at = self._record(LifecycleEventType.EXPORTER_START, {"version": version})

        stop_fired = False

        @callback
        def _on_stop(_event: Event) -> None:
            nonlocal stop_fired
            stop_fired = True
            self._record(LifecycleEventType.HA_STOP)

        remove_stop = self._hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, _on_stop)

        @callback
        def _remove_stop_listener() -> None:
            if not stop_fired:  # a fired listen_once listener is already gone
                remove_stop()

        self._entry.async_on_unload(_remove_stop_listener)
        # Runs now if Home Assistant is already running (e.g. on a reload).
        self._entry.async_on_unload(async_at_started(self._hass, self._on_started))

    @callback
    def async_record_stop(self) -> None:
        """Record exporter_stop (call it right before the writer's last drain)."""
        self._record(LifecycleEventType.EXPORTER_STOP)

    async def stop(self) -> None:
        """Cancel the background tasks, so nothing is queued after the last drain."""
        for task in (self._snapshot_task, self._unclean_check_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    def _record(self, event: LifecycleEventType, detail: dict[str, Any] | None = None) -> datetime:
        now = datetime.now(UTC)
        self._exporter.enqueue(LifecycleEvent(now, event.value, HA_VERSION, detail))
        return now

    # ── Startup snapshot ────────────────────────────────────────────────────

    @callback
    def _on_started(self, _hass: HomeAssistant) -> None:
        self.ha_started = True
        self._record(LifecycleEventType.HA_STARTED)
        self._snapshot_task = self._entry.async_create_background_task(
            self._hass, self._snapshot(), "timescaledb_exporter startup snapshot"
        )

    async def _snapshot(self) -> None:
        """Queue the current state of every entity that isn't excluded."""
        states = self._hass.states.async_all()
        queued = 0
        for start in range(0, len(states), SNAPSHOT_CHUNK):
            if start:
                await asyncio.sleep(0)
            for state in states[start : start + SNAPSHOT_CHUNK]:
                if self._exporter.is_excluded(state.entity_id):
                    continue
                self._exporter.enqueue(
                    state_change_from_state(state, is_state_change=None, origin=Origin.SNAPSHOT)
                )
                queued += 1
        _LOGGER.debug("Startup snapshot queued %d state(s)", queued)

    # ── Unclean shutdown detection ──────────────────────────────────────────

    async def async_on_ready(self, pool: asyncpg.Pool) -> None:
        """Supervisor ready callback: check once how the previous run ended."""
        if self._unclean_check_task is None:
            self._unclean_check_task = self._entry.async_create_background_task(
                self._hass, self._check_previous_run(pool), "timescaledb_exporter shutdown check"
            )

    async def _check_previous_run(self, pool: asyncpg.Pool) -> None:
        """Record unclean_shutdown if the previous run didn't end with a stop marker."""
        # If the database was down when the previous run stopped, its stop
        # markers are in the spool: wait until they've been written.
        await self.spool_loaded.wait()
        while self._spool.pending_records:  # noqa: ASYNC110 - the spool has no event to wait on
            await asyncio.sleep(SPOOL_POLL)

        attempt = 0
        while True:
            try:
                detail = await self._find_unclean_shutdown(pool)
                break
            except Exception as err:
                attempt += 1
                _LOGGER.debug("Can't check how the previous run ended (%r); retrying", err)
                await asyncio.sleep(backoff_delay(attempt))

        if detail is not None:
            _LOGGER.warning(
                "The previous run didn't shut down cleanly (last event: %s at %s); state "
                "changes from its last moments may be missing",
                detail["last_event"],
                detail["last_event_time"],
            )
            self._record(LifecycleEventType.UNCLEAN_SHUTDOWN, detail)

    async def _find_unclean_shutdown(self, pool: asyncpg.Pool) -> dict[str, Any] | None:
        """Return the unclean_shutdown detail, or None if the last run ended cleanly."""
        async with pool.acquire() as conn:
            last = await conn.fetchrow(LAST_LIFECYCLE_BEFORE_SQL, self.started_at)
            if last is None or last["event"] in CLEAN_EVENTS:
                return None
            last_state = await conn.fetchval(LAST_STATE_BETWEEN_SQL, last["time"], self.started_at)
        return {
            "last_event": last["event"],
            "last_event_time": last["time"].isoformat(),
            "last_state_time": last_state.isoformat() if last_state is not None else None,
        }
