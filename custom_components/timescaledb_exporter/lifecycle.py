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
from datetime import UTC, datetime, timedelta
import logging
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from homeassistant.const import EVENT_HOMEASSISTANT_STOP, __version__ as HA_VERSION
from homeassistant.core import Event, HomeAssistant, callback
from homeassistant.helpers.start import async_at_started

from .const import LifecycleEventType, Origin
from .db.sql import LAST_STATE_BETWEEN_SQL, UNCLEAN_RUNS_SQL
from .db.writer import LifecycleEvent, StateChange, TimescaleExporter, backoff_delay
from .listener import state_change_from_state

if TYPE_CHECKING:
    import asyncpg
    from homeassistant.config_entries import ConfigEntry
    from homeassistant.core import State

    from .spool import DiskSpool

_LOGGER = logging.getLogger(__name__)

SNAPSHOT_CHUNK = 1000  # states queued before yielding to the event loop
SPOOL_POLL = 1.0  # seconds between checks while the spool is being replayed or the writer is down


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
        self.run_id = uuid4().hex  # in the detail of every marker of this run
        self.started_at: datetime | None = None  # time of this run's exporter_start
        self.ha_started = False
        self._snapshot_states: list[State] = []  # taken, but not queued yet
        self._snapshot_task: asyncio.Task[None] | None = None
        self._unclean_check_task: asyncio.Task[None] | None = None

    # ── Recording ───────────────────────────────────────────────────────────

    @callback
    def async_start(self, version: str) -> None:
        """Record exporter_start, and follow Home Assistant starting and stopping."""
        self.started_at = datetime.now(UTC)
        self._record(
            LifecycleEventType.EXPORTER_START,
            {"version": version, "spool": self._spool.enabled},
            self.started_at,
        )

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

    def _record(
        self,
        event: LifecycleEventType,
        detail: dict[str, Any] | None = None,
        when: datetime | None = None,
    ) -> None:
        self._exporter.enqueue(
            LifecycleEvent(
                when or datetime.now(UTC),
                event.value,
                HA_VERSION,
                {"run": self.run_id, **(detail or {})},
            )
        )

    async def _wait_for_spool(self) -> None:
        """Wait until everything earlier runs left in the spool has been written."""
        await self.spool_loaded.wait()
        while self._spool.pending_records:  # noqa: ASYNC110 - the spool has no event to wait on
            await asyncio.sleep(SPOOL_POLL)

    # ── Startup snapshot ────────────────────────────────────────────────────

    @callback
    def _on_started(self, _hass: HomeAssistant) -> None:
        self.ha_started = True
        self._record(LifecycleEventType.HA_STARTED)
        self._snapshot_states = self._hass.states.async_all()
        self._snapshot_task = self._entry.async_create_background_task(
            self._hass, self._snapshot(), "timescaledb_exporter startup snapshot"
        )

    async def _snapshot(self) -> None:
        """Queue the states taken when Home Assistant started, except excluded ones.

        The first row written for an (entity_id, time) wins, and a live row says
        more than a snapshot row. So this waits until the live rows that came
        before (in the spool, or queued while the database is down) are written.
        """
        while True:
            await self._wait_for_spool()
            if self._exporter.is_healthy:
                break
            await asyncio.sleep(SPOOL_POLL)
        while self._snapshot_states:
            chunk = self._snapshot_states[:SNAPSHOT_CHUNK]
            del self._snapshot_states[:SNAPSHOT_CHUNK]
            for item in self._snapshot_items(chunk):
                self._exporter.enqueue(item)
            await asyncio.sleep(0)

    def _snapshot_items(self, states: list[State]) -> list[StateChange]:
        return [
            state_change_from_state(state, is_state_change=None, origin=Origin.SNAPSHOT)
            for state in states
            if not self._exporter.is_excluded(state.entity_id)
        ]

    def take_unqueued_snapshot(self) -> list[StateChange]:
        """Return what stop() kept from being queued, to spool after everything else."""
        states, self._snapshot_states = self._snapshot_states, []
        return self._snapshot_items(states) if self._spool.enabled else []

    # ── Unclean shutdown detection ──────────────────────────────────────────

    async def async_on_ready(self, pool: asyncpg.Pool) -> None:
        """Supervisor ready callback: check once how earlier runs ended."""
        if self._unclean_check_task is None:
            self._unclean_check_task = self._entry.async_create_background_task(
                self._hass, self._check_earlier_runs(pool), "timescaledb_exporter shutdown check"
            )

    async def _check_earlier_runs(self, pool: asyncpg.Pool) -> None:
        """Record unclean_shutdown for each earlier run without a stop marker.

        Usually that's at most the previous run, but its check may not have
        finished for the run before it.
        """
        # If the database was down when a run stopped, its stop markers are in
        # the spool: wait until they've been written.
        await self._wait_for_spool()
        if self._spool.load_failed:
            _LOGGER.debug("Can't read the spool; not checking how the previous run ended")
            return

        attempt = 0
        while True:
            try:
                crashes = await self._find_unclean_runs(pool)
                break
            except Exception as err:
                attempt += 1
                _LOGGER.debug("Can't check how the previous run ended (%r); retrying", err)
                await asyncio.sleep(backoff_delay(attempt))

        now = datetime.now(UTC)
        for i, detail in enumerate(crashes):
            _LOGGER.warning(
                "An earlier run didn't shut down cleanly (last event: %s at %s); state "
                "changes from its last moments may be missing",
                detail["last_event"],
                detail["last_event_time"],
            )
            # (time, event) is unique, so each row needs its own time.
            self._record(
                LifecycleEventType.UNCLEAN_SHUTDOWN, detail, now + timedelta(microseconds=i)
            )

    async def _find_unclean_runs(self, pool: asyncpg.Pool) -> list[dict[str, Any]]:
        """Return the unclean_shutdown detail of each run that needs one."""
        crashes: list[dict[str, Any]] = []
        async with pool.acquire() as conn:
            for run in await conn.fetch(UNCLEAN_RUNS_SQL, self.run_id):
                last_time: datetime = run["last_time"]
                # This run's exporter_start may not be written yet.
                ends = [t for t in (run["next_start"], self.started_at) if t and t > last_time]
                last_state: datetime | None = None
                if ends:  # none if the clock went back
                    last_state = await conn.fetchval(LAST_STATE_BETWEEN_SQL, last_time, min(ends))
                crashes.append(
                    {
                        "crashed_run": run["run"],
                        "last_event": run["last_event"],
                        "last_event_time": last_time.isoformat(),
                        "last_state_time": last_state.isoformat() if last_state else None,
                    }
                )
        return crashes
