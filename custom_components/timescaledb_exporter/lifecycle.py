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
from .db.aggregates import oldest_refreshable
from .db.sql import (
    LAST_STATE_BETWEEN_SQL,
    RAW_DROPPED_BEFORE_SQL,
    SNAPSHOT_NOT_AGGREGATED_SQL,
    UNCLEAN_RUNS_SQL,
)
from .db.writer import (
    REPLAY_REFRESH_AGE,
    LifecycleEvent,
    StateChange,
    TimescaleExporter,
    backoff_delay,
)
from .listener import state_change_from_state

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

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
        is_excluded: Callable[[str], bool],
    ) -> None:
        """Initialize the tracker (nothing is recorded until async_start)."""
        self._hass = hass
        self._entry = entry
        self._exporter = exporter
        self._spool = spool
        self._is_excluded = is_excluded
        self._pool: asyncpg.Pool | None = None  # once the database is ready
        # Set once the spool left by earlier runs has been scanned.
        self.spool_loaded = asyncio.Event()
        self.run_id = uuid4().hex  # in the detail of every marker of this run
        self.started_at: datetime | None = None  # time of this run's exporter_start
        self._version: str | None = None
        self._start_recorded = False
        self.ha_started = False
        self._snapshot_task: asyncio.Task[None] | None = None
        self._unclean_check_task: asyncio.Task[None] | None = None

    # ── Recording ───────────────────────────────────────────────────────────

    @callback
    def async_start(self, version: str) -> None:
        """Start the run, and follow Home Assistant starting and stopping."""
        self.started_at = datetime.now(UTC)
        self._version = version
        if self.spool_loaded.is_set():
            self._record_start()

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
    def async_spool_loaded(self) -> None:
        """Record exporter_start, now that it's known whether the spool works."""
        self.spool_loaded.set()
        self._record_start()

    def _record_start(self) -> None:
        if self._start_recorded or self.started_at is None:
            return
        self._start_recorded = True
        self._record(
            LifecycleEventType.EXPORTER_START,
            {
                "instance": self._entry.entry_id,
                "version": self._version,
                "spool": self._spool.enabled,
            },
            self.started_at,
        )

    @callback
    def async_record_stop(self) -> None:
        """Record exporter_stop (call it right before the writer's last drain)."""
        self._record_start()  # if the run ends before the spool was loaded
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

    async def _wait_until_written(self, predicate: Callable[[StateChange], bool]) -> None:
        """Wait until no matching state change is queued, and nothing is in the spool."""
        await self.spool_loaded.wait()
        # An item moving to the spool is counted there before it leaves the queue.
        while (  # noqa: ASYNC110 - polling the queue and the spool
            not self._exporter.is_healthy
            or self._exporter.is_queued(predicate)
            or self._spool.pending_records
        ):
            await asyncio.sleep(SPOOL_POLL)

    async def _retry[T](self, what: str, query: Callable[[asyncpg.Pool], Awaitable[T]]) -> T:
        """Run ``query`` once the database is ready, until it succeeds."""
        while self._pool is None:  # noqa: ASYNC110 - set by the ready callback
            await asyncio.sleep(SPOOL_POLL)
        attempt = 0
        while True:
            try:
                return await query(self._pool)
            except Exception as err:
                attempt += 1
                _LOGGER.debug("Can't %s (%r); retrying", what, err)
                await asyncio.sleep(backoff_delay(attempt))

    # ── Startup snapshot ────────────────────────────────────────────────────

    @callback
    def _on_started(self, _hass: HomeAssistant) -> None:
        self.ha_started = True
        self._record(LifecycleEventType.HA_STARTED)
        self._snapshot_task = self._entry.async_create_background_task(
            self._hass,
            self._snapshot(self._hass.states.async_all(), datetime.now(UTC)),
            "timescaledb_exporter startup snapshot",
        )

    async def _snapshot(self, states: list[State], taken: datetime) -> None:
        """Queue the states taken when Home Assistant started, except excluded ones.

        The first row written for an (entity_id, time) wins, and a live row says
        more than a snapshot row. So this waits until every live row from before
        the snapshot is written. If the run ends first, the snapshot is dropped:
        in the spool it could push out live rows, and the next run takes its own.
        """
        await self._wait_until_written(lambda item: item.time <= taken)

        # The refresh policies don't look back far enough for older states.
        recent = datetime.now(UTC) - REPLAY_REFRESH_AGE
        if any(state.last_updated < recent for state in states):
            oldest = await self._retry("read where the raw data starts", self._oldest_kept)
            if oldest is not None:
                states = [s for s in states if s.last_updated >= min(oldest, recent)]

        old: list[StateChange] = []
        for start in range(0, len(states), SNAPSHOT_CHUNK):
            for state in states[start : start + SNAPSHOT_CHUNK]:
                if self._is_excluded(state.entity_id):
                    continue
                item = state_change_from_state(state, is_state_change=None, origin=Origin.SNAPSHOT)
                self._exporter.enqueue(item)
                if item.time < recent:
                    old.append(item)
            await asyncio.sleep(0)
        if old:
            await self._aggregate(old)

    async def _oldest_kept(self, pool: asyncpg.Pool) -> datetime | None:
        """Return the oldest time a snapshot row may have, or None for any.

        Before it, the raw data was dropped: a refresh there would empty the
        aggregates, which are kept for longer.
        """
        async with pool.acquire() as conn:
            dropped_before: datetime | None = await conn.fetchval(RAW_DROPPED_BEFORE_SQL)
        limits = [dropped_before, oldest_refreshable(self._exporter.retention_raw_days)]
        return max((t for t in limits if t is not None), default=None)

    async def _aggregate(self, items: list[StateChange]) -> None:
        """Refresh the aggregates if they lack any of these snapshot rows.

        Asking the database also covers rows an earlier run wrote without
        getting to refresh the aggregates.
        """
        await self._wait_until_written(lambda item: item.origin == Origin.SNAPSHOT)

        async def _missing_from(pool: asyncpg.Pool) -> datetime | None:
            async with pool.acquire() as conn:
                return await conn.fetchval(
                    SNAPSHOT_NOT_AGGREGATED_SQL,
                    [item.entity_id for item in items],
                    [item.time for item in items],
                )

        start = await self._retry("check the aggregates", _missing_from)
        if start is not None:
            self._exporter.refresh_from(start)

    # ── Unclean shutdown detection ──────────────────────────────────────────

    async def async_on_ready(self, pool: asyncpg.Pool) -> None:
        """Supervisor ready callback: check once how earlier runs ended."""
        self._pool = pool
        if self._unclean_check_task is None:
            self._unclean_check_task = self._entry.async_create_background_task(
                self._hass, self._check_earlier_runs(), "timescaledb_exporter shutdown check"
            )

    async def _check_earlier_runs(self) -> None:
        """Record unclean_shutdown for each earlier run without a stop marker.

        If part of the spool couldn't be read, the stop marker may have been in
        it, so shutdown_unknown is recorded instead.

        Usually that's at most the previous run, but its check may not have
        finished for the run before it.
        """
        # If the database was down when a run stopped, its stop markers are in
        # the spool: wait until they've been written.
        await self._wait_for_spool()
        if self._spool.load_failed:
            _LOGGER.debug("Can't read the spool; not checking how the previous run ended")
            return

        crashes = await self._retry("check how the previous run ended", self._find_unclean_runs)
        if self._spool.lost_records:
            event = LifecycleEventType.SHUTDOWN_UNKNOWN
            message = "Can't tell if an earlier run shut down cleanly: part of the spool is lost"
        else:
            event = LifecycleEventType.UNCLEAN_SHUTDOWN
            message = "An earlier run didn't shut down cleanly"
        now = datetime.now(UTC)
        for i, detail in enumerate(crashes):
            _LOGGER.warning(
                "%s (last event: %s at %s); state changes from its last moments may be missing",
                message,
                detail["last_event"],
                detail["last_event_time"],
            )
            # (time, event) is unique, so each row needs its own time.
            self._record(event, detail, now + timedelta(microseconds=i))

    async def _find_unclean_runs(self, pool: asyncpg.Pool) -> list[dict[str, Any]]:
        """Return the unclean_shutdown detail of each run that needs one."""
        crashes: list[dict[str, Any]] = []
        async with pool.acquire() as conn:
            for run in await conn.fetch(UNCLEAN_RUNS_SQL, self.run_id, self._entry.entry_id):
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
