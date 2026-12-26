"""Daily housekeeping (WP5): orphan attribute GC and dead letter pruning.

Starts 10 minutes after the supervisor first becomes READY, then runs every
24 hours. Each job runs on its own, so one failing doesn't skip the others.

Legacy retention is deliberately not re-applied here once the backfill is done:
see the module docstring of ``db/backfill.py``. Legacy data stays until the
user calls ``drop_legacy_data``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
import contextlib
import logging
from typing import TYPE_CHECKING

import asyncpg

from ..const import CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS, BackfillPhase
from .backfill import read_progress, rows_from_status
from .sql import GC_ATTRIBUTES_BATCH_SQL, PRUNE_DEAD_LETTER_SQL
from .time_weighted import fill_time_weighted

if TYPE_CHECKING:
    from homeassistant.config_entries import ConfigEntry
    from homeassistant.core import HomeAssistant

_LOGGER = logging.getLogger(__name__)

FIRST_RUN_DELAY = 600.0  # seconds after the first READY
INTERVAL = 86400.0  # seconds between runs
GC_BATCH = 10_000
# Beyond the raw retention: a 7-day chunk is dropped once all of it is too old, plus 2
# days for rows written around midnight and the retention job's schedule.
GC_SLACK_DAYS = 7 + 2
GC_TIMEOUT = 300  # seconds, per batch
DEAD_LETTER_DAYS = 30


async def gc_attributes(
    conn: asyncpg.Connection, retention_raw_days: int, batch: int = GC_BATCH
) -> int:
    """Delete attribute rows unused for longer than the raw retention; return the count.

    Deletes in batches so no single statement holds locks for long.
    """
    total = 0
    while True:
        status = await conn.execute(
            GC_ATTRIBUTES_BATCH_SQL, retention_raw_days + GC_SLACK_DAYS, batch, timeout=GC_TIMEOUT
        )
        deleted = rows_from_status(status)
        total += deleted
        if deleted == 0:
            return total


async def prune_dead_letter(conn: asyncpg.Connection, days: int = DEAD_LETTER_DAYS) -> int:
    """Delete dead letter rows older than ``days``; return the count."""
    return rows_from_status(await conn.execute(PRUNE_DEAD_LETTER_SQL, days, timeout=GC_TIMEOUT))


class Housekeeping:
    """Daily maintenance loop. Register ``async_on_ready`` as a ready callback."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        get_pool: Callable[[], asyncpg.Pool | None],
        *,
        first_run_delay: float = FIRST_RUN_DELAY,
        interval: float = INTERVAL,
    ) -> None:
        """Initialize; ``get_pool`` returns the pool while the database is READY."""
        self._hass = hass
        self._entry = entry
        self._get_pool = get_pool
        self._first_run_delay = first_run_delay
        self._interval = interval
        self._task: asyncio.Task[None] | None = None

    async def async_on_ready(self, pool: asyncpg.Pool) -> None:
        """Supervisor ready callback: start the daily loop once."""
        if self._task is None or self._task.done():
            self._task = self._entry.async_create_background_task(
                self._hass, self._loop(), "timescaledb_exporter housekeeping"
            )

    async def stop(self) -> None:
        """Cancel the loop."""
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _loop(self) -> None:
        await asyncio.sleep(self._first_run_delay)
        while True:
            await self.run_once()
            await asyncio.sleep(self._interval)

    async def run_once(self) -> None:
        """Run every job once; skipped while the database isn't READY."""
        pool = self._get_pool()
        if pool is None:
            _LOGGER.debug("Housekeeping skipped: database not ready")
            return
        retention = self._entry.options.get(CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS)
        try:
            async with pool.acquire() as conn:
                await self._gc_attributes(conn, retention)
                await self._prune_dead_letter(conn)
                await self._fill_time_weighted(conn)
        except asyncio.CancelledError:
            raise
        except Exception:
            _LOGGER.warning("Housekeeping couldn't run", exc_info=True)

    async def _gc_attributes(self, conn: asyncpg.Connection, retention: int) -> None:
        # With unlimited retention nothing is orphaned by age. During the
        # backfill, last_used of copied attributes isn't final yet.
        if retention <= 0:
            return
        try:
            progress = await read_progress(conn)
            if progress is None or progress.phase != BackfillPhase.DONE:
                _LOGGER.debug("Attribute GC skipped until the legacy backfill is done")
                return
            deleted = await gc_attributes(conn, retention)
        except asyncio.CancelledError:
            raise
        except Exception:
            _LOGGER.warning("Attribute garbage collection failed", exc_info=True)
            return
        if deleted:
            _LOGGER.info("Deleted %d unused attribute row(s)", deleted)

    async def _prune_dead_letter(self, conn: asyncpg.Connection) -> None:
        try:
            deleted = await prune_dead_letter(conn)
        except asyncio.CancelledError:
            raise
        except Exception:
            _LOGGER.warning("Dead letter pruning failed", exc_info=True)
            return
        if deleted:
            _LOGGER.info(
                "Pruned %d dead letter row(s) older than %d days", deleted, DEAD_LETTER_DAYS
            )

    async def _fill_time_weighted(self, conn: asyncpg.Connection) -> None:
        try:
            # The backfill refreshes this aggregate too, over what it copies.
            progress = await read_progress(conn)
            if progress is None or progress.phase != BackfillPhase.DONE:
                return
            filled = await fill_time_weighted(conn)
        except asyncio.CancelledError:
            raise
        except Exception:
            _LOGGER.warning("Couldn't fill the time-weighted aggregate", exc_info=True)
            return
        if filled:
            _LOGGER.info("The time-weighted aggregate covers all raw data now")
