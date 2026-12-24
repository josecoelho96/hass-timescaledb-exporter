"""Time-weighted hourly averages (WP9), if the timescaledb_toolkit extension is available.

The continuous aggregate and the function that reads it are created here, at
runtime, and not in a migration: a migration runs once, so installing the
extension later would never add them.
"""

from __future__ import annotations

from datetime import UTC, datetime
import logging

import asyncpg

from ..const import BackfillPhase
from .aggregates import (
    MIN_REFRESH,
    REFRESH_TIMEOUT,
    refresh_pieces,
    refresh_window,
)
from .sql import (
    BACKFILL_READ_PROGRESS_SQL,
    BACKFILL_SET_DONE_SQL,
    BACKFILL_SET_REFRESHED_SQL,
    CREATE_TOOLKIT_SQL,
    RAW_START_SQL,
    REFRESH_CAGG_SQL,
    TOOLKIT_STATUS_SQL,
    TW_CAGG,
    TW_CREATE_SQL,
    TW_EXISTS_SQL,
    TW_FILL_TASK,
    TW_FUNCTION_SQL,
    TW_START_FILL_SQL,
)

_LOGGER = logging.getLogger(__name__)


async def ensure_time_weighted(pool: asyncpg.Pool) -> bool:
    """Create the aggregate and its function if they can exist; return whether they do."""
    async with pool.acquire() as conn:
        status = await conn.fetchrow(TOOLKIT_STATUS_SQL)
        if not status["installed"]:
            if not status["available"]:
                _LOGGER.info(
                    "Time-weighted averages are off: the timescaledb_toolkit extension "
                    "isn't available on the database server"
                )
                return False
            try:
                await conn.execute(CREATE_TOOLKIT_SQL)
            except asyncpg.InsufficientPrivilegeError:
                _LOGGER.info(
                    "Time-weighted averages are off: the database user isn't allowed to "
                    "create the timescaledb_toolkit extension"
                )
                return False

        async with conn.transaction():
            if not await conn.fetchval(TW_EXISTS_SQL):
                for statement in TW_CREATE_SQL:
                    await conn.execute(statement)
                # The history is added by fill_time_weighted().
                await conn.execute(TW_START_FILL_SQL, TW_FILL_TASK)
                _LOGGER.info("Created the time-weighted aggregate %s", TW_CAGG)
            await conn.execute(TW_FUNCTION_SQL)
    return True


async def fill_time_weighted(conn: asyncpg.Connection) -> bool:
    """Aggregate the raw data from before the aggregate existed; return whether it ran.

    Resumable: progress is saved after every piece. ``conn`` must have no open
    transaction. Call it only once the legacy backfill is done.
    """
    progress = await conn.fetchrow(BACKFILL_READ_PROGRESS_SQL, TW_FILL_TASK)
    if progress is None or progress["phase"] == BackfillPhase.DONE:
        return False
    if not await conn.fetchval(TW_EXISTS_SQL):
        return False

    # Never before the raw data: refreshing there would empty the buckets.
    start = await conn.fetchval(RAW_START_SQL)
    if start is not None:
        if progress["refresh_done_until"] is not None:
            start = max(start, progress["refresh_done_until"])
        window = refresh_window(start, datetime.now(UTC))
        if window is not None and window[1] - window[0] >= MIN_REFRESH:
            for lo, hi in refresh_pieces(*window):
                await conn.execute(REFRESH_CAGG_SQL, TW_CAGG, lo, hi, timeout=REFRESH_TIMEOUT)
                await conn.execute(BACKFILL_SET_REFRESHED_SQL, TW_FILL_TASK, hi)
    await conn.execute(BACKFILL_SET_DONE_SQL, TW_FILL_TASK)
    return True
