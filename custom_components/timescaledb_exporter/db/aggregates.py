"""Continuous aggregate refresh over a historic window (WP4 spool replay, WP5 backfill).

The refresh policies only look back a few days, so rows written for older times
(replayed from the spool, or copied from the legacy table) need an explicit
refresh to show up in the aggregates.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import logging

import asyncpg

from .sql import (
    CAGG_REFRESH_ORDER,
    REFRESH_CAGG_SQL,
    TW_CAGG,
    TW_EXISTS_SQL,
    TW_FILL_TASK,
    TW_START_FILL_SQL,
)

_LOGGER = logging.getLogger(__name__)

REFRESH_PIECE = timedelta(days=30)
# TimescaleDB rejects a window that doesn't cover a whole bucket (a day, at most).
MIN_REFRESH = timedelta(days=1)
REFRESH_TIMEOUT = 1800  # seconds, per CALL
# Buckets this close to now are still filling up; the policies refresh them.
REFRESH_END_LAG = timedelta(hours=1)

# Errors that a retry of the whole refresh can get past, unlike a broken extension.
_RETRYABLE_ERRORS = (
    asyncpg.PostgresConnectionError,
    asyncpg.OperatorInterventionError,  # shutting down, or a statement timeout
    asyncpg.TransactionRollbackError,  # deadlock
    asyncpg.InsufficientResourcesError,
    asyncpg.ObjectNotInPrerequisiteStateError,  # lock not available
)


def _floor_day(value: datetime) -> datetime:
    value = value.astimezone(UTC)
    return value.replace(hour=0, minute=0, second=0, microsecond=0)


def _ceil_day(value: datetime) -> datetime:
    floored = _floor_day(value)
    return floored if floored == value.astimezone(UTC) else floored + timedelta(days=1)


def refresh_window(
    start: datetime, end: datetime, now: datetime | None = None
) -> tuple[datetime, datetime] | None:
    """Return the day-aligned window to refresh, or None if it's empty.

    ``start`` is floored to the day (UTC); ``end`` is ceiled to the day but
    capped at ``now - 1 hour``. TimescaleDB only refreshes whole buckets.
    """
    now = now or datetime.now(UTC)
    lo = _floor_day(start)
    hi = min(_ceil_day(end), now - REFRESH_END_LAG)
    if hi <= lo:
        return None
    return lo, hi


def oldest_refreshable(retention_raw_days: int, now: datetime | None = None) -> datetime | None:
    """Return the first day whose raw data the retention policy still keeps whole.

    Refreshing earlier buckets would empty them: TimescaleDB recomputes them from
    raw chunks that are gone. None means that there's no raw retention.
    """
    if retention_raw_days <= 0:
        return None
    return _ceil_day((now or datetime.now(UTC)) - timedelta(days=retention_raw_days))


def refresh_pieces(lo: datetime, hi: datetime) -> list[tuple[datetime, datetime]]:
    """Split [lo, hi) into pieces of REFRESH_PIECE; the last takes a remainder under a day."""
    pieces = []
    while lo < hi:
        piece_end = lo + REFRESH_PIECE
        if hi - piece_end < MIN_REFRESH:
            piece_end = hi
        pieces.append((lo, piece_end))
        lo = piece_end
    return pieces


async def refresh_aggregates(conn: asyncpg.Connection, start: datetime, end: datetime) -> None:
    """Refresh every continuous aggregate over [start, end), in dependency order.

    ``conn`` must have no open transaction.
    """
    window = refresh_window(start, end)
    if window is None or window[1] - window[0] < MIN_REFRESH:
        return  # nothing, or only today: the refresh policies cover that
    pieces = refresh_pieces(*window)
    _LOGGER.debug("Refreshing continuous aggregates from %s to %s", *window)
    # Before the others: the state change aggregates, refreshed last, tell whether
    # the whole refresh was done (SNAPSHOT_NOT_AGGREGATED_SQL).
    if await conn.fetchval(TW_EXISTS_SQL) is True:
        await _refresh_time_weighted(conn, pieces)
    for cagg in CAGG_REFRESH_ORDER:
        for lo, hi in pieces:
            await conn.execute(REFRESH_CAGG_SQL, cagg, lo, hi, timeout=REFRESH_TIMEOUT)


async def _refresh_time_weighted(
    conn: asyncpg.Connection, pieces: list[tuple[datetime, datetime]]
) -> None:
    """Refresh the optional time-weighted aggregate (WP9).

    It depends on an extension that can break on its own, for example if the
    database moves to an image without it. That must not hold up the backfill or
    the other aggregates, so housekeeping refreshes it again later.
    """
    try:
        for lo, hi in pieces:
            await conn.execute(REFRESH_CAGG_SQL, TW_CAGG, lo, hi, timeout=REFRESH_TIMEOUT)
    except _RETRYABLE_ERRORS:
        raise
    except asyncpg.PostgresError as err:
        _LOGGER.warning("Couldn't refresh %s (%r); trying again later", TW_CAGG, err)
        await conn.execute(TW_START_FILL_SQL, TW_FILL_TASK)
