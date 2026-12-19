"""Continuous aggregate refresh over a historic window (WP4 spool replay, WP5 backfill).

The refresh policies only look back a few days, so rows written for older times
(replayed from the spool, or copied from the legacy table) need an explicit
refresh to show up in the aggregates.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import logging

import asyncpg

from .sql import CAGG_REFRESH_ORDER, REFRESH_CAGG_SQL

_LOGGER = logging.getLogger(__name__)

REFRESH_PIECE = timedelta(days=30)
REFRESH_TIMEOUT = 1800  # seconds, per CALL
# Buckets this close to now are still filling up; the policies refresh them.
REFRESH_END_LAG = timedelta(hours=1)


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


def refresh_pieces(lo: datetime, hi: datetime) -> list[tuple[datetime, datetime]]:
    """Split [lo, hi) into pieces of at most REFRESH_PIECE."""
    pieces = []
    while lo < hi:
        piece_end = min(lo + REFRESH_PIECE, hi)
        pieces.append((lo, piece_end))
        lo = piece_end
    return pieces


async def refresh_aggregates(conn: asyncpg.Connection, start: datetime, end: datetime) -> None:
    """Refresh every continuous aggregate over [start, end), in dependency order.

    ``conn`` must have no open transaction.
    """
    window = refresh_window(start, end)
    if window is None:
        return
    pieces = refresh_pieces(*window)
    _LOGGER.debug("Refreshing continuous aggregates from %s to %s", *window)
    for cagg in CAGG_REFRESH_ORDER:
        for lo, hi in pieces:
            await conn.execute(REFRESH_CAGG_SQL, cagg, lo, hi, timeout=REFRESH_TIMEOUT)
