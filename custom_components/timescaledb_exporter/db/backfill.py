"""Background copy of the legacy hypertable into the v2 schema (WP5).

V008 renamed the v1 ``ha_states`` to ``ha_states_legacy`` and created the v2
table empty. This task copies the legacy rows across, one day-window at a time
and newest first, so recent history shows up first. Progress is stored in
``ha_backfill_progress`` after every window (in the same transaction as the
copy), so the task resumes where it stopped after a restart or an error, and
the idempotent inserts make a repeated window harmless. Once everything is
copied, the continuous aggregates are refreshed over the copied period, oldest
first, also resumably.

A finished backfill starts copying again if the raw retention is raised, for as long
as the legacy table exists.

Live data comes first: the task pauses while the writer isn't connected or the
disk spool still has records to replay.

The legacy objects are kept, frozen (V008 removed their refresh and retention
policies), until the user calls the ``drop_legacy_data`` service. Their
retention is deliberately not re-applied once the backfill is done: dropping
legacy chunks by age would silently lose the aggregated history that only the
legacy continuous aggregates hold, which ``drop_legacy_data`` asks the user to
accept explicitly.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
import contextlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import logging
import time
from typing import TYPE_CHECKING, Any

import asyncpg
from homeassistant.helpers import issue_registry as ir

from ..const import (
    CONF_COMPRESSION_AFTER_DAYS,
    CONF_RETENTION_RAW_DAYS,
    DEFAULT_COMPRESSION_AFTER_DAYS,
    DEFAULT_RETENTION_RAW_DAYS,
    DOMAIN,
    ISSUE_BACKFILL_FAILED,
    ISSUE_LEGACY_DATA_READY_TO_DROP,
    BackfillPhase,
    WriterState,
)
from .aggregates import floor_day, refresh_aggregates
from .sql import (
    BACKFILL_CHUNKS_TO_COMPRESS_SQL,
    BACKFILL_COPY_WINDOW_SQL,
    BACKFILL_READ_PROGRESS_SQL,
    BACKFILL_REOPEN_SQL,
    BACKFILL_SET_BOUNDS_SQL,
    BACKFILL_SET_COPIED_SQL,
    BACKFILL_SET_DONE_SQL,
    BACKFILL_SET_REFRESHED_SQL,
    BACKFILL_START_REFRESH_SQL,
    BACKFILL_TASK,
    BACKFILL_TRY_LOCK_SQL,
    BACKFILL_UNLOCK_SQL,
    COMPRESS_CHUNK_SQL,
    DAY_HAS_DROPPED_ROWS_SQL,
    DROP_LEGACY_CAGG_SQL,
    DROP_LEGACY_TABLE_SQL,
    LEGACY_BOUNDS_SQL,
    LEGACY_CAGG_BUCKET_WIDTHS,
    LEGACY_CAGG_HAS_BUCKETS_BEFORE_SQL,
    LEGACY_CAGGS,
    LEGACY_HAS_ROWS_SQL,
    LEGACY_TABLE_EXISTS_SQL,
    RAW_CHUNK_RANGES_SQL,
    REGCLASS_EXISTS_SQL,
)

if TYPE_CHECKING:
    from homeassistant.config_entries import ConfigEntry
    from homeassistant.core import HomeAssistant

    from ..spool import DiskSpool
    from .writer import TimescaleExporter

_LOGGER = logging.getLogger(__name__)

COPY_WINDOW = timedelta(days=1)
COPY_TIMEOUT = 900  # seconds, per window
REFRESH_STEP = timedelta(days=30)
DROP_TIMEOUT = 600  # seconds; waits for locks held by policy jobs
DROP_LOCK_ATTEMPTS = 10  # one per second; a finished backfill only checks for more to copy
WINDOW_PAUSE = 0.5  # seconds between windows
LIVE_POLL = 5.0  # seconds between checks while paused for live data
CLOSE_TIMEOUT = 5  # seconds to wait for a cancelled query to end when closing
RETRY_DELAY = 300.0  # seconds after a failed run
MAX_FAILURES = 5  # consecutive failed runs before giving up until restart
PROGRESS_LOG_EVERY = 10  # windows

# Errors that mean the database went away, not that the backfill is broken:
# retried without counting towards MAX_FAILURES.
CONNECTION_ERRORS: tuple[type[BaseException], ...] = (
    OSError,
    asyncpg.InterfaceError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.OperatorInterventionError,
)
# ...except these, which subclass them but mean a statement ran too long (a
# client-side timeout is TimeoutError, an OSError; a server statement_timeout is
# QueryCanceledError, an OperatorInterventionError). Retrying the same window
# would time out again, so they count as failures.
TIMEOUT_ERRORS: tuple[type[BaseException], ...] = (
    TimeoutError,
    asyncpg.QueryCanceledError,
)


def is_connection_error(err: BaseException) -> bool:
    """Return True if ``err`` means the database went away (not a timeout)."""
    return isinstance(err, CONNECTION_ERRORS) and not isinstance(err, TIMEOUT_ERRORS)


def rows_from_status(status: str) -> int:
    """Return the row count of a command tag such as ``INSERT 0 42``."""
    try:
        return int(status.rsplit(" ", 1)[-1])
    except (ValueError, IndexError):
        return 0


def effective_lower(lower_bound: datetime, retention_raw_days: int, now: datetime) -> datetime:
    """Return the oldest time worth copying: retention drops anything older.

    A whole day, so that the aggregates of the oldest day see all of its rows. The
    retention policy keeps that day too: it only drops chunks that are too old entirely.
    """
    if retention_raw_days > 0:
        return max(lower_bound, floor_day(now - timedelta(days=retention_raw_days)))
    return lower_bound


@dataclass
class BackfillProgress:
    """A row of ``ha_backfill_progress``."""

    phase: str
    lower_bound: datetime | None = None
    upper_bound: datetime | None = None
    copy_done_from: datetime | None = None
    refresh_done_until: datetime | None = None
    rows_copied: int = 0
    completed_at: datetime | None = None

    @classmethod
    def from_record(cls, record: asyncpg.Record) -> BackfillProgress:
        return cls(**dict(record))


async def read_progress(conn: asyncpg.Connection) -> BackfillProgress | None:
    """Read the legacy backfill's progress row (None if it's missing)."""
    record = await conn.fetchrow(BACKFILL_READ_PROGRESS_SQL, BACKFILL_TASK)
    return BackfillProgress.from_record(record) if record is not None else None


async def _close_connection(conn: asyncpg.Connection) -> None:
    """Close the backfill's connection instead of handing it back to the pool.

    Handing it back resets it first, which logs an error if the backfill was stopped
    inside a transaction, or if the database goes away meanwhile (D8). Closing also
    frees the advisory lock. It waits until the server has stopped a cancelled query:
    terminate() wouldn't, and the query would go on and keep the lock.
    """
    try:
        await conn.close(timeout=CLOSE_TIMEOUT)
    except Exception as err:
        _LOGGER.debug("The backfill's connection didn't close cleanly: %r", err)


# ── Dropping the legacy objects ─────────────────────────────────────────────


class LegacyDropRefused(Exception):
    """drop_legacy_data can't run now; ``key`` names the translated reason."""

    def __init__(self, key: str, placeholders: dict[str, str] | None = None) -> None:
        super().__init__(key, placeholders)
        self.key = key
        self.placeholders = placeholders or {}


async def _drop_legacy_objects(conn: asyncpg.Connection) -> None:
    """Drop the legacy continuous aggregates and hypertable, in one transaction."""
    async with conn.transaction():
        for cagg in LEGACY_CAGGS:
            await conn.execute(DROP_LEGACY_CAGG_SQL.format(cagg=cagg), timeout=DROP_TIMEOUT)
        await conn.execute(DROP_LEGACY_TABLE_SQL, timeout=DROP_TIMEOUT)


async def _existing_legacy_caggs(conn: asyncpg.Connection) -> list[str]:
    return [cagg for cagg in LEGACY_CAGGS if await conn.fetchval(REGCLASS_EXISTS_SQL, cagg)]


async def drop_legacy_data(conn: asyncpg.Connection, include_aggregates: bool) -> bool:
    """Drop ``ha_states_legacy`` and the legacy continuous aggregates.

    Refuses (LegacyDropRefused) until the backfill is done, and, unless
    ``include_aggregates``, while a legacy aggregate holds buckets older than
    what was copied: that history exists nowhere else, and dropping the table
    drops the aggregates built on it. Returns False if there was nothing left
    to drop. Holds the backfill's lock, so a finished backfill can't start copying
    again meanwhile.
    """
    await _require_done(conn)
    for _ in range(DROP_LOCK_ATTEMPTS):
        if await conn.fetchval(BACKFILL_TRY_LOCK_SQL):
            break
        await asyncio.sleep(1)
    else:
        await _require_done(conn)
        raise LegacyDropRefused("backfill_not_done", {"phase": "unknown"})
    try:
        return await _drop_if_copied(conn, include_aggregates, await _require_done(conn))
    finally:
        # If the connection is gone, so is the lock.
        with contextlib.suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
            await conn.execute(BACKFILL_UNLOCK_SQL)


async def _require_done(conn: asyncpg.Connection) -> BackfillProgress:
    progress = await read_progress(conn)
    if progress is None or progress.phase != BackfillPhase.DONE:
        raise LegacyDropRefused(
            "backfill_not_done", {"phase": progress.phase if progress else "unknown"}
        )
    return progress


async def _drop_if_copied(
    conn: asyncpg.Connection, include_aggregates: bool, progress: BackfillProgress
) -> bool:
    caggs = await _existing_legacy_caggs(conn)
    if not caggs and not await conn.fetchval(LEGACY_TABLE_EXISTS_SQL):
        return False

    # copy_done_from is where the copy stopped: the effective lower bound in
    # force when it finished. Nothing older is in the v2 table. Only buckets
    # wholly before it are lost: the bucket containing it is rebuilt from the
    # copied rows (rows it had from before a retention cut are dropped, as the
    # retention asks).
    copied_from = progress.copy_done_from or progress.lower_bound
    if not include_aggregates and copied_from is not None:
        for cagg in caggs:
            sql = LEGACY_CAGG_HAS_BUCKETS_BEFORE_SQL.format(cagg=cagg)
            width = LEGACY_CAGG_BUCKET_WIDTHS[cagg]
            if await conn.fetchval(sql, copied_from, width, timeout=DROP_TIMEOUT):
                raise LegacyDropRefused(
                    "legacy_aggregates_have_history",
                    {"aggregate": cagg, "since": copied_from.date().isoformat()},
                )

    await _drop_legacy_objects(conn)
    return True


# ── The backfill task ───────────────────────────────────────────────────────


class LegacyBackfill:
    """Resumable background copy of ``ha_states_legacy`` into ``ha_states``.

    Register ``async_on_ready`` as a connection supervisor ready callback. It
    only starts the task (if it isn't running, done, or given up), so it's
    cheap and idempotent.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        exporter: TimescaleExporter,
        spool: DiskSpool | None = None,
        *,
        retry_delay: float = RETRY_DELAY,
        window_pause: float = WINDOW_PAUSE,
        live_poll: float = LIVE_POLL,
    ) -> None:
        """Initialize the backfill (it starts on the first ready callback)."""
        self._hass = hass
        self._entry = entry
        self._exporter = exporter
        self._spool = spool
        self._retry_delay = retry_delay
        self._window_pause = window_pause
        self._live_poll = live_poll
        self._task: asyncio.Task[None] | None = None
        self._failures = 0
        self._recheck = False  # the options changed since the last run started
        self.gave_up = False
        self.progress: BackfillProgress | None = None
        # Test hook: called after each committed copy window.
        self.after_window: Callable[[BackfillProgress], Any] | None = None

    # ── Exposed state (WP8 turns these into sensors) ────────────────────────

    @property
    def backfill_phase(self) -> str | None:
        """Return the phase: ``copy``, ``refresh``, ``done``, or None if not read yet."""
        return self.progress.phase if self.progress else None

    @property
    def backfill_progress(self) -> float | None:
        """Return copy progress as 0-100 %, 100 once copying is done."""
        progress = self.progress
        if progress is None:
            return None
        if progress.phase != BackfillPhase.COPY:
            return 100.0
        upper, done_from = progress.upper_bound, progress.copy_done_from
        if progress.lower_bound is None or upper is None or done_from is None:
            return 0.0
        lower = self._effective_lower(progress.lower_bound)
        total = (upper - lower).total_seconds()
        if total <= 0:
            return 100.0
        pct = (upper - done_from).total_seconds() / total * 100
        return round(min(max(pct, 0.0), 100.0), 2)

    @property
    def running(self) -> bool:
        """Return True while the background task runs."""
        return self._task is not None and not self._task.done()

    # ── Lifecycle ────────────────────────────────────────────────────────────

    async def async_on_ready(self, pool: asyncpg.Pool) -> None:
        """Supervisor ready callback: start the task unless it's running or finished."""
        if self.running or self.gave_up:
            return
        if self.backfill_phase == BackfillPhase.DONE and not self._recheck:
            return
        self._task = self._entry.async_create_background_task(
            self._hass, self.run(pool), "timescaledb_exporter legacy backfill"
        )

    async def async_options_changed(self, pool: asyncpg.Pool | None) -> None:
        """Check whether a longer raw retention wants more of the legacy data.

        Call it once the new retention policy is in place, or the old one could drop
        what's copied. Without a pool, the check waits for the next ready callback.
        """
        self._recheck = True  # a run in progress checks again before it ends
        if pool is not None:
            await self.async_on_ready(pool)

    async def stop(self) -> None:
        """Cancel the task; progress is saved after every window, so it resumes later."""
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def run(self, pool: asyncpg.Pool) -> None:
        """Run the backfill to completion, retrying failed runs from the saved progress."""
        while True:
            self._recheck = False
            try:
                await self.run_once(pool)
            except asyncio.CancelledError:
                raise
            except Exception as err:
                if is_connection_error(err):
                    # The database went away: wait for the writer to reconnect
                    # instead of counting it as a failure.
                    _LOGGER.warning(
                        "Legacy backfill interrupted (%r); resuming once reconnected", err
                    )
                    await asyncio.sleep(min(self._retry_delay, 60))
                    await self._wait_for_live()
                    continue
                self._failures += 1
                _LOGGER.exception(
                    "Legacy backfill failed (attempt %d of %d)", self._failures, MAX_FAILURES
                )
                if self._failures >= MAX_FAILURES:
                    self.gave_up = True
                    _LOGGER.error(
                        "Legacy backfill failed %d times in a row; giving up until Home "
                        "Assistant restarts",
                        self._failures,
                    )
                    ir.async_create_issue(
                        self._hass,
                        DOMAIN,
                        ISSUE_BACKFILL_FAILED,
                        is_fixable=False,
                        severity=ir.IssueSeverity.ERROR,
                        translation_key=ISSUE_BACKFILL_FAILED,
                        # Braces would break the translation's formatting.
                        translation_placeholders={
                            "error": repr(err)[:500].replace("{", "(").replace("}", ")")
                        },
                    )
                    return
                await asyncio.sleep(self._retry_delay)
                continue
            self._failures = 0
            ir.async_delete_issue(self._hass, DOMAIN, ISSUE_BACKFILL_FAILED)
            if not self._recheck:
                return

    async def run_once(self, pool: asyncpg.Pool) -> None:
        """Take the advisory lock on a dedicated connection and advance the backfill."""
        conn = await pool.acquire()
        try:
            if not await conn.fetchval(BACKFILL_TRY_LOCK_SQL):
                _LOGGER.info(
                    "The legacy data is being copied or dropped elsewhere; not starting here"
                )
                return
            await self._backfill(conn)
        finally:
            # Shielded, so stopping can't interrupt it; it goes on in the background.
            await asyncio.shield(_close_connection(conn))

    # ── Steps ────────────────────────────────────────────────────────────────

    async def _backfill(self, conn: asyncpg.Connection) -> None:
        progress = await self._read(conn)
        if progress is None:
            _LOGGER.warning("No legacy backfill progress row in ha_backfill_progress; skipping")
            return
        if progress.phase == BackfillPhase.DONE:
            if not await self._legacy_exists(conn):
                ir.async_delete_issue(self._hass, DOMAIN, ISSUE_LEGACY_DATA_READY_TO_DROP)
                return
            if not await self._reopen(conn):
                return
            progress = self.progress
            assert progress is not None

        if not await self._legacy_exists(conn):
            _LOGGER.debug("No ha_states_legacy table; nothing to backfill")
            await self._set_done(conn)
            return

        if progress.lower_bound is None:
            bounds = await conn.fetchrow(LEGACY_BOUNDS_SQL, timeout=COPY_TIMEOUT)
            if bounds["lo"] is None:
                # Fresh install: V008 renamed an empty table. Nothing to keep.
                _LOGGER.info("Legacy table is empty; dropping the legacy objects")
                await _drop_legacy_objects(conn)
                await self._set_done(conn)
                return
            await conn.execute(BACKFILL_SET_BOUNDS_SQL, BACKFILL_TASK, bounds["lo"], bounds["hi"])
            progress = await self._read(conn)
            assert progress is not None
            _LOGGER.info(
                "Starting the legacy backfill: copying %s to %s into the v2 table, newest first%s",
                self._effective_lower(bounds["lo"]).isoformat(),
                bounds["hi"].isoformat(),
                self._retention_note(bounds["lo"]),
            )

        while True:
            assert self.progress is not None
            if self.progress.phase == BackfillPhase.COPY:
                await self._copy(conn)
            # Before the refresh, which would empty the aggregates of dropped rows.
            if await self._reopen(conn):
                continue
            await self._refresh(conn)
            # The retention may have been raised since the copy ended.
            if not await self._reopen(conn):
                break
        await self._set_done(conn)
        assert self.progress is not None
        _LOGGER.info(
            "Legacy backfill done: %d rows copied. Call timescaledb_exporter.drop_legacy_data "
            "to free the space the legacy data takes",
            self.progress.rows_copied,
        )
        ir.async_create_issue(
            self._hass,
            DOMAIN,
            ISSUE_LEGACY_DATA_READY_TO_DROP,
            is_fixable=False,
            # Kept across restarts until drop_legacy_data deletes it: a done
            # backfill doesn't run again to recreate it.
            is_persistent=True,
            severity=ir.IssueSeverity.WARNING,
            translation_key=ISSUE_LEGACY_DATA_READY_TO_DROP,
        )

    async def _reopen(self, conn: asyncpg.Connection) -> bool:
        """Go back to copying if ``ha_states`` lacks legacy rows the retention asks for.

        That's the case after raising it. If it was lowered before, the retention policy
        has dropped copied rows as well.
        """
        progress = self.progress
        assert progress is not None
        if (
            progress.lower_bound is None
            or progress.upper_bound is None
            or progress.copy_done_from is None
        ):
            return False
        lower = self._effective_lower(progress.lower_bound)
        copy_from = await self._missing_until(
            conn, lower, progress.copy_done_from, progress.upper_bound
        )
        if copy_from is None:
            return False
        await conn.execute(BACKFILL_REOPEN_SQL, BACKFILL_TASK, copy_from)
        await self._read(conn)
        ir.async_delete_issue(self._hass, DOMAIN, ISSUE_LEGACY_DATA_READY_TO_DROP)
        _LOGGER.info(
            "Resuming the legacy backfill for the current raw data retention: copying %s to %s%s",
            lower.isoformat(),
            copy_from.isoformat(),
            self._retention_note(progress.lower_bound),
        )
        return True

    async def _missing_until(
        self, conn: asyncpg.Connection, lower: datetime, copied_from: datetime, upper: datetime
    ) -> datetime | None:
        """Return the end of the newest range in [lower, upper) with legacy rows to copy."""
        dropped_until = await self._dropped_until(conn, max(copied_from, lower), upper)
        if dropped_until is not None:
            return dropped_until
        if lower < copied_from and await self._legacy_has_rows(conn, lower, copied_from):
            return copied_from
        return None

    async def _dropped_until(
        self, conn: asyncpg.Connection, copied_from: datetime, upper: datetime
    ) -> datetime | None:
        """Return the end of the newest range in [copied_from, upper) that was dropped.

        The retention policy drops whole chunks, so that's where legacy rows have no
        chunk in ``ha_states``. Any new row in the range recreates its chunk and hides
        this, so it's checked before each window is copied.
        """
        end = upper
        for chunk in await conn.fetch(RAW_CHUNK_RANGES_SQL, copied_from, upper):
            if await self._legacy_has_rows(conn, chunk["range_end"], end):
                return end
            end = min(end, chunk["range_start"])
        return end if await self._legacy_has_rows(conn, copied_from, end) else None

    @staticmethod
    async def _legacy_has_rows(conn: asyncpg.Connection, start: datetime, end: datetime) -> bool:
        if start >= end:
            return False
        return bool(await conn.fetchval(LEGACY_HAS_ROWS_SQL, start, end, timeout=COPY_TIMEOUT))

    async def _copy(self, conn: asyncpg.Connection) -> None:
        """Copy day-windows from newest to oldest until the effective lower bound."""
        progress = self.progress
        assert progress is not None
        assert progress.lower_bound is not None and progress.upper_bound is not None
        windows = 0
        started = time.monotonic()
        while True:
            assert progress.copy_done_from is not None
            lower = self._effective_lower(progress.lower_bound)
            if progress.copy_done_from <= lower:
                break
            await self._wait_for_live()

            dropped_until = await self._dropped_until(
                conn, progress.copy_done_from, progress.upper_bound
            )
            if dropped_until is not None:
                # The retention was lowered and raised again before the copy went on.
                await conn.execute(BACKFILL_REOPEN_SQL, BACKFILL_TASK, dropped_until)
                progress.copy_done_from = dropped_until

            win_end = progress.copy_done_from
            win_start = max(win_end - COPY_WINDOW, lower)
            async with conn.transaction():
                status = await conn.execute(
                    BACKFILL_COPY_WINDOW_SQL, win_start, win_end, timeout=COPY_TIMEOUT
                )
                copied = rows_from_status(status)
                await conn.execute(BACKFILL_SET_COPIED_SQL, BACKFILL_TASK, win_start, copied)
            progress.copy_done_from = win_start
            progress.rows_copied += copied
            windows += 1

            await self._compress_copied_chunks(conn, win_start)

            if windows % PROGRESS_LOG_EVERY == 0:
                _LOGGER.info(
                    "Legacy backfill: %.1f %% of the time range copied (%d rows, %d windows "
                    "in %.0f s)",
                    self.backfill_progress or 0.0,
                    progress.rows_copied,
                    windows,
                    time.monotonic() - started,
                )
            if self.after_window is not None:
                self.after_window(progress)
            await asyncio.sleep(self._window_pause)

        lower = self._effective_lower(progress.lower_bound)
        await conn.execute(BACKFILL_START_REFRESH_SQL, BACKFILL_TASK, lower)
        progress.phase = BackfillPhase.REFRESH
        progress.refresh_done_until = lower
        _LOGGER.info(
            "Legacy backfill: copy done (%d rows); refreshing the continuous aggregates",
            progress.rows_copied,
        )

    async def _compress_copied_chunks(
        self, conn: asyncpg.Connection, copied_from: datetime
    ) -> None:
        """Compress the chunks that are fully copied and past the compression age.

        Keeps the new table in its steady-state shape and later windows fast. A
        chunk that fails (e.g. the compression policy got to it first) is left
        for the policy.
        """
        days = self._entry.options.get(CONF_COMPRESSION_AFTER_DAYS, DEFAULT_COMPRESSION_AFTER_DAYS)
        older_than = datetime.now(UTC) - timedelta(days=days)
        if copied_from >= older_than:
            return
        for record in await conn.fetch(BACKFILL_CHUNKS_TO_COMPRESS_SQL, copied_from, older_than):
            try:
                await conn.execute(COMPRESS_CHUNK_SQL, record["chunk"], timeout=COPY_TIMEOUT)
            except asyncpg.PostgresError as err:
                _LOGGER.debug("Couldn't compress %s: %r", record["chunk"], err)

    async def _refresh(self, conn: asyncpg.Connection) -> None:
        """Refresh the aggregates over the copied period, oldest first, in 30-day steps."""
        progress = self.progress
        assert progress is not None
        if (
            progress.lower_bound is None
            or progress.upper_bound is None
            or progress.refresh_done_until is None
        ):
            return
        end = progress.upper_bound
        last_day = floor_day(end)
        if await conn.fetchval(DAY_HAS_DROPPED_ROWS_SQL, last_day, timeout=COPY_TIMEOUT):
            # Rows written after the upgrade on that day were dropped, and nothing has
            # them any more. The day's aggregates would lose them.
            end = last_day
        while progress.refresh_done_until < end:
            await self._wait_for_live()
            # The raw data may have been dropped since it was copied (the retention was
            # lowered, or a day has passed): refreshing would empty the aggregates there.
            start = max(progress.refresh_done_until, self._effective_lower(progress.lower_bound))
            step_end = min(start + REFRESH_STEP, end)
            if start < step_end:
                await refresh_aggregates(conn, start, step_end)
            await conn.execute(BACKFILL_SET_REFRESHED_SQL, BACKFILL_TASK, step_end)
            progress.refresh_done_until = step_end

    # ── Helpers ──────────────────────────────────────────────────────────────

    async def _read(self, conn: asyncpg.Connection) -> BackfillProgress | None:
        self.progress = await read_progress(conn)
        return self.progress

    async def _set_done(self, conn: asyncpg.Connection) -> None:
        await conn.execute(BACKFILL_SET_DONE_SQL, BACKFILL_TASK)
        await self._read(conn)

    @staticmethod
    async def _legacy_exists(conn: asyncpg.Connection) -> bool:
        return bool(await conn.fetchval(LEGACY_TABLE_EXISTS_SQL))

    def _effective_lower(self, lower_bound: datetime) -> datetime:
        days = self._entry.options.get(CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS)
        return effective_lower(lower_bound, days, datetime.now(UTC))

    def _retention_note(self, lower_bound: datetime) -> str:
        """Say so, for the log, if the retention leaves out some of the legacy data."""
        if self._effective_lower(lower_bound) <= lower_bound:
            return ""
        days = self._entry.options.get(CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS)
        return f" (older data is left out: raw data is kept for {days} days)"

    def _live_ok(self) -> bool:
        spool_pending = self._spool.pending_records if self._spool is not None else 0
        return self._exporter.state == WriterState.CONNECTED and spool_pending == 0

    async def _wait_for_live(self) -> None:
        """Pause while the writer isn't connected or the spool has records to replay."""
        if self._live_ok():
            return
        _LOGGER.debug("Legacy backfill paused: live data first")
        while not self._live_ok():  # noqa: ASYNC110 - polling writer state
            await asyncio.sleep(self._live_poll)
        _LOGGER.debug("Legacy backfill resumed")
