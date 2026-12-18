"""Buffered batch writer for TimescaleDB state change ingestion.

Guarantees (WP2 in docs/IMPROVEMENT_PLAN.md):

- Transient errors are retried forever with capped exponential backoff. A batch
  stays at the head of the queue until it's written, so nothing is lost unless
  the queue overflows.
- Every write is idempotent (``ON CONFLICT (entity_id, time) DO NOTHING``), so
  rewriting a batch after an ambiguous failure is safe.
- One bad row never drops a batch: on a permanent error the batch is split in
  halves until the bad row is found, and that row goes to ``ha_dead_letter``.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
import contextlib
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from fnmatch import fnmatch
from itertools import islice
import logging
import math
import random
import time
from typing import Any

import asyncpg
from asyncpg.exceptions import _base as asyncpg_base

from ..const import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_MAX_QUEUE_SIZE,
    IGNORED_STATES,
    Origin,
    WriterState,
)
from .serialize import json_dumps, sanitize_text, serialize_attributes
from .sql import INSERT_DEAD_LETTER_SQL, UPSERT_METADATA_SQL, WRITE_STATES_SQL

_LOGGER = logging.getLogger(__name__)


class RowEncodingError(ValueError):
    """A row's attributes couldn't be serialized to JSON."""


# Errors caused by the data itself: retrying can't help, so the bad row is
# isolated and dead-lettered. ``asyncpg_base.DataError`` is asyncpg's client-side
# error for a parameter it can't encode (an InterfaceError subclass, so it must
# be matched before the transient InterfaceError).
PERMANENT_ERRORS: tuple[type[BaseException], ...] = (
    asyncpg.DataError,
    asyncpg.IntegrityConstraintViolationError,
    asyncpg.CharacterNotInRepertoireError,
    asyncpg.UntranslatableCharacterError,
    asyncpg_base.DataError,
    RowEncodingError,
)

# Expected transient errors, logged without a traceback. Any other exception is
# also treated as transient, but logged with a traceback on its first occurrence.
EXPECTED_TRANSIENT_ERRORS: tuple[type[BaseException], ...] = (
    OSError,
    TimeoutError,
    asyncio.TimeoutError,
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.QueryCanceledError,
    asyncpg.UndefinedTableError,
)

# Statement timeouts: the batch may simply be too slow, so it is halved.
_TIMEOUT_ERRORS: tuple[type[BaseException], ...] = (
    TimeoutError,
    asyncio.TimeoutError,
    asyncpg.QueryCanceledError,
)

STATEMENT_TIMEOUT = 30  # seconds, per write statement
MAX_BACKOFF = 60  # seconds
DISCONNECTED_AFTER = 60  # seconds of continuous failure before DISCONNECTED
METADATA_REFRESH_INTERVAL = 600  # seconds; rewrite unchanged metadata this often
STOP_DRAIN_TIMEOUT = 10  # seconds stop() spends writing what's left

# Queue fill level (fraction of max_queue_size) that triggers the "filling up"
# warning, and the level it must fall back under before warning again.
_QUEUE_WARN_HIGH = 0.8
_QUEUE_WARN_LOW = 0.5


@dataclass(frozen=True, slots=True)
class StateChange:
    """Immutable representation of a Home Assistant state change."""

    time: datetime  # new_state.last_updated
    entity_id: str
    state: str | None
    state_numeric: float | None
    attributes: dict[str, Any] | None
    context_id: str | None
    # True if old_state is None or the state string changed; None = unknown.
    is_state_change: bool | None = None
    origin: Origin = Origin.LIVE


# WP6 adds more item types (for example lifecycle markers).
type QueueItem = StateChange


@dataclass
class ExporterStats:
    """Runtime statistics for the exporter."""

    total_writes: int = 0  # rows inserted into ha_states
    total_duplicates: int = 0  # rows skipped by ON CONFLICT DO NOTHING
    total_dead_lettered: int = 0  # rows moved to ha_dead_letter
    total_dropped: int = 0  # rows lost (queue full, or dead-letter insert failed)
    total_errors: int = 0  # failed write attempts
    total_retries: int = 0  # retries scheduled after a transient error
    last_flush_at: datetime | None = None
    queue_high_watermark: int = 0


def parse_state_numeric(state: str | None) -> float | None:
    """Parse a state string to a finite float, or None for anything else."""
    if state is None or state in IGNORED_STATES:
        return None
    try:
        value = float(state)
    except (ValueError, TypeError):
        return None
    return value if math.isfinite(value) else None


def backoff_delay(attempt: int) -> float:
    """Return the jittered delay before retry ``attempt`` (1-based)."""
    return min(MAX_BACKOFF, 2 ** (attempt - 1)) * random.uniform(0.8, 1.2)


def _parse_insert_count(status: str | None) -> int | None:
    """Return n from an ``INSERT 0 <n>`` command tag, or None if unparsable."""
    if not isinstance(status, str):
        return None
    parts = status.split()
    if len(parts) == 3 and parts[0] == "INSERT" and parts[2].isdigit():
        return int(parts[2])
    return None


def _safe_text(value: str | None) -> str | None:
    """Make text storable no matter what: no NULs, no lone surrogates."""
    if value is None:
        return None
    return value.replace("\x00", "").encode("utf-8", "backslashreplace").decode("utf-8")


def _dead_letter_payload(row: StateChange) -> str:
    """Return a JSON description of ``row`` that always fits a TEXT column."""
    try:
        data = asdict(row)
        data["time"] = row.time.isoformat()
        data["origin"] = str(row.origin)
        payload = json_dumps(data)
    except Exception:
        payload = repr(row)
    return _safe_text(payload) or ""


class _NoPoolError(Exception):
    """Raised when a write is attempted after the pool was withdrawn."""


class _DeadlineReached(Exception):
    """Raised inside the writer when a drain() deadline passes."""


class TimescaleExporter:
    """Buffered async writer that batches state changes into TimescaleDB."""

    def __init__(
        self,
        pool: asyncpg.Pool | None,
        batch_size: int = DEFAULT_BATCH_SIZE,
        flush_interval: float = DEFAULT_FLUSH_INTERVAL,
        excluded_entity_globs: list[str] | None = None,
        excluded_domains: list[str] | None = None,
        max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE,
        on_undefined_table: Callable[[], None] | None = None,
    ) -> None:
        """Initialize the exporter.

        ``on_undefined_table`` is called when a write fails because a table is
        missing (WP3's supervisor uses it to re-run migrations).
        """
        self._pool: asyncpg.Pool | None = None
        self._batch_size = max(1, int(batch_size))
        self._flush_interval = flush_interval
        self._excluded_entity_globs = excluded_entity_globs or []
        self._excluded_domains = set(excluded_domains or [])
        self._max_queue_size = max_queue_size
        self._on_undefined_table = on_undefined_table

        self._queue: deque[QueueItem] = deque()
        # The batch being written. It is still at the head of the queue and is
        # removed only once it's written or dead-lettered.
        self._pending: list[QueueItem] = []
        # id()s of pending rows already dead-lettered, so a retry of a partly
        # isolated batch doesn't dead-letter them twice.
        self._dead_lettered_ids: set[int] = set()

        self._wake = asyncio.Event()
        self._write_lock = asyncio.Lock()
        self._flush_task: asyncio.Task[None] | None = None
        self._running = False

        self.state = WriterState.STARTING
        self._attempt = 0  # consecutive failed attempts
        self._failing_since: float | None = None
        self._traceback_logged = False
        self._queue_warned = False
        self._drop_warned = False

        # entity_id -> (friendly_name, unit, device_class, is_numeric)
        self._metadata_cache: dict[str, tuple[Any, ...]] = {}
        self._metadata_written_at: dict[str, float] = {}

        self.stats = ExporterStats()

        if pool is not None:
            self.set_pool(pool)

    # ── Properties and configuration ────────────────────────────────────────

    @property
    def queue_size(self) -> int:
        """Return the current queue depth (including the batch being written)."""
        return len(self._queue)

    @property
    def is_healthy(self) -> bool:
        """Return True if the last write succeeded."""
        return self.state == WriterState.CONNECTED

    @property
    def _can_write(self) -> bool:
        return self._pool is not None and self.state != WriterState.STARTING

    def set_pool(self, pool: asyncpg.Pool | None) -> None:
        """Supply (or withdraw) the connection pool.

        With a pool the writer moves from STARTING to CONNECTED and starts
        writing; without one it goes back to STARTING and only queues.
        """
        self._pool = pool
        if pool is None:
            self._set_state(WriterState.STARTING)
        elif self.state == WriterState.STARTING:
            self._set_state(WriterState.CONNECTED)
            self._wake.set()

    def is_excluded(self, entity_id: str) -> bool:
        """Check if an entity should be excluded from export."""
        domain = entity_id.split(".", 1)[0]
        if domain in self._excluded_domains:
            return True
        return any(fnmatch(entity_id, glob) for glob in self._excluded_entity_globs)

    def update_filters(
        self,
        excluded_entity_globs: list[str] | None = None,
        excluded_domains: list[str] | None = None,
    ) -> None:
        """Update exclusion filters at runtime (e.g., from options flow)."""
        if excluded_entity_globs is not None:
            self._excluded_entity_globs = excluded_entity_globs
        if excluded_domains is not None:
            self._excluded_domains = set(excluded_domains)

    # ── Queue ───────────────────────────────────────────────────────────────

    def enqueue(self, item: QueueItem) -> bool:
        """Add an item to the write queue.

        Returns True if enqueued, False if the queue is full (item dropped).
        """
        size = len(self._queue)
        if size >= self._max_queue_size:
            self.stats.total_dropped += 1
            if not self._drop_warned:
                self._drop_warned = True
                _LOGGER.warning(
                    "Write queue full (%d); dropping new state changes until it drains "
                    "(first dropped: %s)",
                    self._max_queue_size,
                    item.entity_id,
                )
            else:
                _LOGGER.debug("Write queue full; dropped state change for %s", item.entity_id)
            return False

        self._queue.append(item)
        size += 1
        if size > self.stats.queue_high_watermark:
            self.stats.queue_high_watermark = size
        if not self._queue_warned and size >= self._max_queue_size * _QUEUE_WARN_HIGH:
            self._queue_warned = True
            _LOGGER.warning(
                "Write queue is %d%% full (%d/%d)",
                int(size / self._max_queue_size * 100),
                size,
                self._max_queue_size,
            )
        if size >= self._batch_size:
            self._wake.set()
        return True

    def _after_dequeue(self) -> None:
        """Re-arm the queue warnings once the queue has drained enough."""
        size = len(self._queue)
        if size < self._max_queue_size:
            self._drop_warned = False
        if size < self._max_queue_size * _QUEUE_WARN_LOW:
            self._queue_warned = False

    # ── Lifecycle ───────────────────────────────────────────────────────────

    async def start(self) -> None:
        """Start the background flush loop."""
        if self._running:
            return
        self._running = True
        self._flush_task = asyncio.create_task(self._flush_loop())
        _LOGGER.debug("TimescaleDB exporter started")

    async def stop(self, drain_timeout: float = STOP_DRAIN_TIMEOUT) -> list[QueueItem]:
        """Stop the flush loop and write what's left within ``drain_timeout``.

        Returns the items that couldn't be written (WP4/WP6 spool them).
        """
        self._running = False
        if self._flush_task:
            self._flush_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._flush_task
            self._flush_task = None

        leftover = await self.drain(drain_timeout)
        if leftover:
            _LOGGER.warning(
                "TimescaleDB exporter stopped with %d unwritten state change(s)", len(leftover)
            )
        _LOGGER.debug(
            "TimescaleDB exporter stopped. Writes: %d, duplicates: %d, dead-lettered: %d, "
            "dropped: %d, errors: %d",
            self.stats.total_writes,
            self.stats.total_duplicates,
            self.stats.total_dead_lettered,
            self.stats.total_dropped,
            self.stats.total_errors,
        )
        return leftover

    async def drain(self, timeout: float) -> list[QueueItem]:  # noqa: ASYNC109 - API in the plan
        """Write everything possible within ``timeout`` and return what's left.

        The returned items are removed from the queue and handed to the caller;
        nothing is dropped.
        """
        deadline = time.monotonic() + timeout
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(max(0.0, timeout)):
                async with self._write_lock:
                    if self._can_write:
                        await self._write_all(deadline)
        leftover = list(self._queue)
        self._queue.clear()
        self._pending = []
        self._dead_lettered_ids.clear()
        self._after_dequeue()
        return leftover

    async def flush(self) -> None:
        """Write the whole queue now, retrying transient errors until it's done."""
        async with self._write_lock:
            if self._can_write:
                await self._write_all(None)

    async def _flush_loop(self) -> None:
        """Wake every flush_interval (or when a batch is full) and write."""
        while self._running:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), self._flush_interval)
            self._wake.clear()
            if not self._can_write or not self._queue:
                continue
            try:
                async with self._write_lock:
                    await self._write_all(None)
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover - _write_all handles its errors
                _LOGGER.exception("Unexpected error in TimescaleDB flush loop")
                await asyncio.sleep(1)

    # ── Write path ──────────────────────────────────────────────────────────

    async def _write_all(self, deadline: float | None) -> None:
        """Write batches until the queue is empty (or the deadline passes)."""
        try:
            while self._queue and self._can_write:
                await self._write_next_batch(deadline)
        except _DeadlineReached:
            return

    async def _write_next_batch(self, deadline: float | None) -> None:
        """Write the batch at the head of the queue, retrying until it's done."""
        count = min(self._batch_size, len(self._queue))
        self._pending = pending = list(islice(self._queue, count))

        while True:
            if not self._can_write:
                # The pool was withdrawn (set_pool(None)): keep the batch queued.
                self._pending = []
                return
            rows = [r for r in self._pending if id(r) not in self._dead_lettered_ids]
            try:
                if rows:
                    await self._write_isolating(rows)
            except Exception as err:
                if isinstance(err, _NoPoolError) or not self._can_write:
                    continue  # pool withdrawn mid-write: the check above returns
                if isinstance(err, _TIMEOUT_ERRORS) and len(self._pending) > 1:
                    # A batch too slow for STATEMENT_TIMEOUT would time out
                    # forever: retry its first half; the rest stays queued.
                    self._pending = pending = self._pending[: len(self._pending) // 2]
                    _LOGGER.debug("Write timed out; retrying with %d rows", len(pending))
                await self._handle_transient(err, deadline)
                continue
            break

        written = [r for r in rows if id(r) not in self._dead_lettered_ids]
        # Pop only the rows of this batch: a concurrent drain() may have taken
        # them already, and anything now at the head was never written.
        pending_ids = {id(r) for r in pending}
        while self._queue and id(self._queue[0]) in pending_ids:
            self._queue.popleft()
        self._pending = []
        self._dead_lettered_ids -= pending_ids
        self._after_dequeue()
        self.stats.last_flush_at = datetime.now(UTC)
        self._on_write_success()

        await self._update_entity_metadata(written)

    async def _write_isolating(self, rows: list[StateChange]) -> None:
        """Write ``rows``; on a permanent error, bisect to isolate bad rows.

        Transient errors propagate to the retry path. Rows already written by an
        earlier half are simply duplicates on retry (ON CONFLICT DO NOTHING).
        """
        try:
            await self._write_rows(rows)
        except PERMANENT_ERRORS as err:
            self.stats.total_errors += 1
            if len(rows) == 1:
                await self._dead_letter(rows[0], err)
                return
            mid = len(rows) // 2
            _LOGGER.debug(
                "Permanent error writing %d rows (%r); bisecting to isolate the bad row(s)",
                len(rows),
                err,
            )
            await self._write_isolating(rows[:mid])
            await self._write_isolating(rows[mid:])

    async def _write_rows(self, rows: list[StateChange]) -> None:
        """Run WRITE_STATES_SQL for ``rows`` (one round-trip)."""
        pool = self._pool
        if pool is None:
            raise _NoPoolError
        times: list[datetime] = []
        entity_ids: list[str | None] = []
        states: list[str | None] = []
        numerics: list[float | None] = []
        attributes: list[str | None] = []
        context_ids: list[str | None] = []
        state_changes: list[bool | None] = []
        origins: list[str] = []
        for r in rows:
            times.append(r.time)
            entity_ids.append(sanitize_text(r.entity_id))
            states.append(sanitize_text(r.state))
            numerics.append(
                r.state_numeric
                if r.state_numeric is not None and math.isfinite(r.state_numeric)
                else None
            )
            try:
                attributes.append(serialize_attributes(r.attributes))
            except Exception as err:
                raise RowEncodingError(f"can't serialize attributes of {r.entity_id}") from err
            context_ids.append(sanitize_text(r.context_id))
            state_changes.append(r.is_state_change)
            origins.append(str(r.origin))

        async with pool.acquire() as conn:
            status = await conn.execute(
                WRITE_STATES_SQL,
                times,
                entity_ids,
                states,
                numerics,
                attributes,
                context_ids,
                state_changes,
                origins,
                timeout=STATEMENT_TIMEOUT,
            )

        inserted = _parse_insert_count(status)
        if inserted is None:
            inserted = len(rows)
        self.stats.total_writes += inserted
        self.stats.total_duplicates += len(rows) - inserted
        _LOGGER.debug("Wrote %d state change(s), %d duplicate(s)", inserted, len(rows) - inserted)

    async def _dead_letter(self, row: StateChange, err: BaseException) -> None:
        """Move a row that can never be written to ha_dead_letter."""
        pool = self._pool
        if pool is None:
            raise _NoPoolError
        _LOGGER.error(
            "Can't write state change for %s at %s (%r); moved it to ha_dead_letter",
            row.entity_id,
            row.time.isoformat(),
            err,
        )
        try:
            async with pool.acquire() as conn:
                await conn.execute(
                    INSERT_DEAD_LETTER_SQL,
                    _safe_text(row.entity_id),
                    row.time,
                    _dead_letter_payload(row),
                    _safe_text(repr(err)) or "",
                    timeout=STATEMENT_TIMEOUT,
                )
        except PERMANENT_ERRORS:
            # Shouldn't happen (everything is sanitized), but never stall on it.
            _LOGGER.exception(
                "Can't dead-letter the state change for %s; dropping it", row.entity_id
            )
            self.stats.total_dropped += 1
        else:
            self.stats.total_dead_lettered += 1
        self._dead_lettered_ids.add(id(row))

    async def _handle_transient(self, err: Exception, deadline: float | None) -> None:
        """Record a failed attempt, update the state and sleep before retrying."""
        self._attempt += 1
        self.stats.total_errors += 1
        now = time.monotonic()
        first = self._failing_since is None
        if first:
            self._failing_since = now

        if isinstance(err, asyncpg.UndefinedTableError) and self._on_undefined_table:
            try:
                self._on_undefined_table()
            except Exception:
                _LOGGER.debug("on_undefined_table callback failed", exc_info=True)

        expected = isinstance(err, EXPECTED_TRANSIENT_ERRORS)
        if first:
            _LOGGER.warning(
                "Writing to TimescaleDB failed (%r); retrying until it succeeds. "
                "%d state change(s) queued",
                err,
                len(self._queue),
                exc_info=not expected,
            )
            self._traceback_logged = not expected
        elif not expected and not self._traceback_logged:
            self._traceback_logged = True
            _LOGGER.warning("Unexpected error writing to TimescaleDB", exc_info=err)
        else:
            _LOGGER.debug("Write attempt %d failed: %r", self._attempt, err)

        failing_for = now - self._failing_since
        new_state = (
            WriterState.DISCONNECTED if failing_for >= DISCONNECTED_AFTER else WriterState.RETRYING
        )
        if new_state != self.state:
            self._set_state(new_state)

        delay = backoff_delay(self._attempt)
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= delay:
                raise _DeadlineReached
        self.stats.total_retries += 1
        await asyncio.sleep(delay)

    def _on_write_success(self) -> None:
        if self._failing_since is not None:
            _LOGGER.warning(
                "Writing to TimescaleDB recovered after %d failed attempt(s) (%.0f s)",
                self._attempt,
                time.monotonic() - self._failing_since,
            )
        self._attempt = 0
        self._failing_since = None
        self._traceback_logged = False
        if self.state != WriterState.CONNECTED:
            self._set_state(WriterState.CONNECTED)

    def _set_state(self, new_state: WriterState) -> None:
        if new_state == self.state:
            return
        old, self.state = self.state, new_state
        level = logging.DEBUG if old == WriterState.STARTING else logging.WARNING
        _LOGGER.log(level, "TimescaleDB writer state: %s -> %s", old, new_state)

    # ── Metadata ────────────────────────────────────────────────────────────

    async def _update_entity_metadata(self, rows: list[StateChange]) -> None:
        """Upsert ha_entity_metadata for entities that changed (best-effort).

        Runs only after a successful write. Entities in an unavailable/unknown
        state are skipped (they often lack a unit), and an entity is rewritten
        only when its metadata changed or every METADATA_REFRESH_INTERVAL.
        """
        if self._pool is None:
            return
        latest: dict[str, StateChange] = {}
        for row in rows:
            if row.state is None or row.state in IGNORED_STATES:
                continue
            latest[row.entity_id] = row

        now = time.monotonic()
        updates: dict[str, tuple[Any, ...]] = {}
        for entity_id, row in latest.items():
            attrs = row.attributes or {}
            values = (
                _attr_text(attrs.get("friendly_name")),
                _attr_text(attrs.get("unit_of_measurement")),
                _attr_text(attrs.get("device_class")),
                row.state_numeric is not None,
            )
            written_at = self._metadata_written_at.get(entity_id)
            if (
                self._metadata_cache.get(entity_id) == values
                and written_at is not None
                and now - written_at < METADATA_REFRESH_INTERVAL
            ):
                continue
            updates[entity_id] = values

        if not updates:
            return

        entity_ids = [sanitize_text(e) for e in updates]
        domains = [sanitize_text(e.split(".", 1)[0]) for e in updates]
        columns = list(zip(*updates.values(), strict=True))
        try:
            async with self._pool.acquire() as conn:
                await conn.execute(
                    UPSERT_METADATA_SQL,
                    entity_ids,
                    domains,
                    list(columns[0]),
                    list(columns[1]),
                    list(columns[2]),
                    list(columns[3]),
                    timeout=STATEMENT_TIMEOUT,
                )
        except Exception:
            _LOGGER.debug("Failed to update entity metadata", exc_info=True)
            return

        for entity_id, values in updates.items():
            self._metadata_cache[entity_id] = values
            self._metadata_written_at[entity_id] = now


def _attr_text(value: Any) -> str | None:
    """Return an attribute as storable text, or None."""
    if value is None:
        return None
    return _safe_text(value if isinstance(value, str) else str(value))
