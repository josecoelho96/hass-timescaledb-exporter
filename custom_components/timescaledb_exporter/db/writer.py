"""Buffered batch writer for TimescaleDB state change ingestion.

Guarantees (WP2 in docs/IMPROVEMENT_PLAN.md):

- Transient errors are retried forever with capped exponential backoff. A batch
  stays at the head of the queue until it's written, so nothing is lost unless
  the queue overflows.
- Every write is idempotent (``ON CONFLICT (entity_id, time) DO NOTHING``), so
  rewriting a batch after an ambiguous failure is safe.
- One bad row never drops a batch: on a permanent error the batch is split in
  halves until the bad row is found, and that row goes to ``ha_dead_letter``.

With a disk spool (WP4), a long outage moves queued items to disk instead of
holding them in memory, and they're replayed once writes succeed again.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
import contextlib
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from fnmatch import fnmatch
from itertools import islice
import json
import logging
import math
import random
import time
from typing import TYPE_CHECKING, Any

import asyncpg
from asyncpg.exceptions import _base as asyncpg_base
from homeassistant.const import __version__ as HA_VERSION

from ..const import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_MAX_QUEUE_SIZE,
    IGNORED_STATES,
    LifecycleEventType,
    Origin,
    WriterState,
)
from .aggregates import oldest_refreshable, refresh_aggregates
from .serialize import json_dumps, sanitize_text, serialize_attributes
from .sql import (
    DELETE_DUPLICATE_DIFF_RENAMES_SQL,
    INSERT_DEAD_LETTER_SQL,
    INSERT_EVENTS_SQL,
    INSERT_LIFECYCLE_SQL,
    INSERT_RENAMES_SQL,
    UPSERT_METADATA_SQL,
    WRITE_STATES_SQL,
)

if TYPE_CHECKING:
    from ..spool import DiskSpool, SpoolSegment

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

# Default queue fill level (fraction of max_queue_size) at which a writer that
# can't write moves items to the disk spool.
DEFAULT_SPOOL_THRESHOLD = 0.5
# Replayed rows older than this are outside the 5-minute aggregate's refresh
# window, so the aggregates are refreshed explicitly after the segment.
REPLAY_REFRESH_AGE = timedelta(days=1)


@dataclass(frozen=True, slots=True)
class StateChange:
    """Immutable representation of a Home Assistant state change."""

    time: datetime  # new_state.last_updated
    entity_id: str
    state: str | None
    state_numeric: float | None
    # A str is JSON text already serialized (an item replayed from the spool).
    attributes: dict[str, Any] | str | None
    context_id: str | None
    # True if old_state is None or the state string changed; None = unknown.
    is_state_change: bool | None = None
    origin: Origin = Origin.LIVE


@dataclass(frozen=True, slots=True)
class LifecycleEvent:
    """A Home Assistant or exporter lifecycle marker (a row of ha_lifecycle)."""

    time: datetime
    event: str
    ha_version: str | None = None
    detail: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class EntityRename:
    """An entity_id change (a row of ha_entity_renames)."""

    time: datetime
    old: str
    new: str
    unique_id: str | None
    platform: str | None
    source: str  # 'event' | 'registry_diff'


@dataclass(frozen=True, slots=True)
class BusEvent:
    """A Home Assistant bus event (a row of ha_events)."""

    time: datetime
    event_type: str
    event_id: str  # a UUID set at capture, so writing the event twice is safe
    data: str | None  # JSON text, already redacted
    context_id: str | None
    context_user_id: str | None
    context_parent_id: str | None
    origin: str | None  # 'LOCAL' | 'REMOTE'


type QueueItem = StateChange | LifecycleEvent | EntityRename | BusEvent


def _item_entity_id(item: QueueItem) -> str | None:
    """Return the entity an item is about (the old id of a rename), if any."""
    if isinstance(item, StateChange):
        return item.entity_id
    if isinstance(item, EntityRename):
        return item.old
    return None


def _describe(item: QueueItem) -> str:
    """Describe an item for log messages."""
    if isinstance(item, StateChange):
        return f"state change for {item.entity_id}"
    if isinstance(item, EntityRename):
        return f"rename of {item.old} to {item.new}"
    if isinstance(item, BusEvent):
        return f"{item.event_type} event"
    return f"lifecycle event {item.event}"


@dataclass
class ExporterStats:
    """Runtime statistics for the exporter."""

    total_writes: int = 0  # rows inserted into ha_states
    total_events: int = 0  # bus events inserted into ha_events
    total_duplicates: int = 0  # rows skipped by ON CONFLICT DO NOTHING
    total_dead_lettered: int = 0  # rows moved to ha_dead_letter
    total_dropped: int = 0  # rows lost (queue full, or dead-letter insert failed)
    total_errors: int = 0  # failed write attempts
    total_retries: int = 0  # retries scheduled after a transient error
    last_flush_at: datetime | None = None
    queue_high_watermark: int = 0
    total_spooled: int = 0  # items moved to the disk spool
    total_replayed: int = 0  # spooled items written back (inserted or duplicate)
    spool_pending: int = 0  # gauge: items on disk
    spool_bytes: int = 0  # gauge: size of the spool on disk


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


def _dead_letter_payload(row: QueueItem) -> str:
    """Return a JSON description of ``row`` that always fits a TEXT column."""
    try:
        data = asdict(row)
        data["time"] = row.time.isoformat()
        if isinstance(row, StateChange):
            data["origin"] = str(row.origin)
        payload = json_dumps(data)
    except Exception:
        payload = repr(row)
    return _safe_text(payload) or ""


class _NoPoolError(Exception):
    """Raised when a write is attempted after the pool was withdrawn."""


class _DeadlineReached(Exception):
    """Raised inside the writer when a drain() deadline passes."""


@dataclass(eq=False)
class _Replay:
    """The spool segment being replayed."""

    segment: SpoolSegment
    items: list[QueueItem]
    offset: int = 0
    min_time: datetime | None = None
    # Rows per replay batch; halved when a batch times out (like live batches).
    limit: int | None = None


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
        spool: DiskSpool | None = None,
        spool_threshold: int | None = None,
        retention_raw_days: int = 0,
    ) -> None:
        """Initialize the exporter.

        ``on_undefined_table`` is called when a write fails because a table is
        missing (WP3's supervisor uses it to re-run migrations). ``spool`` is
        the disk spool (loaded already); while the writer can't write and the
        queue holds ``spool_threshold`` items (default: half of
        ``max_queue_size``), the oldest items move there. The aggregates are
        never refreshed further back than ``retention_raw_days`` (0: no limit).
        """
        self.retention_raw_days = retention_raw_days
        self._pool: asyncpg.Pool | None = None
        self._batch_size = max(1, int(batch_size))
        self._flush_interval = flush_interval
        self._excluded_entity_globs = excluded_entity_globs or []
        self._excluded_domains = set(excluded_domains or [])
        self._max_queue_size = max_queue_size
        self._on_undefined_table = on_undefined_table
        self._spool = spool
        self._spool_threshold = max(
            1,
            spool_threshold
            if spool_threshold is not None
            else int(max_queue_size * DEFAULT_SPOOL_THRESHOLD),
        )
        self._spool_dropped_seen = spool.dropped_records if spool is not None else 0
        self._replay: _Replay | None = None
        self._refresh_from: datetime | None = None
        self._refresh_task: asyncio.Task[None] | None = None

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
        # When the writer entered DISCONNECTED, and total_spooled at that moment.
        self._outage_since: datetime | None = None
        self._outage_started: float | None = None  # the same moment, monotonic
        self._outage_spooled_before = 0

        # entity_id -> (friendly_name, unit, device_class, is_numeric)
        self._metadata_cache: dict[str, tuple[Any, ...]] = {}
        self._metadata_written_at: dict[str, float] = {}

        self.stats = ExporterStats()
        self._sync_spool_stats()

        if pool is not None:
            self.set_pool(pool)

    # ── Properties and configuration ────────────────────────────────────────

    @property
    def queue_size(self) -> int:
        """Return the current queue depth (including the batch being written)."""
        return len(self._queue)

    def is_queued(self, predicate: Callable[[StateChange], bool]) -> bool:
        """Return True if a state change matching ``predicate`` is still queued."""
        return any(isinstance(i, StateChange) and predicate(i) for i in self._queue)

    @property
    def is_healthy(self) -> bool:
        """Return True if the last write succeeded."""
        return self.state == WriterState.CONNECTED

    @property
    def disconnected_for(self) -> float | None:
        """Return the seconds since the writer became DISCONNECTED, or None.

        Counts until a write succeeds again, or a new pool is supplied.
        """
        if self._outage_started is None:
            return None
        return time.monotonic() - self._outage_started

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

        When the queue is full, the oldest item not being written is dropped to
        make room, but no rename as long as there is anything else: without it, the
        new id's history would stay cut off from the old one's. Returns False only
        if nothing could be dropped (every queued item is being written), in which
        case ``item`` itself is dropped.
        """
        size = len(self._queue)
        if size >= self._max_queue_size:
            self.stats.total_dropped += 1
            # The batch being written is at the head; drop the oldest item after it.
            index = len(self._pending)
            if index >= size:
                _LOGGER.debug("Write queue full; dropped %s", _describe(item))
                return False
            index = next(
                (
                    i
                    for i, queued in enumerate(islice(self._queue, index, None), index)
                    if not isinstance(queued, EntityRename)
                ),
                index,
            )
            dropped = self._queue[index]
            del self._queue[index]
            size -= 1
            if not self._drop_warned:
                self._drop_warned = True
                _LOGGER.warning(
                    "Write queue full (%d); dropping the oldest state changes until it drains "
                    "(first dropped: %s)",
                    self._max_queue_size,
                    _describe(dropped),
                )
            else:
                _LOGGER.debug("Write queue full; dropped %s", _describe(dropped))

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
        if self._refresh_task:
            self._refresh_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._refresh_task
            self._refresh_task = None

        leftover = await self.drain(drain_timeout)
        if self._outage_since is not None:
            # Nobody will see this outage end: record it with an open end.
            leftover.append(self._outage_marker(self._outage_since, None))
            self._outage_since = None
            self._outage_started = None
        # Cancelling the flush loop can skip the stats update after a spool
        # operation that already finished in the executor (a replayed segment
        # deleted, for example); bring the stats up to date.
        self._sync_spool_stats()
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
        """Wake every flush_interval (or when a batch is full) and write.

        Each iteration writes the live queue first, then replays at most one
        batch from the spool; while the spool has items it doesn't sleep.
        """
        while self._running:
            if not self._replay_wanted():
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._wake.wait(), self._flush_interval)
            self._wake.clear()
            try:
                async with self._write_lock:
                    if not self._can_write:
                        await self._maybe_spool()
                        continue
                    if self._queue:
                        await self._write_all(None)
                    if self._replay_wanted():
                        await self._replay_batch()
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover - the write paths handle their errors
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

        await self._update_entity_metadata([r for r in written if isinstance(r, StateChange)])

    async def _write_isolating(self, rows: list[QueueItem]) -> None:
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

    async def _write_rows(self, rows: list[QueueItem]) -> None:
        """Write ``rows``, one statement per item type.

        The statements aren't atomic together, but each is idempotent, so a
        retry after one of them failed is safe. States go last: a retry then
        never counts states that were just written as duplicates.
        """
        if lifecycle := [r for r in rows if isinstance(r, LifecycleEvent)]:
            await self._write_lifecycle(lifecycle)
        if renames := [r for r in rows if isinstance(r, EntityRename)]:
            await self._write_renames(renames)
        if events := [r for r in rows if isinstance(r, BusEvent)]:
            await self._write_events(events)
        if states := [r for r in rows if isinstance(r, StateChange)]:
            await self._write_states(states)

    async def _write_lifecycle(self, rows: list[LifecycleEvent]) -> None:
        """Insert lifecycle events into ha_lifecycle (WP6)."""
        pool = self._pool
        if pool is None:
            raise _NoPoolError
        try:
            details = [None if r.detail is None else json_dumps(r.detail) for r in rows]
        except Exception as err:
            raise RowEncodingError("can't serialize a lifecycle event's detail") from err
        async with pool.acquire() as conn:
            await conn.execute(
                INSERT_LIFECYCLE_SQL,
                [r.time for r in rows],
                [sanitize_text(r.event) for r in rows],
                [sanitize_text(r.ha_version) for r in rows],
                details,
                timeout=STATEMENT_TIMEOUT,
            )

    @property
    def has_unwritten_renames(self) -> bool:
        """Return True if a rename may still be waiting in the queue or the spool."""
        if self._spool is not None and self._spool.pending_records > 0:
            return True  # the spool doesn't tell item types apart
        return any(isinstance(item, EntityRename) for item in self._queue)

    async def _write_renames(self, rows: list[EntityRename]) -> None:
        """Insert entity renames and mark the old ids as renamed (WP7)."""
        pool = self._pool
        if pool is None:
            raise _NoPoolError
        async with pool.acquire() as conn:
            await conn.execute(
                INSERT_RENAMES_SQL,
                [r.time for r in rows],
                [sanitize_text(r.old) for r in rows],
                [sanitize_text(r.new) for r in rows],
                [sanitize_text(r.unique_id) for r in rows],
                [sanitize_text(r.platform) for r in rows],
                [sanitize_text(r.source) for r in rows],
                timeout=STATEMENT_TIMEOUT,
            )
            if events := [r for r in rows if r.source == "event"]:
                await conn.execute(
                    DELETE_DUPLICATE_DIFF_RENAMES_SQL,
                    [r.time for r in events],
                    [sanitize_text(r.old) for r in events],
                    [sanitize_text(r.new) for r in events],
                    [sanitize_text(r.unique_id) for r in events],
                    [sanitize_text(r.platform) for r in events],
                    timeout=STATEMENT_TIMEOUT,
                )

    async def _write_events(self, rows: list[BusEvent]) -> None:
        """Insert bus events into ha_events (WP9)."""
        pool = self._pool
        if pool is None:
            raise _NoPoolError
        async with pool.acquire() as conn:
            status = await conn.execute(
                INSERT_EVENTS_SQL,
                [r.time for r in rows],
                [sanitize_text(r.event_type) for r in rows],
                [r.event_id for r in rows],
                [r.data for r in rows],
                [sanitize_text(r.context_id) for r in rows],
                [sanitize_text(r.context_user_id) for r in rows],
                [sanitize_text(r.context_parent_id) for r in rows],
                [sanitize_text(r.origin) for r in rows],
                timeout=STATEMENT_TIMEOUT,
            )
        inserted = _parse_insert_count(status)
        self.stats.total_events += len(rows) if inserted is None else inserted

    async def _write_states(self, rows: list[StateChange]) -> None:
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

    async def _dead_letter(self, row: QueueItem, err: BaseException) -> None:
        """Move a row that can never be written to ha_dead_letter."""
        pool = self._pool
        if pool is None:
            raise _NoPoolError
        _LOGGER.error(
            "Can't write %s at %s (%r); moved it to ha_dead_letter",
            _describe(row),
            row.time.isoformat(),
            err,
        )
        try:
            async with pool.acquire() as conn:
                await conn.execute(
                    INSERT_DEAD_LETTER_SQL,
                    _safe_text(_item_entity_id(row)),
                    row.time,
                    _dead_letter_payload(row),
                    _safe_text(repr(err)) or "",
                    timeout=STATEMENT_TIMEOUT,
                )
        except PERMANENT_ERRORS:
            # Shouldn't happen (everything is sanitized), but never stall on it.
            _LOGGER.exception("Can't dead-letter the %s; dropping it", _describe(row))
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
        await self._retry_sleep(delay)

    async def _retry_sleep(self, delay: float) -> None:
        """Sleep before a retry, spooling whenever the queue grows meanwhile."""
        end = time.monotonic() + delay
        await asyncio.sleep(0)  # always yield, even with no delay
        await self._maybe_spool()
        while (remaining := end - time.monotonic()) > 0:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), remaining)
            self._wake.clear()
            await self._maybe_spool()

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
        if new_state == WriterState.DISCONNECTED and self._outage_since is None:
            self._outage_since = datetime.now(UTC)
            self._outage_started = time.monotonic()
            self._outage_spooled_before = self.stats.total_spooled
        elif new_state == WriterState.CONNECTED and self._outage_since is not None:
            self.enqueue(self._outage_marker(self._outage_since, datetime.now(UTC)))
            self._outage_since = None
            self._outage_started = None

    def _outage_marker(self, since: datetime, until: datetime | None) -> LifecycleEvent:
        """Return the db_outage marker of an outage (``until`` None: still going on)."""
        return LifecycleEvent(
            time=until or datetime.now(UTC),
            event=LifecycleEventType.DB_OUTAGE.value,
            ha_version=HA_VERSION,
            detail={
                "from": since.isoformat(),
                "to": until.isoformat() if until else None,
                "spooled": self.stats.total_spooled - self._outage_spooled_before,
            },
        )

    # ── Disk spool ──────────────────────────────────────────────────────────

    def set_spool_max_bytes(self, max_bytes: int) -> None:
        """Change the spool cap at runtime (0 stops spooling; replay continues)."""
        if self._spool is not None and not self._spool.load_failed:
            self._spool.max_bytes = max(0, int(max_bytes))

    async def spool_leftovers(self, items: list[QueueItem]) -> int:
        """Persist items the writer couldn't write (e.g. drain() leftovers).

        Returns how many were persisted; the rest are counted as dropped.
        """
        if not items:
            return 0
        persisted = 0
        if self._spool is not None and self._spool.enabled:
            try:
                persisted = await self._spool.append(items)
            except Exception:
                _LOGGER.exception("Can't write leftover state changes to the disk spool")
        self._sync_spool_stats()
        self.stats.total_spooled += persisted
        lost = len(items) - persisted
        if lost:
            self.stats.total_dropped += lost
            _LOGGER.warning(
                "Lost %d unwritten state change(s): the disk spool is disabled or failed", lost
            )
        elif persisted:
            _LOGGER.info("Saved %d unwritten state change(s) to the disk spool", persisted)
        return persisted

    def _sync_spool_stats(self) -> None:
        spool = self._spool
        if spool is None:
            return
        dropped = spool.dropped_records
        if dropped > self._spool_dropped_seen:
            self.stats.total_dropped += dropped - self._spool_dropped_seen
            self._spool_dropped_seen = dropped
        self.stats.spool_pending = spool.pending_records
        self.stats.spool_bytes = spool.size_bytes

    def _spool_wanted(self) -> bool:
        return (
            self._spool is not None
            and self._spool.enabled
            and self.state in (WriterState.STARTING, WriterState.DISCONNECTED)
            and len(self._queue) >= self._spool_threshold
        )

    async def _maybe_spool(self) -> None:
        """Move old queue items to the spool while the writer can't write.

        Keeps the batch being written (at the head) and the newest
        ``batch_size`` items in memory. Caller holds the write lock.
        """
        if not self._spool_wanted():
            return
        assert self._spool is not None
        start = len(self._pending)
        end = len(self._queue) - self._batch_size
        if end <= start:
            return
        items = list(islice(self._queue, start, end))
        append = asyncio.ensure_future(self._spool.append(items))
        try:
            persisted = await asyncio.shield(append)
        except asyncio.CancelledError:
            # stop() cancelled the flush loop, but the write in the executor can't
            # be undone. Finish it and take the items off the queue before
            # stopping, or stop() would hand them back and they'd be spooled twice.
            self._finish_spooling(items, await append)
            raise
        self._finish_spooling(items, persisted)

    def _finish_spooling(self, items: list[QueueItem], persisted: int) -> None:
        """Remove the first ``persisted`` of ``items`` from the queue, now on disk."""
        self._sync_spool_stats()
        if persisted <= 0:
            return
        # Remove by identity: enqueue() may have changed the queue meanwhile.
        moved = {id(item) for item in items[:persisted]}
        self._queue = deque(item for item in self._queue if id(item) not in moved)
        self._after_dequeue()
        self.stats.total_spooled += persisted
        _LOGGER.info(
            "TimescaleDB unreachable; moved %d queued state change(s) to the disk spool "
            "(%d on disk)",
            persisted,
            self.stats.spool_pending,
        )

    def _replay_wanted(self) -> bool:
        # Not only when CONNECTED: a failed replay batch moves the writer to
        # RETRYING, and with no live items to write only replay retries it
        # (with backoff, in _handle_transient).
        return (
            self._running
            and self._can_write
            and (
                self._replay is not None
                or (self._spool is not None and self._spool.pending_records > 0)
            )
        )

    async def _replay_batch(self) -> None:
        """Replay one batch from the oldest spool segment. Caller holds the write lock."""
        spool = self._spool
        if spool is None:
            return
        replay = self._replay
        if replay is not None and not spool.contains(replay.segment):
            # The size cap deleted it (its records were counted as dropped).
            self._replay = replay = None
        if replay is None:
            segment = await spool.oldest_segment()
            if segment is None:
                return
            items = await spool.read_segment(segment)
            self._sync_spool_stats()
            self._replay = replay = _Replay(segment, items)
            _LOGGER.debug("Replaying %d spooled item(s) from %s", len(items), segment.name)

        limit = replay.limit or self._batch_size
        batch = replay.items[replay.offset : replay.offset + limit]
        if batch:
            rows = [r for r in batch if id(r) not in self._dead_lettered_ids]
            try:
                if rows:
                    await self._write_isolating(rows)
            except Exception as err:
                if isinstance(err, _NoPoolError) or not self._can_write:
                    return
                if isinstance(err, _TIMEOUT_ERRORS) and len(batch) > 1:
                    replay.limit = len(batch) // 2  # too slow: retry a smaller batch
                    _LOGGER.debug("Replay timed out; retrying with %d rows", replay.limit)
                await self._handle_transient(err, None)
                return
            batch_ids = {id(r) for r in batch}
            self._dead_lettered_ids -= batch_ids
            replay.offset += len(batch)
            # Only states feed the aggregates that min_time refreshes.
            batch_min = min((r.time for r in batch if isinstance(r, StateChange)), default=None)
            if batch_min is not None and (replay.min_time is None or batch_min < replay.min_time):
                replay.min_time = batch_min
            self.stats.total_replayed += len(batch)
            self.stats.last_flush_at = datetime.now(UTC)
            self._on_write_success()
            # No metadata update: replayed rows are older than the live rows
            # written first, and would overwrite current metadata with stale
            # values. The next live state change of each entity writes it.

        if replay.offset >= len(replay.items):
            await spool.delete_segment(replay.segment)
            self._replay = None
            self._sync_spool_stats()
            _LOGGER.debug("Replayed spool segment %s", replay.segment.name)
            if (
                replay.min_time is not None
                and replay.min_time < datetime.now(UTC) - REPLAY_REFRESH_AGE
            ):
                self._schedule_refresh(replay.min_time)
            if spool.pending_records == 0:
                _LOGGER.info(
                    "TimescaleDB spool replayed (%d item(s) in total)", self.stats.total_replayed
                )

    def refresh_from(self, start: datetime) -> None:
        """Refresh the aggregates from ``start`` to now, in the background."""
        self._schedule_refresh(start)

    def _schedule_refresh(self, start: datetime) -> None:
        """Refresh the aggregates from ``start`` to now, off the write path."""
        self._merge_refresh(start)
        if self._refresh_task is None or self._refresh_task.done():
            self._refresh_task = asyncio.create_task(self._refresh_loop())

    async def _refresh_loop(self) -> None:
        """Refresh pending windows, retrying with backoff until each succeeds."""
        attempt = 0
        while self._refresh_from is not None:
            start, self._refresh_from = self._refresh_from, None
            pool = self._pool
            try:
                if pool is None:
                    raise _NoPoolError
                oldest = oldest_refreshable(self.retention_raw_days)
                begin = start if oldest is None else max(start, oldest)
                async with pool.acquire() as conn:
                    await refresh_aggregates(conn, begin, datetime.now(UTC))
            except asyncio.CancelledError:
                self._merge_refresh(start)  # kept for a later _schedule_refresh
                raise
            except Exception as err:
                self._merge_refresh(start)
                attempt += 1
                if attempt == 1:
                    _LOGGER.warning(
                        "Couldn't refresh the continuous aggregates after writing old states "
                        "(from %s): %r; retrying",
                        start.isoformat(),
                        err,
                    )
                await asyncio.sleep(backoff_delay(attempt))
                continue
            if attempt:
                _LOGGER.info("Refreshed the continuous aggregates after %d retries", attempt)
            attempt = 0

    def _merge_refresh(self, start: datetime) -> None:
        if self._refresh_from is None or start < self._refresh_from:
            self._refresh_from = start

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
            if row.origin == Origin.SNAPSHOT and (
                row.entity_id in latest or row.entity_id in self._metadata_cache
            ):
                continue  # a live row, which is newer, already supplied it
            latest[row.entity_id] = row

        now = time.monotonic()
        updates: dict[str, tuple[Any, ...]] = {}
        for entity_id, row in latest.items():
            attrs = _attributes_dict(row.attributes)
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

        # Lock the rows in the same order as the registry sync, or the two can deadlock.
        updates = dict(sorted(updates.items()))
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


def _attributes_dict(attributes: dict[str, Any] | str | None) -> dict[str, Any]:
    """Return attributes as a dict (parsing JSON text from the spool)."""
    if isinstance(attributes, str):
        try:
            parsed = json.loads(attributes)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return attributes or {}


def _attr_text(value: Any) -> str | None:
    """Return an attribute as storable text, or None."""
    if value is None:
        return None
    return _safe_text(value if isinstance(value, str) else str(value))
