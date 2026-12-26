"""Disk spool for queue items that can't be written yet (WP4).

When the database is unreachable for long, or Home Assistant stops while it is,
the writer moves queued items here, and replays them once the database is back.
Writes are idempotent (``ON CONFLICT DO NOTHING``), so replaying a segment twice
is harmless; a segment is deleted only after all its rows are written.

Layout: ``<config>/.storage/timescaledb_exporter/spool/seg-<time_ns>.jsonl``, one
JSON object per line, at most ``SEGMENT_MAX_BYTES`` per segment. Sorting the
names gives the write order.

All file work runs in the executor. The bookkeeping is updated inside the
executor jobs under a ``threading.Lock``, so it stays consistent even if the
awaiting task is cancelled while a job is still running.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
import json
import logging
import os
import threading
import time
from typing import TYPE_CHECKING, Any
from uuid import UUID

from .const import Origin
from .db.serialize import json_dumps, serialize_attributes
from .db.writer import BusEvent, EntityRename, LifecycleEvent, QueueItem, StateChange

if TYPE_CHECKING:
    from homeassistant.core import HomeAssistant

_LOGGER = logging.getLogger(__name__)

SEGMENT_MAX_BYTES = 8 * 1024 * 1024
SEGMENT_PREFIX = "seg-"
SEGMENT_SUFFIX = ".jsonl"

KIND_STATE = "s"
KIND_LIFECYCLE = "l"
KIND_RENAME = "r"
KIND_EVENT = "b"


def spool_directory(hass: HomeAssistant, entry_id: str) -> str:
    """Return the spool directory of one config entry.

    Each entry (each database) has its own, so one entry never replays
    another's items.
    """
    return hass.config.path(".storage", "timescaledb_exporter", "spool", entry_id)


# ── Record encoding ──────────────────────────────────────────────────────────


def encode_item(item: QueueItem) -> str:
    """Encode a queue item as one JSON line (with the trailing newline).

    Attributes are stored as the sanitized JSON text from
    ``serialize_attributes``, so replay sends them as they are.
    """
    if isinstance(item, LifecycleEvent):
        return _dump_line(
            {
                "k": KIND_LIFECYCLE,
                "t": item.time.isoformat(),
                "ev": item.event,
                "v": item.ha_version,
                "d": item.detail,
            }
        )
    if isinstance(item, EntityRename):
        return _dump_line(
            {
                "k": KIND_RENAME,
                "t": item.time.isoformat(),
                "old": item.old,
                "new": item.new,
                "u": item.unique_id,
                "p": item.platform,
                "src": item.source,
            }
        )
    if isinstance(item, BusEvent):
        return _dump_line(
            {
                "k": KIND_EVENT,
                "t": item.time.isoformat(),
                "ev": item.event_type,
                "id": item.event_id,
                "d": item.data,
                "c": item.context_id,
                "cu": item.context_user_id,
                "cp": item.context_parent_id,
                "o": item.origin,
            }
        )
    record: dict[str, Any] = {
        "k": KIND_STATE,
        "t": item.time.isoformat(),
        "e": item.entity_id,
        "s": item.state,
        "n": item.state_numeric,
        "a": serialize_attributes(item.attributes),
        "c": item.context_id,
        "cu": item.context_user_id,
        "cp": item.context_parent_id,
        "sc": item.is_state_change,
        "o": str(item.origin),
    }
    return _dump_line(record)


def _dump_line(record: dict[str, Any]) -> str:
    return json_dumps(record) + "\n"


def decode_item(line: str) -> QueueItem:
    """Decode one spool line. Raises ValueError (or KeyError/TypeError) if invalid."""
    record = json.loads(line)
    if not isinstance(record, dict):
        raise ValueError("record is not an object")
    kind = record.get("k")
    if kind not in (KIND_STATE, KIND_LIFECYCLE, KIND_RENAME, KIND_EVENT):
        raise ValueError(f"unsupported record kind {kind!r}")
    when = datetime.fromisoformat(record["t"])
    if when.tzinfo is None:
        raise ValueError("timestamp without a time zone")
    if kind == KIND_LIFECYCLE:
        return _decode_lifecycle(when, record)
    if kind == KIND_RENAME:
        return _decode_rename(when, record)
    if kind == KIND_EVENT:
        return _decode_event(when, record)
    entity_id = record["e"]
    if not isinstance(entity_id, str) or not entity_id:
        raise ValueError("missing entity_id")
    attributes = record.get("a")
    if attributes is not None and not isinstance(attributes, str):
        raise ValueError("attributes must be JSON text")
    numeric = record.get("n")
    if numeric is not None and (isinstance(numeric, bool) or not isinstance(numeric, int | float)):
        raise ValueError("state_numeric must be a number")
    state = record.get("s")
    context_id = record.get("c")
    if not all(v is None or isinstance(v, str) for v in (state, context_id)):
        raise ValueError("state and context_id must be text")
    is_state_change = record.get("sc")
    if is_state_change is not None and not isinstance(is_state_change, bool):
        raise ValueError("is_state_change must be a boolean")
    return StateChange(
        time=when,
        entity_id=entity_id,
        state=state,
        state_numeric=float(numeric) if numeric is not None else None,
        attributes=attributes,
        context_id=context_id,
        is_state_change=is_state_change,
        origin=Origin(record.get("o", Origin.LIVE)),
        # Missing in files spooled by an earlier version.
        context_user_id=_optional_text(record, "cu"),
        context_parent_id=_optional_text(record, "cp"),
    )


def _decode_lifecycle(when: datetime, record: dict[str, Any]) -> LifecycleEvent:
    detail = record.get("d")
    if detail is not None and not isinstance(detail, dict):
        raise ValueError("detail must be an object")
    return LifecycleEvent(
        time=when,
        event=_required_text(record, "ev"),
        ha_version=_optional_text(record, "v"),
        detail=detail,
    )


def _decode_rename(when: datetime, record: dict[str, Any]) -> EntityRename:
    return EntityRename(
        time=when,
        old=_required_text(record, "old"),
        new=_required_text(record, "new"),
        unique_id=_optional_text(record, "u"),
        platform=_optional_text(record, "p"),
        source=_required_text(record, "src"),
    )


def _decode_event(when: datetime, record: dict[str, Any]) -> BusEvent:
    return BusEvent(
        time=when,
        event_type=_required_text(record, "ev"),
        event_id=str(UUID(_required_text(record, "id"))),
        data=_optional_text(record, "d"),
        context_id=_optional_text(record, "c"),
        context_user_id=_optional_text(record, "cu"),
        context_parent_id=_optional_text(record, "cp"),
        origin=_optional_text(record, "o"),
    )


def _required_text(record: dict[str, Any], key: str) -> str:
    value = record[key]
    if not isinstance(value, str) or not value:
        raise ValueError(f"{key} must be non-empty text")
    return value


def _optional_text(record: dict[str, Any], key: str) -> str | None:
    value = record.get(key)
    if value is not None and not isinstance(value, str):
        raise ValueError(f"{key} must be text")
    return value


# ── Spool ────────────────────────────────────────────────────────────────────


@dataclass(eq=False)
class SpoolSegment:
    """One segment file and its bookkeeping."""

    name: str
    path: str
    records: int
    size: int


class DiskSpool:
    """Append-only, size-capped spool of queue items on local disk."""

    def __init__(
        self,
        hass: HomeAssistant,
        directory: str,
        max_bytes: int,
    ) -> None:
        """Initialize the spool. Call load() before using it.

        ``max_bytes`` of 0 disables appending; segments already on disk are
        still replayed. ``dropped_records`` counts records the size cap deleted.
        """
        self._hass = hass
        self._directory = directory
        self.max_bytes = max(0, int(max_bytes))
        self._lock = threading.Lock()
        self._segments: list[SpoolSegment] = []  # oldest first
        # The segment append() writes to. Segments found at load() and segments
        # handed out for replay are never appended to again.
        self._active: SpoolSegment | None = None
        self._last_name_ns = 0
        self.corrupt_records = 0
        self.dropped_records = 0
        self.load_failed = False
        # Complete lines (or whole segments) couldn't be read, so something that
        # was saved is missing. A line cut short by a crash doesn't count.
        self.lost_records = False

    # ── Properties ──────────────────────────────────────────────────────────

    @property
    def enabled(self) -> bool:
        """Return True if new items may be appended."""
        return self.max_bytes > 0

    @property
    def pending_records(self) -> int:
        """Return the number of records on disk."""
        return sum(seg.records for seg in self._segments)

    @property
    def segment_count(self) -> int:
        """Return the number of segments on disk."""
        return len(self._segments)

    @property
    def size_bytes(self) -> int:
        """Return the total size of the segments on disk."""
        return sum(seg.size for seg in self._segments)

    def contains(self, seg: SpoolSegment) -> bool:
        """Return True if ``seg`` is still on disk (the cap may have deleted it)."""
        return any(s is seg for s in self._segments)

    # ── Public API ──────────────────────────────────────────────────────────

    async def load(self) -> None:
        """Scan the segments already on disk (on startup)."""
        await self._hass.async_add_executor_job(self._load)

    async def append(self, items: list[QueueItem]) -> int:
        """Persist ``items`` (oldest first). Returns how many were persisted.

        Returns 0 if the spool is disabled or the disk write failed. Items the
        cap forces out are counted as dropped and still count as persisted.
        """
        if not items or not self.enabled:
            return 0
        return await self._hass.async_add_executor_job(self._append, items)

    async def oldest_segment(self) -> SpoolSegment | None:
        """Return the oldest segment, sealed so nothing more is appended to it."""
        if not self._segments:
            return None
        return await self._hass.async_add_executor_job(self._oldest)

    async def read_segment(self, seg: SpoolSegment) -> list[QueueItem]:
        """Read a segment's items; corrupt lines are skipped and counted."""
        return await self._hass.async_add_executor_job(self._read, seg)

    async def delete_segment(self, seg: SpoolSegment) -> None:
        """Delete a segment (no-op if it is already gone)."""
        await self._hass.async_add_executor_job(self._delete, seg)

    # ── Executor jobs ───────────────────────────────────────────────────────

    def _load(self) -> None:
        with self._lock:
            os.makedirs(self._directory, exist_ok=True)
            names = sorted(
                n
                for n in os.listdir(self._directory)
                if n.startswith(SEGMENT_PREFIX) and n.endswith(SEGMENT_SUFFIX)
            )
            # Segments this run already wrote (load() may run after the first
            # appends) keep their objects: one may be under replay.
            known = {seg.name: seg for seg in self._segments}
            segments: list[SpoolSegment] = []
            for name in names:
                if name in known:
                    segments.append(known[name])
                    continue
                path = os.path.join(self._directory, name)
                try:
                    size, records = _count_lines(path)
                except OSError as err:
                    _LOGGER.warning("Can't read spool segment %s: %r", path, err)
                    self.lost_records = True
                    continue
                if size == 0:
                    _remove_quietly(path)
                    continue
                segments.append(SpoolSegment(name, path, records, size))
                self._last_name_ns = max(self._last_name_ns, _name_ns(name))
            self._segments = segments
            if self._active is not None and self._active not in segments:
                self._active = None
        if segments:
            _LOGGER.info(
                "TimescaleDB spool holds %d state change(s) in %d segment(s) (%.1f MiB); "
                "they will be written once the database is reachable",
                self.pending_records,
                len(segments),
                self.size_bytes / 1048576,
            )

    def _oldest(self) -> SpoolSegment | None:
        with self._lock:
            if not self._segments:
                return None
            seg = self._segments[0]
            if self._active is seg:
                self._active = None
            return seg

    def _append(self, items: list[QueueItem]) -> int:
        lines: list[bytes] = []
        unencodable = 0
        for item in items:
            try:
                lines.append(encode_item(item).encode("utf-8", "backslashreplace"))
            except Exception:
                # Shouldn't happen (json_dumps copes with anything); never stall.
                _LOGGER.exception("Can't spool the state change for %s; dropping it", item)
                unencodable += 1
        with self._lock:
            self._count_dropped(unencodable)
            max_bytes = self.max_bytes
            if max_bytes <= 0:
                return 0
            # A batch larger than the whole cap keeps only its newest lines.
            total = sum(len(line) for line in lines)
            skipped = 0
            while skipped < len(lines) and total > max_bytes:
                total -= len(lines[skipped])
                skipped += 1
            if skipped:
                kept = [line for line in lines[:skipped] if _must_keep(line)]
                lines = kept + lines[skipped:]
                skipped -= len(kept)
                self._count_dropped(skipped)
                _LOGGER.warning(
                    "TimescaleDB spool cap (%d MiB) is smaller than one batch; dropped the "
                    "%d oldest state change(s)",
                    max_bytes // 1048576,
                    skipped,
                )
            rescued = self._make_room(total, max_bytes)
            lines = rescued + lines
            try:
                self._write_lines(lines)
            except OSError as err:
                _LOGGER.error("Can't write to the TimescaleDB spool (%r)", err)
                self._active = None  # don't append after a possibly partial line
                if rescued:
                    self.lost_records = True
                return 0
        return len(items)

    def _make_room(self, incoming: int, max_bytes: int) -> list[bytes]:
        """Delete the oldest segments until ``incoming`` bytes fit under the cap.

        Returns the lifecycle markers and renames they held, to be written again:
        there are only a few, a lost stop marker would look like a crash, and a lost
        rename would cut off an entity's history.
        """
        kept: list[bytes] = []
        while self._segments and self.size_bytes + incoming > max_bytes:
            seg = self._segments.pop(0)
            if self._active is seg:
                self._active = None
            found = self._read_kept(seg)
            kept += found
            dropped = seg.records - len(found)
            _remove_quietly(seg.path)
            self._count_dropped(dropped)
            _LOGGER.warning(
                "TimescaleDB spool is full (%d MiB); deleted the oldest segment and its "
                "%d state change(s)",
                max_bytes // 1048576,
                dropped,
            )
        return kept

    def _read_kept(self, seg: SpoolSegment) -> list[bytes]:
        try:
            with open(seg.path, "rb") as f:
                return [line for line in f if _must_keep(line)]
        except OSError as err:
            _LOGGER.warning("Can't read spool segment %s: %r", seg.path, err)
            self.lost_records = True
            return []

    def _segment_max(self) -> int:
        """Segment size: at most an eighth of the cap, so the cap drops little at a time."""
        return max(1, min(SEGMENT_MAX_BYTES, self.max_bytes // 8))

    def _write_lines(self, lines: list[bytes]) -> int:
        """Append lines across segments, rotating at _segment_max(). Lock held."""
        os.makedirs(self._directory, exist_ok=True)
        segment_max = self._segment_max()
        i = 0
        while i < len(lines):
            seg = self._active
            if seg is None or seg.size >= segment_max:
                seg = self._new_segment()
            chunk: list[bytes] = []
            size = seg.size
            # Always at least one line, so a line longer than a segment still fits.
            while i < len(lines) and (not chunk or size + len(lines[i]) <= segment_max):
                chunk.append(lines[i])
                size += len(lines[i])
                i += 1
            data = b"".join(chunk)
            with open(seg.path, "ab") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            if not self.contains(seg):
                self._segments.append(seg)
            seg.size += len(data)
            seg.records += len(chunk)
            if i < len(lines) or seg.size >= segment_max:
                self._active = None  # full: the next line starts a new segment
        return len(lines)

    def _new_segment(self) -> SpoolSegment:
        name_ns = max(time.time_ns(), self._last_name_ns + 1)
        self._last_name_ns = name_ns
        name = f"{SEGMENT_PREFIX}{name_ns:020d}{SEGMENT_SUFFIX}"
        seg = SpoolSegment(name, os.path.join(self._directory, name), 0, 0)
        self._active = seg
        return seg

    def _read(self, seg: SpoolSegment) -> list[QueueItem]:
        items: list[QueueItem] = []
        corrupt = 0
        try:
            with open(seg.path, "rb") as f:
                for raw in f:
                    if not raw.strip():
                        continue
                    try:
                        items.append(decode_item(raw.decode("utf-8")))
                    except (ValueError, KeyError, TypeError) as err:
                        corrupt += 1
                        if raw.endswith(b"\n"):
                            self.lost_records = True
                        _LOGGER.debug("Skipping corrupt spool line in %s: %r", seg.name, err)
        except FileNotFoundError:
            return []
        except OSError as err:
            self._set_aside(seg, err)
            return []
        if corrupt:
            self.corrupt_records += corrupt
            _LOGGER.warning(
                "Skipped %d corrupt line(s) in TimescaleDB spool segment %s", corrupt, seg.name
            )
        return items

    def _set_aside(self, seg: SpoolSegment, err: OSError) -> None:
        """Stop tracking a segment that can't be read, so replay moves on.

        Its records count as dropped. The file is renamed to ``*.bad`` (if
        possible) and kept for inspection; it is never loaded again.
        """
        with self._lock:
            self.lost_records = True
            if self._active is seg:
                self._active = None
            if self.contains(seg):
                self._segments.remove(seg)
                self._count_dropped(seg.records)
        _LOGGER.error(
            "Can't read TimescaleDB spool segment %s (%r); skipping its %d state change(s)",
            seg.path,
            err,
            seg.records,
        )
        try:
            os.replace(seg.path, seg.path + ".bad")
        except OSError:
            _LOGGER.debug("Can't rename unreadable spool segment %s", seg.path, exc_info=True)

    def _delete(self, seg: SpoolSegment) -> None:
        with self._lock:
            if self._active is seg:
                self._active = None
            if self.contains(seg):
                self._segments.remove(seg)
            _remove_quietly(seg.path)

    def _count_dropped(self, count: int) -> None:
        """Count records lost to the cap. Lock held."""
        if count > 0:
            self.dropped_records += count


def _must_keep(line: bytes) -> bool:
    """Return True if a spool line is a valid lifecycle marker or entity rename."""
    if not line.endswith(b"\n") or b'"k"' not in line[:8]:
        return False
    if b'"' + KIND_STATE.encode() + b'"' in line[:12]:
        return False  # the usual case: no need to parse it
    try:
        return isinstance(decode_item(line.decode("utf-8")), LifecycleEvent | EntityRename)
    except (ValueError, KeyError, TypeError):
        return False


def _count_lines(path: str) -> tuple[int, int]:
    """Return (size, number of lines) of a file; a final unterminated line counts."""
    size = 0
    records = 0
    last = b""
    with open(path, "rb") as f:
        while block := f.read(1 << 20):
            size += len(block)
            records += block.count(b"\n")
            last = block[-1:]
    if size and last != b"\n":
        records += 1  # e.g. a line cut short by a crash (skipped as corrupt on read)
    return size, records


def _name_ns(name: str) -> int:
    try:
        return int(name[len(SEGMENT_PREFIX) : -len(SEGMENT_SUFFIX)])
    except ValueError:
        return 0


def _remove_quietly(path: str) -> None:
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    except OSError as err:
        _LOGGER.warning("Can't delete spool segment %s: %r", path, err)


def items_min_time(items: Iterable[QueueItem]) -> datetime | None:
    """Return the oldest item time, or None for no items."""
    return min((item.time for item in items), default=None)
