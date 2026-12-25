"""Tests for the disk spool and the writer's spooling and replay (WP4)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import threading
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest

from custom_components.timescaledb_exporter import spool as spool_module
from custom_components.timescaledb_exporter.const import Origin, WriterState
from custom_components.timescaledb_exporter.db import writer
from custom_components.timescaledb_exporter.db.aggregates import (
    refresh_aggregates,
    refresh_pieces,
    refresh_window,
)
from custom_components.timescaledb_exporter.db.sql import (
    CAGG_REFRESH_ORDER,
    DELETE_DUPLICATE_DIFF_RENAMES_SQL,
    INSERT_DEAD_LETTER_SQL,
    INSERT_LIFECYCLE_SQL,
    INSERT_RENAMES_SQL,
    REFRESH_CAGG_SQL,
    UPSERT_METADATA_SQL,
    WRITE_STATES_SQL,
)
from custom_components.timescaledb_exporter.db.writer import (
    EntityRename,
    LifecycleEvent,
    StateChange,
    TimescaleExporter,
)
from custom_components.timescaledb_exporter.spool import DiskSpool, decode_item, encode_item

BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


# ── Helpers ──────────────────────────────────────────────────────────────────


class FakeHass:
    """Just enough of HomeAssistant for DiskSpool: a real executor."""

    async def async_add_executor_job(self, func: Callable[..., Any], *args: Any) -> Any:
        return await asyncio.get_running_loop().run_in_executor(None, func, *args)


def sc(seq: int = 0, entity_id: str = "sensor.temp", **kwargs: Any) -> StateChange:
    return StateChange(
        time=kwargs.pop("time", BASE_TIME + timedelta(seconds=seq)),
        entity_id=entity_id,
        state=kwargs.pop("state", str(seq)),
        state_numeric=kwargs.pop("state_numeric", float(seq)),
        attributes=kwargs.pop("attributes", {"unit_of_measurement": "°C"}),
        context_id=kwargs.pop("context_id", f"ctx{seq}"),
        is_state_change=kwargs.pop("is_state_change", True),
        **kwargs,
    )


def make_spool(directory: Path, max_bytes: int = 1 << 30) -> DiskSpool:
    return DiskSpool(FakeHass(), str(directory), max_bytes)  # type: ignore[arg-type]


def segment_files(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir())


class DedupDB:
    """Fake pool emulating ``ON CONFLICT (entity_id, time) DO NOTHING``.

    ``fail_writes`` makes the next N writes raise a transient error.
    """

    def __init__(self) -> None:
        self.rows: dict[tuple[str, datetime], tuple[Any, ...]] = {}
        self.write_calls = 0
        self.fail_writes = 0
        self.fail_forever = False
        self.refreshes: list[tuple[Any, ...]] = []

        self.conn = AsyncMock()
        self.conn.execute = AsyncMock(side_effect=self._execute)
        ctx = AsyncMock()
        ctx.__aenter__ = AsyncMock(return_value=self.conn)
        ctx.__aexit__ = AsyncMock(return_value=False)
        self.pool = MagicMock()
        self.pool.acquire.return_value = ctx

    async def _execute(self, sql: str, *args: Any, **kwargs: Any) -> str:
        if sql == WRITE_STATES_SQL:
            self.write_calls += 1
            if self.fail_forever or self.fail_writes > 0:
                self.fail_writes = max(0, self.fail_writes - 1)
                raise OSError("connection refused")
            inserted = 0
            for i, (time_, entity_id) in enumerate(zip(args[0], args[1], strict=True)):
                key = (entity_id, time_)
                if key not in self.rows:
                    self.rows[key] = tuple(col[i] for col in args)
                    inserted += 1
            return f"INSERT 0 {inserted}"
        if sql in (UPSERT_METADATA_SQL, INSERT_DEAD_LETTER_SQL):
            return "INSERT 0 1"
        if sql == REFRESH_CAGG_SQL:
            self.refreshes.append(args)
            return "CALL"
        raise AssertionError(f"unexpected SQL: {sql}")


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(writer, "backoff_delay", lambda attempt: 0)


async def wait_for(predicate: Callable[[], bool], limit: float = 5) -> None:
    async with asyncio.timeout(limit):
        while not predicate():  # noqa: ASYNC110 - polling test state
            await asyncio.sleep(0.01)


def file_sizes(directory: Path) -> list[int]:
    return [f.stat().st_size for f in directory.iterdir()]


def set_mode(path: str, mode: int) -> None:
    os.chmod(path, mode)


def append_text(path: str, text: str) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(text)


# ── Record encoding ──────────────────────────────────────────────────────────


def test_record_format() -> None:
    item = sc(seq=1, attributes={"friendly_name": "Température ☀"}, origin=Origin.SNAPSHOT)
    line = encode_item(item)
    assert line.endswith("\n") and line.count("\n") == 1
    record = json.loads(line)
    assert record == {
        "k": "s",
        "t": "2026-01-01T00:00:01+00:00",
        "e": "sensor.temp",
        "s": "1",
        "n": 1.0,
        "a": '{"friendly_name":"Température ☀"}',
        "c": "ctx1",
        "cu": None,
        "cp": None,
        "sc": True,
        "o": "snapshot",
    }


def test_decode_reads_records_without_the_later_context_ids() -> None:
    record = json.loads(encode_item(sc(context_user_id="user", context_parent_id="parent")))
    del record["cu"], record["cp"]
    item = decode_item(json.dumps(record))
    assert isinstance(item, StateChange)
    assert (item.context_id, item.context_user_id, item.context_parent_id) == ("ctx0", None, None)


def test_decode_keeps_attributes_as_json_text() -> None:
    item = sc(seq=2, attributes={"a": [1, 2], "nan": float("nan")})
    decoded = decode_item(encode_item(item))
    assert decoded.attributes == '{"a":[1,2],"nan":null}'
    assert decoded.time == item.time
    assert decoded.origin is Origin.LIVE
    # Re-encoding a replayed item doesn't serialize the attributes twice.
    assert encode_item(decoded) == encode_item(item)


@pytest.mark.parametrize(
    "line",
    [
        "not json",
        "[]",
        '{"k":"l","t":"2026-01-01T00:00:00+00:00"}',  # no event
        '{"k":"s","t":"2026-01-01T00:00:00","e":"sensor.x"}',  # naive time
        '{"k":"s","t":"2026-01-01T00:00:00+00:00"}',  # no entity_id
        '{"k":"s","t":"2026-01-01T00:00:00+00:00","e":"sensor.x","a":{"x":1}}',
        '{"k":"s","t":"2026-01-01T00:00:00+00:00","e":"sensor.x","n":"1"}',
        '{"k":"s","t":"2026-01-01T00:00:00+00:00","e":"sensor.x","o":"bogus"}',
        '{"k":"s","t":"2026-01-01T00:00:00+00:00","e":"sensor.x","s":5}',
        '{"k":"s","t":"2026-01-01T00:00:00+00:00","e":"sensor.x","c":["x"]}',
        '{"k":"s","t":"2026-01-01T00:00:00+00:00","e":"sensor.x","sc":"true"}',
    ],
)
def test_decode_rejects_invalid_records(line: str) -> None:
    with pytest.raises((ValueError, KeyError, TypeError)):
        decode_item(line)


# ── DiskSpool ────────────────────────────────────────────────────────────────


async def test_round_trip(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    items = [
        sc(seq=0, attributes={"friendly_name": "日本語 🌡", "list": ["ä", "ö"]}),
        sc(seq=1, attributes=None, state=None, state_numeric=None, context_id=None),
        sc(seq=2, is_state_change=None, context_user_id="user", context_parent_id="parent"),
    ]
    assert await spool.append(items) == 3
    assert spool.pending_records == 3
    assert spool.size_bytes == sum(file_sizes(tmp_path))

    seg = await spool.oldest_segment()
    assert seg is not None
    read = await spool.read_segment(seg)
    assert [r.time for r in read] == [i.time for i in items]
    assert json.loads(read[0].attributes) == {"friendly_name": "日本語 🌡", "list": ["ä", "ö"]}
    assert read[1].attributes is None and read[1].state is None and read[1].context_id is None
    assert read[2].is_state_change is None
    assert [(r.context_user_id, r.context_parent_id) for r in read] == [
        (None, None),
        (None, None),
        ("user", "parent"),
    ]

    await spool.delete_segment(seg)
    assert spool.pending_records == 0
    assert spool.size_bytes == 0
    assert segment_files(tmp_path) == []


async def test_segment_names_sort_in_write_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(spool_module, "SEGMENT_MAX_BYTES", 300)
    spool = make_spool(tmp_path)
    await spool.load()
    for i in range(10):
        await spool.append([sc(seq=i)])
    names = segment_files(tmp_path)
    assert len(names) > 1
    assert all(n.startswith("seg-") and n.endswith(".jsonl") and len(n) == 30 for n in names)
    times = []
    while (seg := await spool.oldest_segment()) is not None:
        times += [r.time for r in await spool.read_segment(seg)]
        await spool.delete_segment(seg)
    assert times == [sc(seq=i).time for i in range(10)]


async def test_segments_rotate_at_max_size(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(spool_module, "SEGMENT_MAX_BYTES", 1000)
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=i) for i in range(30)])
    sizes = file_sizes(tmp_path)
    assert len(sizes) > 1
    assert all(size <= 1000 for size in sizes)
    assert spool.pending_records == 30


async def test_corrupt_lines_are_skipped_and_counted(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=0), sc(seq=1)])
    seg = await spool.oldest_segment()
    assert seg is not None
    append_text(seg.path, "garbage\n")
    append_text(seg.path, '{"k":"s","t":"2026-01-01T00:00:09+00:00","e":"sensor.cut')  # torn

    reloaded = make_spool(tmp_path)
    await reloaded.load()
    assert reloaded.pending_records == 4  # line count, including the bad ones
    seg = await reloaded.oldest_segment()
    assert seg is not None
    items = await reloaded.read_segment(seg)
    assert [i.time for i in items] == [sc(seq=0).time, sc(seq=1).time]
    assert reloaded.corrupt_records == 2


async def test_cap_deletes_the_oldest_segment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(spool_module, "SEGMENT_MAX_BYTES", 500)
    line_size = len(encode_item(sc(seq=0)).encode())
    spool = make_spool(tmp_path, max_bytes=line_size * 6)
    await spool.load()
    for i in range(10):
        assert await spool.append([sc(seq=i)]) == 1
    assert spool.size_bytes <= line_size * 6
    assert spool.dropped_records > 0
    assert spool.pending_records + spool.dropped_records == 10

    remaining = []
    while (seg := await spool.oldest_segment()) is not None:
        remaining += [i.time for i in await spool.read_segment(seg)]
        await spool.delete_segment(seg)
    # The newest items survive; the oldest went first.
    assert remaining == [sc(seq=i).time for i in range(10 - len(remaining), 10)]


async def test_small_cap_drops_only_part_of_the_spool(tmp_path: Path) -> None:
    """With a cap below the segment size, segments shrink so the cap drops little."""
    line_size = len(encode_item(sc(seq=0)).encode())
    spool = make_spool(tmp_path, max_bytes=line_size * 40)
    await spool.load()
    for i in range(60):
        await spool.append([sc(seq=i)])
    assert len(file_sizes(tmp_path)) > 1
    # Each overflow deletes one small segment, so most of the cap stays in use.
    assert spool.pending_records >= 30
    assert spool.pending_records + spool.dropped_records == 60


async def test_unreadable_segment_is_set_aside(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=0), sc(seq=1)])
    seg = await spool.oldest_segment()
    assert seg is not None
    set_mode(seg.path, 0)
    try:
        assert await spool.read_segment(seg) == []
    finally:
        set_mode(seg.path + ".bad", 0o600)
    assert not spool.contains(seg)
    assert spool.pending_records == 0
    assert spool.dropped_records == 2
    assert segment_files(tmp_path) == [seg.name + ".bad"]


async def test_batch_bigger_than_the_cap_keeps_the_newest(tmp_path: Path) -> None:
    line_size = len(encode_item(sc(seq=0)).encode())
    spool = make_spool(tmp_path, max_bytes=line_size * 3)
    await spool.load()
    assert await spool.append([sc(seq=i) for i in range(10)]) == 10
    assert spool.pending_records == 3
    assert spool.dropped_records == 7
    times = []
    while (seg := await spool.oldest_segment()) is not None:
        times += [i.time for i in await spool.read_segment(seg)]
        await spool.delete_segment(seg)
    assert times == [sc(seq=i).time for i in (7, 8, 9)]


async def test_disabled_spool_persists_nothing(tmp_path: Path) -> None:
    spool = make_spool(tmp_path, max_bytes=0)
    await spool.load()
    assert not spool.enabled
    assert await spool.append([sc(seq=0)]) == 0
    assert segment_files(tmp_path) == []


async def test_load_counts_existing_segments_and_never_appends_to_them(tmp_path: Path) -> None:
    first = make_spool(tmp_path)
    await first.load()
    await first.append([sc(seq=0), sc(seq=1)])
    [name] = segment_files(tmp_path)

    second = make_spool(tmp_path)
    await second.load()
    assert second.pending_records == 2
    await second.append([sc(seq=2)])
    names = segment_files(tmp_path)
    assert len(names) == 2 and names[0] == name and names[1] > name


async def test_load_removes_empty_segments(tmp_path: Path) -> None:
    (tmp_path / "seg-00000000000000000001.jsonl").write_bytes(b"")
    (tmp_path / "unrelated.txt").write_text("keep me")
    spool = make_spool(tmp_path)
    await spool.load()
    assert spool.pending_records == 0
    assert segment_files(tmp_path) == ["unrelated.txt"]


async def test_segment_handed_out_for_replay_is_sealed(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=0)])
    seg = await spool.oldest_segment()
    assert seg is not None
    await spool.append([sc(seq=1)])  # must not go into the segment being replayed
    assert len(segment_files(tmp_path)) == 2
    assert len(await spool.read_segment(seg)) == 1
    await spool.delete_segment(seg)
    assert spool.pending_records == 1


async def test_append_failure_returns_zero(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    spool = make_spool(tmp_path)
    await spool.load()

    def fail(*args: Any) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", fail)
    assert await spool.append([sc(seq=0)]) == 0


# ── Writer: spooling ─────────────────────────────────────────────────────────


async def test_writer_spools_while_starting(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    exporter = TimescaleExporter(
        pool=None, batch_size=10, flush_interval=0.01, max_queue_size=100, spool=spool
    )
    assert exporter.state == WriterState.STARTING
    for i in range(49):
        exporter.enqueue(sc(seq=i))
    await exporter.start()
    try:
        await asyncio.sleep(0.05)
        assert exporter.stats.total_spooled == 0  # below the 50% threshold
        exporter.enqueue(sc(seq=49))
        await wait_for(lambda: exporter.stats.total_spooled > 0)
    finally:
        await exporter.stop(drain_timeout=0)
    # The oldest went to disk; the newest batch_size stayed in memory.
    assert exporter.stats.total_spooled == 40
    assert exporter.stats.spool_pending == 40
    assert exporter.stats.spool_bytes == spool.size_bytes > 0
    seg = await spool.oldest_segment()
    assert seg is not None
    assert [i.time for i in await spool.read_segment(seg)] == [sc(seq=i).time for i in range(40)]


async def test_writer_spools_when_disconnected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(writer, "DISCONNECTED_AFTER", 0)
    db = DedupDB()
    db.fail_forever = True
    spool = make_spool(tmp_path)
    await spool.load()
    exporter = TimescaleExporter(
        pool=db.pool, batch_size=5, flush_interval=0.01, max_queue_size=40, spool=spool
    )
    await exporter.start()
    try:
        for i in range(30):
            exporter.enqueue(sc(seq=i))
        await wait_for(lambda: exporter.stats.total_spooled > 0)
        assert exporter.state == WriterState.DISCONNECTED
    finally:
        db.fail_forever = False
        await exporter.stop(drain_timeout=0)
    # Never spooled: the batch being retried and the newest batch_size items.
    assert exporter.stats.total_spooled <= 30 - 5 - 5


async def test_writer_does_not_spool_while_retrying(tmp_path: Path) -> None:
    db = DedupDB()
    db.fail_forever = True
    spool = make_spool(tmp_path)
    await spool.load()
    exporter = TimescaleExporter(
        pool=db.pool, batch_size=5, flush_interval=0.01, max_queue_size=40, spool=spool
    )
    await exporter.start()
    try:
        for i in range(30):
            exporter.enqueue(sc(seq=i))
        await wait_for(lambda: db.write_calls > 5)
        assert exporter.state == WriterState.RETRYING
        assert exporter.stats.total_spooled == 0
    finally:
        db.fail_forever = False
        await exporter.stop(drain_timeout=0)


async def test_stop_during_a_spool_write_spools_nothing_twice(tmp_path: Path) -> None:
    """stop() cancelling the flush loop mid-append doesn't return what's on disk."""
    spool = make_spool(tmp_path)
    await spool.load()
    started, release = threading.Event(), threading.Event()
    real_append = spool._append

    def slow_append(items: list[Any]) -> int:
        started.set()
        release.wait(5)
        return real_append(items)

    spool._append = slow_append  # type: ignore[method-assign]
    exporter = TimescaleExporter(
        pool=None, batch_size=10, flush_interval=0.01, max_queue_size=100, spool=spool
    )
    for i in range(50):
        exporter.enqueue(sc(seq=i))
    await exporter.start()
    await wait_for(started.is_set)

    stopping = asyncio.create_task(exporter.stop(drain_timeout=0))
    await asyncio.sleep(0.05)  # stop() has cancelled the flush loop by now
    release.set()
    leftover = await stopping

    assert exporter.stats.total_spooled == 40
    assert spool.pending_records == 40
    assert [i.time for i in leftover] == [sc(seq=i).time for i in range(40, 50)]


async def test_spool_disabled_drops_the_oldest_in_memory(tmp_path: Path) -> None:
    spool = make_spool(tmp_path, max_bytes=0)
    await spool.load()
    exporter = TimescaleExporter(pool=None, max_queue_size=10, spool=spool)
    for i in range(15):
        exporter.enqueue(sc(seq=i))
    await exporter._maybe_spool()
    assert exporter.stats.total_spooled == 0
    assert exporter.stats.total_dropped == 5
    assert [i.time for i in exporter._queue] == [sc(seq=i).time for i in range(5, 15)]


async def test_cap_drops_count_towards_total_dropped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    line_size = len(encode_item(sc(seq=0)).encode())
    spool = make_spool(tmp_path, max_bytes=line_size * 4)
    await spool.load()
    exporter = TimescaleExporter(pool=None, batch_size=1, max_queue_size=10, spool=spool)
    for i in range(10):
        exporter.enqueue(sc(seq=i))
    async with exporter._write_lock:
        await exporter._maybe_spool()
    assert exporter.stats.total_dropped == 9 - 4
    assert exporter.stats.spool_pending == 4


async def test_spool_leftovers(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    exporter = TimescaleExporter(pool=None, spool=spool)
    assert await exporter.spool_leftovers([sc(seq=0), sc(seq=1)]) == 2
    assert exporter.stats.total_spooled == 2
    assert exporter.stats.spool_pending == 2

    spool.max_bytes = 0
    assert await exporter.spool_leftovers([sc(seq=2)]) == 0
    assert exporter.stats.total_dropped == 1


# ── Writer: replay ───────────────────────────────────────────────────────────


async def test_replay_after_reconnect_writes_everything_once(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    spooled = [sc(seq=i) for i in range(23)]
    await spool.append(spooled)

    db = DedupDB()
    exporter = TimescaleExporter(pool=None, batch_size=5, flush_interval=0.01, spool=spool)
    await exporter.start()
    try:
        live = [sc(seq=i, entity_id="sensor.live") for i in range(7)]
        for item in live:
            exporter.enqueue(item)
        exporter.set_pool(db.pool)
        await wait_for(lambda: spool.pending_records == 0 and exporter.queue_size == 0)
    finally:
        await exporter.stop()

    assert len(db.rows) == 30
    assert exporter.stats.total_replayed == 23
    assert exporter.stats.total_duplicates == 0
    assert exporter.stats.spool_pending == 0
    assert segment_files(tmp_path) == []
    # Replayed attributes are sent as the stored JSON text, unchanged.
    row = db.rows[("sensor.temp", sc(seq=0).time)]
    assert row[4] == '{"unit_of_measurement":"°C"}'
    assert row[7] == "live"


async def test_stop_during_a_segment_delete_leaves_stats_in_step(tmp_path: Path) -> None:
    """stop() cancelling the flush loop mid-delete still reports the spool as empty."""
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=i) for i in range(5)])
    started, release = threading.Event(), threading.Event()
    real_delete = spool._delete

    def slow_delete(seg: Any) -> None:
        real_delete(seg)
        started.set()
        release.wait(5)

    spool._delete = slow_delete  # type: ignore[method-assign]
    db = DedupDB()
    exporter = TimescaleExporter(pool=db.pool, batch_size=5, flush_interval=0.01, spool=spool)
    await exporter.start()
    await wait_for(started.is_set)

    stopping = asyncio.create_task(exporter.stop())
    await asyncio.sleep(0.05)  # stop() has cancelled the flush loop by now
    release.set()
    await stopping

    assert spool.pending_records == 0
    assert exporter.stats.spool_pending == 0
    assert exporter.stats.spool_bytes == 0


async def test_live_items_are_written_before_replay(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=i) for i in range(20)])
    db = DedupDB()
    order: list[str] = []
    original = db._execute

    async def record(sql: str, *args: Any, **kwargs: Any) -> str:
        if sql == WRITE_STATES_SQL:
            order.append(args[1][0])
        return await original(sql, *args, **kwargs)

    db.conn.execute.side_effect = record
    exporter = TimescaleExporter(pool=None, batch_size=5, flush_interval=0.01, spool=spool)
    exporter.enqueue(sc(seq=0, entity_id="sensor.live"))
    await exporter.start()
    try:
        exporter.set_pool(db.pool)
        await wait_for(lambda: spool.pending_records == 0)
    finally:
        await exporter.stop()
    assert order[0] == "sensor.live"


async def test_replay_interrupted_mid_segment_resumes_without_loss(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    spooled = [sc(seq=i) for i in range(20)]
    await spool.append(spooled)

    db = DedupDB()
    original = db._execute

    async def fail_after_two_batches(sql: str, *args: Any, **kwargs: Any) -> str:
        if sql == WRITE_STATES_SQL and db.write_calls >= 2:
            db.write_calls += 1
            raise OSError("connection reset")
        return await original(sql, *args, **kwargs)

    db.conn.execute.side_effect = fail_after_two_batches
    exporter = TimescaleExporter(pool=None, batch_size=5, flush_interval=0.01, spool=spool)
    await exporter.start()
    exporter.set_pool(db.pool)
    await wait_for(lambda: db.write_calls >= 3)
    # "Crash": stop without the segment being finished, then start over.
    await exporter.stop(drain_timeout=0)
    db.conn.execute.side_effect = original
    assert segment_files(tmp_path)  # the segment is still on disk
    written_before = len(db.rows)
    assert written_before == 10

    spool2 = make_spool(tmp_path)
    await spool2.load()
    assert spool2.pending_records == 20
    exporter2 = TimescaleExporter(pool=db.pool, batch_size=5, flush_interval=0.01, spool=spool2)
    await exporter2.start()
    try:
        await wait_for(lambda: spool2.pending_records == 0)
    finally:
        await exporter2.stop()
    assert len(db.rows) == 20
    assert {k[1] for k in db.rows} == {i.time for i in spooled}
    assert exporter2.stats.total_duplicates == written_before


async def test_replay_retries_transient_errors(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=i) for i in range(12)])
    db = DedupDB()
    db.fail_writes = 3
    exporter = TimescaleExporter(pool=db.pool, batch_size=5, flush_interval=0.01, spool=spool)
    await exporter.start()
    try:
        await wait_for(lambda: spool.pending_records == 0)
    finally:
        await exporter.stop()
    assert len(db.rows) == 12
    assert exporter.stats.total_retries >= 3
    assert exporter.state == WriterState.CONNECTED


async def test_replay_halves_a_batch_that_times_out(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=i) for i in range(8)])
    db = DedupDB()
    original = db._execute

    async def slow_big_batches(sql: str, *args: Any, **kwargs: Any) -> str:
        if sql == WRITE_STATES_SQL and len(args[0]) > 2:
            raise asyncpg.QueryCanceledError("statement timeout")
        return await original(sql, *args, **kwargs)

    db.conn.execute.side_effect = slow_big_batches
    exporter = TimescaleExporter(pool=db.pool, batch_size=8, flush_interval=0.01, spool=spool)
    await exporter.start()
    try:
        await wait_for(lambda: spool.pending_records == 0)
    finally:
        await exporter.stop()
    assert len(db.rows) == 8


async def test_replay_of_old_rows_refreshes_the_aggregates(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    old = datetime.now(UTC) - timedelta(days=3)
    await spool.append([sc(seq=i, time=old + timedelta(seconds=i)) for i in range(3)])
    db = DedupDB()
    exporter = TimescaleExporter(pool=db.pool, batch_size=5, flush_interval=0.01, spool=spool)
    await exporter.start()
    try:
        await wait_for(lambda: len(db.refreshes) == len(CAGG_REFRESH_ORDER))
    finally:
        await exporter.stop()
    assert [r[0] for r in db.refreshes] == list(CAGG_REFRESH_ORDER)
    lo, hi = db.refreshes[0][1], db.refreshes[0][2]
    assert lo == old.replace(hour=0, minute=0, second=0, microsecond=0)
    assert hi <= datetime.now(UTC) - timedelta(hours=1)


async def test_failed_refresh_is_retried(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    old = datetime.now(UTC) - timedelta(days=3)
    await spool.append([sc(seq=0, time=old)])
    db = DedupDB()
    original = db._execute
    failures = {"left": 2}

    async def flaky_refresh(sql: str, *args: Any, **kwargs: Any) -> str:
        if sql == REFRESH_CAGG_SQL and failures["left"]:
            failures["left"] -= 1
            raise OSError("connection reset")
        return await original(sql, *args, **kwargs)

    db.conn.execute.side_effect = flaky_refresh
    exporter = TimescaleExporter(pool=db.pool, batch_size=5, flush_interval=0.01, spool=spool)
    await exporter.start()
    try:
        await wait_for(lambda: len(db.refreshes) == len(CAGG_REFRESH_ORDER))
    finally:
        await exporter.stop()
    assert failures["left"] == 0
    assert db.refreshes[0][1] == old.replace(hour=0, minute=0, second=0, microsecond=0)


async def test_replay_does_not_overwrite_entity_metadata(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=0, attributes={"unit_of_measurement": "W"})])
    db = DedupDB()
    exporter = TimescaleExporter(pool=db.pool, batch_size=5, flush_interval=0.01, spool=spool)
    await exporter.start()
    try:
        await wait_for(lambda: spool.pending_records == 0)
    finally:
        await exporter.stop()
    metadata_calls = [
        c for c in db.conn.execute.call_args_list if c.args and c.args[0] == UPSERT_METADATA_SQL
    ]
    assert metadata_calls == []


async def test_load_keeps_segments_written_before_it(tmp_path: Path) -> None:
    """load() may run after the first appends (it runs in the background)."""
    old = make_spool(tmp_path)
    await old.load()
    await old.append([sc(seq=0)])  # left by an earlier run

    spool = make_spool(tmp_path)
    await spool.append([sc(seq=1)])  # appended before load() finished
    [mine] = spool._segments
    await spool.load()
    assert spool.pending_records == 2
    assert any(seg is mine for seg in spool._segments)


async def test_replay_of_recent_rows_does_not_refresh(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    now = datetime.now(UTC)
    await spool.append([sc(seq=i, time=now - timedelta(minutes=i)) for i in range(3)])
    db = DedupDB()
    exporter = TimescaleExporter(pool=db.pool, batch_size=5, flush_interval=0.01, spool=spool)
    await exporter.start()
    try:
        await wait_for(lambda: spool.pending_records == 0)
        await asyncio.sleep(0.05)
    finally:
        await exporter.stop()
    assert db.refreshes == []


async def test_replay_skips_a_segment_the_cap_deleted(tmp_path: Path) -> None:
    spool = make_spool(tmp_path)
    await spool.load()
    await spool.append([sc(seq=i) for i in range(10)])
    db = DedupDB()
    exporter = TimescaleExporter(pool=db.pool, batch_size=5, spool=spool)
    async with exporter._write_lock:
        await exporter._replay_batch()
        assert exporter._replay is not None
        await spool.delete_segment(exporter._replay.segment)  # as the cap would
        await exporter._replay_batch()
    assert exporter._replay is None
    assert len(db.rows) == 5


# ── Aggregate refresh helper ─────────────────────────────────────────────────


def test_refresh_window_alignment() -> None:
    now = datetime(2026, 3, 10, 12, 30, tzinfo=UTC)
    lo, hi = refresh_window(
        datetime(2026, 3, 1, 15, 0, tzinfo=UTC), datetime(2026, 3, 5, 1, 0, tzinfo=UTC), now
    )
    assert lo == datetime(2026, 3, 1, tzinfo=UTC)
    assert hi == datetime(2026, 3, 6, tzinfo=UTC)
    # The end is capped an hour before now.
    _, hi = refresh_window(datetime(2026, 3, 1, tzinfo=UTC), now, now)
    assert hi == now - timedelta(hours=1)
    # Nothing to refresh: the only bucket is still within the last hour.
    just_after_midnight = datetime(2026, 3, 10, 0, 30, tzinfo=UTC)
    assert (
        refresh_window(
            just_after_midnight - timedelta(minutes=20), just_after_midnight, just_after_midnight
        )
        is None
    )


def test_refresh_pieces_are_at_most_30_days() -> None:
    lo = datetime(2026, 1, 1, tzinfo=UTC)
    pieces = refresh_pieces(lo, lo + timedelta(days=65))
    assert [(b - a).days for a, b in pieces] == [30, 30, 5]
    assert pieces[0][0] == lo and pieces[-1][1] == lo + timedelta(days=65)


async def test_refresh_aggregates_calls_every_cagg_per_piece() -> None:
    conn = AsyncMock()
    end = datetime.now(UTC) - timedelta(days=1)
    await refresh_aggregates(conn, end - timedelta(days=40), end)
    calls = [c.args for c in conn.execute.call_args_list]
    assert len(calls) == len(CAGG_REFRESH_ORDER) * 2
    assert [c[1] for c in calls[:2]] == ["ha_states_5min", "ha_states_5min"]
    assert all(c[0] == REFRESH_CAGG_SQL for c in calls)
    assert all(c.kwargs["timeout"] == 1800 for c in conn.execute.call_args_list)


# ── Lifecycle and rename items (shared by WP6 and WP7) ───────────────────────

LIFECYCLE = LifecycleEvent(BASE_TIME, "db_outage", "2026.12.1", {"spooled": 3})
RENAME = EntityRename(BASE_TIME, "sensor.a", "sensor.b", "uid", "mqtt", "event")


@pytest.mark.parametrize(
    "item",
    [
        LIFECYCLE,
        LifecycleEvent(BASE_TIME, "ha_stop"),
        RENAME,
        EntityRename(BASE_TIME, "sensor.a", "sensor.b", None, None, "registry_diff"),
    ],
)
def test_other_item_types_round_trip(item: LifecycleEvent | EntityRename) -> None:
    assert decode_item(encode_item(item)) == item


@pytest.mark.parametrize(
    "line",
    [
        '{"k":"l","t":"2026-01-01T00:00:00+00:00","ev":"ha_stop","d":"text"}',
        '{"k":"r","t":"2026-01-01T00:00:00+00:00","old":"sensor.a","src":"event"}',
        '{"k":"r","t":"2026-01-01T00:00:00+00:00","old":"a.a","new":"a.b","u":1,"src":"event"}',
        '{"k":"x","t":"2026-01-01T00:00:00+00:00"}',
    ],
)
def test_invalid_other_item_types_are_rejected(line: str) -> None:
    with pytest.raises((ValueError, KeyError)):
        decode_item(line)


async def test_mixed_segment_is_replayed_without_refresh_for_old_markers(tmp_path: Path) -> None:
    """All types replay; only states count towards the aggregate refresh."""
    calls: list[str] = []
    db = DedupDB()
    execute = db.conn.execute.side_effect

    async def _execute(sql: str, *args: Any, **kwargs: Any) -> str:
        if sql == DELETE_DUPLICATE_DIFF_RENAMES_SQL:
            return "DELETE 0"
        if sql in (INSERT_LIFECYCLE_SQL, INSERT_RENAMES_SQL):
            calls.append(sql)
            return "INSERT 0 1"
        return await execute(sql, *args, **kwargs)

    db.conn.execute.side_effect = _execute
    spool = make_spool(tmp_path)
    recent = sc(1, time=datetime.now(UTC))
    await spool.append([LIFECYCLE, RENAME, recent])
    exporter = TimescaleExporter(db.pool, flush_interval=0.01, spool=spool)
    await exporter.start()
    await wait_for(lambda: spool.pending_records == 0)
    assert await exporter.stop() == []

    assert calls == [INSERT_LIFECYCLE_SQL, INSERT_RENAMES_SQL]
    assert list(db.rows) == [("sensor.temp", recent.time)]
    assert exporter.stats.total_replayed == 3
    assert db.refreshes == []


@pytest.mark.parametrize("item", [LIFECYCLE, RENAME])
async def test_cap_keeps_markers_and_renames(
    tmp_path: Path, item: LifecycleEvent | EntityRename
) -> None:
    """A lost stop marker would look like a crash; a lost rename cuts off history."""
    line_size = len(encode_item(sc(1)))
    spool = make_spool(tmp_path, max_bytes=line_size * 6)
    await spool.append([item, sc(0)])
    for i in range(1, 30):
        assert await spool.append([sc(i)]) == 1
    assert await spool.append([item, *(sc(i) for i in range(30, 45))]) == 16
    items = []
    while segment := await spool.oldest_segment():
        items += await spool.read_segment(segment)
        await spool.delete_segment(segment)
    assert items.count(item) == 2
    assert len(items) + spool.dropped_records == 47
    assert not spool.lost_records


@pytest.mark.parametrize(("tail", "lost"), [(b"garbage\n", True), (b'{"k":"s","t', False)])
async def test_lost_records(tmp_path: Path, tail: bytes, lost: bool) -> None:
    """A line cut short by a crash isn't something that was saved and then lost."""
    await make_spool(tmp_path).append([sc(1)])
    [path] = tmp_path.glob("seg-*.jsonl")  # noqa: ASYNC240
    with path.open("ab") as f:
        f.write(tail)
    spool = make_spool(tmp_path)
    await spool.load()
    assert len(await spool.read_segment(await spool.oldest_segment())) == 1
    assert spool.corrupt_records == 1
    assert spool.lost_records is lost


def test_refresh_pieces_cover_at_least_a_day() -> None:
    """A remainder of a few hours would be rejected for the daily aggregates."""
    lo = datetime(2026, 1, 1, tzinfo=UTC)
    hi = lo + timedelta(days=60, hours=5)
    middle = lo + timedelta(days=30)
    assert refresh_pieces(lo, hi) == [(lo, middle), (middle, hi)]
    hi = lo + timedelta(days=31)
    assert refresh_pieces(lo, hi) == [(lo, middle), (middle, hi)]


async def test_refresh_of_less_than_a_day_is_left_to_the_policies() -> None:
    conn = MagicMock()
    conn.execute = AsyncMock()
    now = datetime.now(UTC)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    await refresh_aggregates(conn, today, now)
    conn.execute.assert_not_awaited()
