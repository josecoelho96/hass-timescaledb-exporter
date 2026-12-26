"""Tests for the TimescaleDB buffered writer (WP2)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from fractions import Fraction
import json
import logging
import math
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest

from custom_components.timescaledb_exporter.const import Origin, WriterState
from custom_components.timescaledb_exporter.db import serialize as serialize_module, writer
from custom_components.timescaledb_exporter.db.serialize import (
    json_dumps,
    sanitize_text,
    serialize_attributes,
)
from custom_components.timescaledb_exporter.db.sql import (
    DELETE_DUPLICATE_DIFF_RENAMES_SQL,
    INSERT_DEAD_LETTER_SQL,
    INSERT_LIFECYCLE_SQL,
    INSERT_RENAMES_SQL,
    UPSERT_METADATA_SQL,
    WRITE_STATES_SQL,
)
from custom_components.timescaledb_exporter.db.writer import (
    EntityRename,
    LifecycleEvent,
    StateChange,
    TimescaleExporter,
    backoff_delay,
    parse_state_numeric,
)

BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


# ── Helpers ──────────────────────────────────────────────────────────────────


def make_sc(
    entity_id: str = "sensor.temperature",
    state: str | None = "22.5",
    *,
    seq: int = 0,
    attributes: dict[str, Any] | None = None,
    **kwargs: Any,
) -> StateChange:
    """Create a StateChange; ``seq`` gives each one a distinct timestamp."""
    return StateChange(
        time=kwargs.pop("time", BASE_TIME + timedelta(seconds=seq)),
        entity_id=entity_id,
        state=state,
        state_numeric=kwargs.pop("state_numeric", parse_state_numeric(state)),
        attributes=attributes if attributes is not None else {"unit_of_measurement": "°C"},
        context_id=kwargs.pop("context_id", "ctx"),
        **kwargs,
    )


class FakeDB:
    """A mock pool whose connection records statements by kind.

    ``write_handler(entity_ids)`` decides the outcome of each WRITE_STATES_SQL
    call: return the number of inserted rows, or raise.
    """

    def __init__(self) -> None:
        self.writes: list[tuple[Any, ...]] = []
        self.dead_letters: list[tuple[Any, ...]] = []
        self.metadata: list[tuple[Any, ...]] = []
        self.lifecycle: list[tuple[Any, ...]] = []
        self.renames: list[tuple[Any, ...]] = []
        self.rename_error: Exception | None = None
        self.write_handler: Callable[[list[str]], int] = len
        self.metadata_error: Exception | None = None

        self.conn = AsyncMock()
        self.conn.execute = AsyncMock(side_effect=self._execute)
        ctx = AsyncMock()
        ctx.__aenter__ = AsyncMock(return_value=self.conn)
        ctx.__aexit__ = AsyncMock(return_value=False)
        self.pool = MagicMock()
        self.pool.acquire.return_value = ctx

    async def _execute(self, sql: str, *args: Any, **kwargs: Any) -> str:
        if sql == WRITE_STATES_SQL:
            self.writes.append(args)
            return f"INSERT 0 {self.write_handler(list(args[1]))}"
        if sql == INSERT_DEAD_LETTER_SQL:
            self.dead_letters.append(args)
            return "INSERT 0 1"
        if sql == INSERT_LIFECYCLE_SQL:
            self.lifecycle.append(args)
            return f"INSERT 0 {len(args[0])}"
        if sql == DELETE_DUPLICATE_DIFF_RENAMES_SQL:
            return "DELETE 0"
        if sql == INSERT_RENAMES_SQL:
            if self.rename_error:
                raise self.rename_error
            self.renames.append(args)
            return f"INSERT 0 {len(args[0])}"
        if sql == UPSERT_METADATA_SQL:
            if self.metadata_error:
                raise self.metadata_error
            self.metadata.append(args)
            return f"INSERT 0 {len(args[0])}"
        raise AssertionError(f"unexpected SQL: {sql}")

    @property
    def written_entity_ids(self) -> list[str]:
        return [e for args in self.writes for e in args[1]]


@pytest.fixture
def db() -> FakeDB:
    return FakeDB()


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retry immediately instead of sleeping for real."""
    monkeypatch.setattr(writer, "backoff_delay", lambda attempt: 0)


# ── parse_state_numeric ──────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("42", 42.0),
        ("22.5", 22.5),
        ("-3.14", -3.14),
        ("0", 0.0),
        ("on", None),
        ("home", None),
        ("unavailable", None),
        ("unknown", None),
        ("none", None),
        ("", None),
        (None, None),
        ("nan", None),
        ("NaN", None),
        ("inf", None),
        ("-inf", None),
        ("Infinity", None),
        ("1e400", None),  # overflows to inf
    ],
)
def test_parse_state_numeric(state: str | None, expected: float | None) -> None:
    assert parse_state_numeric(state) == expected


def test_backoff_delay_is_capped_and_jittered() -> None:
    for attempt, base in ((1, 1), (2, 2), (4, 8), (7, 60), (50, 60)):
        for _ in range(20):
            assert base * 0.8 <= backoff_delay(attempt) <= base * 1.2


# ── Sanitization and serialization ───────────────────────────────────────────


class TestSerialize:
    def test_sanitize_text(self) -> None:
        assert sanitize_text("a\x00b\x00") == "ab"
        assert sanitize_text("plain") == "plain"
        assert sanitize_text(None) is None

    def test_none_stays_none(self) -> None:
        assert serialize_attributes(None) is None

    def test_non_finite_floats_become_null(self) -> None:
        out = json.loads(
            serialize_attributes(
                {"a": math.nan, "b": math.inf, "c": -math.inf, "d": [1.5, math.nan], "e": 2.5}
            )
        )
        assert out == {"a": None, "b": None, "c": None, "d": [1.5, None], "e": 2.5}

    def test_nul_removed_from_keys_and_values(self) -> None:
        out = serialize_attributes({"k\x00ey": "va\x00lue", "nested": {"x\x00": ["a\x00"]}})
        assert "\\u0000" not in out
        assert "\x00" not in out
        assert json.loads(out) == {"key": "value", "nested": {"x": ["a"]}}

    def test_dates_sets_and_unknown_types(self) -> None:
        class Thing:
            def __str__(self) -> str:
                return "thing\x00"

        dt = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
        out = json.loads(
            serialize_attributes(
                {"dt": dt, "d": date(2026, 1, 2), "s": {3, 1, 2}, "mixed": {1, "a"}, "t": Thing()}
            )
        )
        assert out["dt"] == dt.isoformat()
        assert out["d"] == "2026-01-02"
        assert out["s"] == [1, 2, 3]
        assert sorted(map(str, out["mixed"])) == ["1", "a"]
        assert out["t"] == "thing"

    def test_non_string_keys(self) -> None:
        assert json.loads(serialize_attributes({1: "a", None: "b"})) == {"1": "a", "null": "b"}

    def test_stdlib_fallback_matches_orjson(self, monkeypatch: pytest.MonkeyPatch) -> None:
        attrs = {
            "b": 1,
            "a": [math.nan, "x\x00"],
            "dt": datetime(2026, 1, 1, tzinfo=UTC),
            "s": {2, 1},
        }
        with_orjson = json.loads(serialize_attributes(attrs))
        monkeypatch.setattr(serialize_module, "orjson", None)
        assert json.loads(serialize_attributes(attrs)) == with_orjson

    def test_numeric_subclasses_stay_numbers(self) -> None:
        class MyFloat(float):
            pass

        out = json.loads(
            serialize_attributes({"f": MyFloat(1.5), "nan": MyFloat("nan"), "frac": Fraction(1, 4)})
        )
        assert out == {"f": 1.5, "nan": None, "frac": 0.25}

    def test_numpy_scalars_stay_numbers(self) -> None:
        np = pytest.importorskip("numpy")
        out = json.loads(
            serialize_attributes(
                {"f64": np.float64(1.5), "i64": np.int64(3), "f32": np.float32(np.inf)}
            )
        )
        assert out == {"f64": 1.5, "i64": 3, "f32": None}

    def test_huge_int_falls_back_to_stdlib(self) -> None:
        assert json.loads(json_dumps({"n": 2**70})) == {"n": 2**70}


# ── Queue ────────────────────────────────────────────────────────────────────


class TestQueue:
    def test_enqueue_and_watermark(self) -> None:
        exporter = TimescaleExporter(pool=None)
        for i in range(3):
            assert exporter.enqueue(make_sc(seq=i)) is True
        assert exporter.queue_size == 3
        assert exporter.stats.queue_high_watermark == 3

    def test_full_queue_drops_the_oldest(self) -> None:
        exporter = TimescaleExporter(pool=None, max_queue_size=2)
        assert exporter.enqueue(make_sc(seq=0))
        assert exporter.enqueue(make_sc(seq=1))
        assert exporter.enqueue(make_sc(seq=2))
        assert exporter.stats.total_dropped == 1
        assert [i.time for i in exporter._queue] == [
            BASE_TIME + timedelta(seconds=1),
            BASE_TIME + timedelta(seconds=2),
        ]

    def test_full_queue_keeps_renames(self) -> None:
        exporter = TimescaleExporter(pool=None, max_queue_size=2)
        rename = EntityRename(BASE_TIME, "sensor.a", "sensor.b", None, None, "event")
        exporter.enqueue(rename)
        for i in range(3):
            assert exporter.enqueue(make_sc(seq=i))
        assert exporter._queue[0] is rename
        assert exporter._queue[1].time == BASE_TIME + timedelta(seconds=2)

        exporter.enqueue(rename)  # with nothing else to drop, the size limit still holds
        exporter.enqueue(make_sc(seq=3))
        assert exporter.queue_size == 2

    def test_full_queue_keeps_the_batch_being_written(self) -> None:
        exporter = TimescaleExporter(pool=None, max_queue_size=3)
        items = [make_sc(seq=i) for i in range(3)]
        for item in items:
            exporter.enqueue(item)
        exporter._pending = items[:1]  # the head is being written
        assert exporter.enqueue(make_sc(seq=3))
        assert exporter._queue[0] is items[0]
        assert items[1] not in exporter._queue

    def test_full_queue_of_pending_rows_drops_the_new_item(self) -> None:
        exporter = TimescaleExporter(pool=None, max_queue_size=2)
        items = [make_sc(seq=i) for i in range(2)]
        for item in items:
            exporter.enqueue(item)
        exporter._pending = list(items)
        assert exporter.enqueue(make_sc(seq=2)) is False
        assert list(exporter._queue) == items
        assert exporter.stats.total_dropped == 1

    def test_warnings_are_not_repeated(self, caplog: pytest.LogCaptureFixture) -> None:
        exporter = TimescaleExporter(pool=None, max_queue_size=10)
        with caplog.at_level(logging.WARNING):
            for i in range(30):
                exporter.enqueue(make_sc(seq=i))
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 2  # one "80% full", one "queue full"
        assert exporter.stats.total_dropped == 20

    def test_reaching_batch_size_wakes_the_loop(self) -> None:
        exporter = TimescaleExporter(pool=None, batch_size=3)
        exporter.enqueue(make_sc(seq=0))
        exporter.enqueue(make_sc(seq=1))
        assert not exporter._wake.is_set()
        exporter.enqueue(make_sc(seq=2))
        assert exporter._wake.is_set()


# ── Write path ───────────────────────────────────────────────────────────────


class TestWrite:
    async def test_starting_without_pool_does_not_write(self) -> None:
        exporter = TimescaleExporter(pool=None)
        assert exporter.state == WriterState.STARTING
        exporter.enqueue(make_sc())
        await exporter.flush()
        assert exporter.queue_size == 1

    async def test_set_pool_connects(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=None)
        exporter.enqueue(make_sc())
        exporter.set_pool(db.pool)
        assert exporter.state == WriterState.CONNECTED
        assert exporter.is_healthy
        await exporter.flush()
        assert exporter.queue_size == 0
        assert len(db.writes) == 1

    async def test_write_arguments(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(
            make_sc(
                "sensor.a\x00b",
                "on\x00",
                attributes={"friendly_name": "A", "bad": math.nan},
                context_id="c\x00tx",
                context_user_id="us\x00er",
                context_parent_id="par\x00ent",
                is_state_change=True,
            )
        )
        exporter.enqueue(
            make_sc("sensor.n", "5", seq=1, state_numeric=math.inf, attributes={}, context_id=None)
        )
        exporter.enqueue(
            StateChange(
                time=BASE_TIME + timedelta(seconds=2),
                entity_id="sensor.none",
                state=None,
                state_numeric=None,
                attributes=None,
                context_id=None,
                origin=Origin.SNAPSHOT,
            )
        )
        await exporter.flush()

        assert len(db.writes) == 1
        times, entity_ids, states, numerics, attrs, ctx_ids, changes, origins, *ctx = db.writes[0]
        assert times == [BASE_TIME + timedelta(seconds=i) for i in range(3)]
        assert entity_ids == ["sensor.ab", "sensor.n", "sensor.none"]
        assert states == ["on", "5", None]
        assert numerics == [None, None, None]  # inf is not finite
        assert json.loads(attrs[0]) == {"friendly_name": "A", "bad": None}
        assert attrs[1] == "{}"
        assert attrs[2] is None
        assert ctx_ids == ["ctx", None, None]
        assert ctx == [["user", None, None], ["parent", None, None]]
        assert changes == [True, None, None]
        assert origins == ["live", "live", "snapshot"]

    async def test_batch_size_is_rows_per_statement(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool, batch_size=500)
        for i in range(1200):
            exporter.enqueue(make_sc(seq=i))
        await exporter.flush()
        assert [len(args[0]) for args in db.writes] == [500, 500, 200]
        assert exporter.stats.total_writes == 1200
        assert exporter.queue_size == 0

    async def test_duplicates_are_counted(self, db: FakeDB) -> None:
        db.write_handler = lambda ids: len(ids) - 1
        exporter = TimescaleExporter(pool=db.pool)
        for i in range(3):
            exporter.enqueue(make_sc(seq=i))
        await exporter.flush()
        assert exporter.stats.total_writes == 2
        assert exporter.stats.total_duplicates == 1

    async def test_flush_loop_wakes_early_on_full_batch(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool, batch_size=5, flush_interval=60)
        await exporter.start()
        try:
            for i in range(5):
                exporter.enqueue(make_sc(seq=i))
            for _ in range(50):
                if db.writes:
                    break
                await asyncio.sleep(0.01)
            assert len(db.writes) == 1
        finally:
            await exporter.stop()

    async def test_flush_loop_writes_every_interval(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool, batch_size=500, flush_interval=0.05)
        await exporter.start()
        try:
            exporter.enqueue(make_sc())
            await asyncio.sleep(0.2)
            assert exporter.stats.total_writes == 1
        finally:
            await exporter.stop()

    async def test_set_batching_applies_while_running(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool, batch_size=500, flush_interval=60)
        await exporter.start()
        try:
            await asyncio.sleep(0.01)  # the loop is now waiting for 60 s
            exporter.set_batching(500, 0.05)
            await asyncio.sleep(0.01)  # let the wake-up itself pass
            exporter.enqueue(make_sc())
            await asyncio.sleep(0.2)
            assert exporter.stats.total_writes == 1

            exporter.set_batching(2, 60)
            await asyncio.sleep(0.1)
            db.writes.clear()
            for i in range(1, 5):
                exporter.enqueue(make_sc(seq=i))
            await asyncio.sleep(0.1)
            assert len(db.writes) == 2  # two full batches, without waiting
        finally:
            await exporter.stop()

    async def test_stop_writes_what_is_left(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool, flush_interval=60)
        await exporter.start()
        for i in range(3):
            exporter.enqueue(make_sc(seq=i))
        assert await exporter.stop() == []
        assert exporter.stats.total_writes == 3


# ── Retry policy and state ───────────────────────────────────────────────────


class TestRetry:
    async def test_transient_errors_retry_until_success(self, db: FakeDB) -> None:
        failures = [OSError("refused"), asyncpg.TooManyConnectionsError(), TimeoutError()]

        def handler(ids: list[str]) -> int:
            if failures:
                raise failures.pop(0)
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc())
        await exporter.flush()

        assert len(db.writes) == 4
        assert exporter.stats.total_writes == 1
        assert exporter.stats.total_retries == 3
        assert exporter.stats.total_errors == 3
        assert exporter.queue_size == 0
        assert exporter.state == WriterState.CONNECTED

    async def test_state_transitions(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool)
        seen: list[WriterState] = []
        calls = 0

        def handler(ids: list[str]) -> int:
            nonlocal calls
            calls += 1
            seen.append(exporter.state)
            if calls == 3:
                # Pretend the failures started more than 60 s ago.
                exporter._failing_since -= writer.DISCONNECTED_AFTER + 1
            if calls <= 3:
                raise asyncpg.PostgresConnectionError("down")
            return len(ids)

        db.write_handler = handler
        exporter.enqueue(make_sc())
        await exporter.flush()

        assert seen == [
            WriterState.CONNECTED,
            WriterState.RETRYING,
            WriterState.RETRYING,
            WriterState.DISCONNECTED,
        ]
        assert exporter.state == WriterState.CONNECTED
        assert exporter.is_healthy
        assert exporter._attempt == 0

    async def test_batch_stays_queued_while_retrying(self, db: FakeDB) -> None:
        release = asyncio.Event()
        failed_three_times = asyncio.Event()
        attempts = 0

        def handler(ids: list[str]) -> int:
            nonlocal attempts
            attempts += 1
            if attempts >= 3:
                failed_three_times.set()
            if not release.is_set():
                raise OSError("down")
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc(seq=0))
        task = asyncio.create_task(exporter.flush())
        await asyncio.wait_for(failed_three_times.wait(), timeout=2)
        assert exporter.queue_size == 1
        assert exporter.state == WriterState.RETRYING
        assert not exporter.is_healthy
        exporter.enqueue(make_sc(seq=1))  # new events keep queueing meanwhile
        release.set()
        await task
        assert exporter.queue_size == 0
        assert exporter.stats.total_writes == 2

    async def test_unexpected_error_logs_traceback_once(
        self, db: FakeDB, caplog: pytest.LogCaptureFixture
    ) -> None:
        failures = 5

        def handler(ids: list[str]) -> int:
            nonlocal failures
            if failures:
                failures -= 1
                raise RuntimeError("boom")
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc())
        with caplog.at_level(logging.DEBUG, logger=writer.__name__):
            await exporter.flush()
        assert sum(1 for r in caplog.records if r.exc_info) == 1
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        # first failure, CONNECTED -> RETRYING, RETRYING -> CONNECTED, recovered
        assert len(warnings) == 4
        assert exporter.stats.total_writes == 1

    async def test_undefined_table_requests_remigrate(self, db: FakeDB) -> None:
        callback = MagicMock()
        failures = [asyncpg.UndefinedTableError("missing")]

        def handler(ids: list[str]) -> int:
            if failures:
                raise failures.pop()
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool, on_undefined_table=callback)
        exporter.enqueue(make_sc())
        await exporter.flush()
        callback.assert_called_once()
        assert exporter.stats.total_writes == 1

    async def test_withdrawn_pool_stops_retrying(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool)
        calls = 0

        def handler(ids: list[str]) -> int:
            nonlocal calls
            calls += 1
            if calls == 2:
                exporter.set_pool(None)
            raise OSError("down")

        db.write_handler = handler
        exporter.enqueue(make_sc())
        await asyncio.wait_for(exporter.flush(), timeout=2)
        assert calls == 2
        assert exporter.state == WriterState.STARTING
        assert exporter.queue_size == 1  # still queued, not dropped

    async def test_timed_out_batch_is_halved(self, db: FakeDB) -> None:
        def handler(ids: list[str]) -> int:
            if len(ids) > 2:
                raise TimeoutError
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool, batch_size=8)
        for i in range(8):
            exporter.enqueue(make_sc(f"sensor.s{i}", seq=i))
        await asyncio.wait_for(exporter.flush(), timeout=2)
        assert exporter.stats.total_writes == 8
        assert exporter.queue_size == 0
        assert [len(args[1]) for args in db.writes][:3] == [8, 4, 2]

    async def test_drain_during_retry_keeps_new_rows(
        self, db: FakeDB, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(writer, "backoff_delay", lambda attempt: 0.2)
        failed = asyncio.Event()

        def handler(ids: list[str]) -> int:
            if not failed.is_set():
                failed.set()
                raise OSError("down")
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool)
        first = make_sc("sensor.first")
        exporter.enqueue(first)
        task = asyncio.create_task(exporter.flush())
        await asyncio.wait_for(failed.wait(), timeout=2)

        # The flush holds the lock in its backoff sleep, so drain times out.
        assert await exporter.drain(0.05) == [first]
        new = [make_sc(f"sensor.new{i}", seq=i + 1) for i in range(3)]
        for item in new:
            exporter.enqueue(item)
        await asyncio.wait_for(task, timeout=2)

        assert exporter.queue_size == 0
        # db.writes also records the failed first attempt (sensor.first).
        assert db.written_entity_ids == ["sensor.first"] + [r.entity_id for r in new]
        assert exporter.stats.total_writes == 3


# ── Poison isolation ─────────────────────────────────────────────────────────


class TestPoisonIsolation:
    async def test_one_bad_row_in_500(self, db: FakeDB) -> None:
        bad = "sensor.bad"

        def handler(ids: list[str]) -> int:
            if bad in ids:
                raise asyncpg.CharacterNotInRepertoireError("bad")
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool, batch_size=500)
        for i in range(500):
            exporter.enqueue(make_sc(bad if i == 137 else f"sensor.s{i}", seq=i))
        await exporter.flush()

        assert exporter.stats.total_writes == 499
        assert exporter.stats.total_dead_lettered == 1
        assert exporter.queue_size == 0
        # 1 failed full write + 2 writes per bisection level (log2(500) ~ 9 levels)
        assert len(db.writes) == 19
        assert len(db.dead_letters) == 1
        entity_id, event_time, payload, error = db.dead_letters[0]
        assert entity_id == bad
        assert event_time == BASE_TIME + timedelta(seconds=137)
        assert json.loads(payload)["entity_id"] == bad
        assert "CharacterNotInRepertoireError" in error
        assert exporter.state == WriterState.CONNECTED

    async def test_client_side_data_error_is_permanent(self, db: FakeDB) -> None:
        def handler(ids: list[str]) -> int:
            if "sensor.bad" in ids:
                raise asyncpg.exceptions._base.DataError("invalid input for query argument")
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc("sensor.bad"))
        exporter.enqueue(make_sc("sensor.good", seq=1))
        await exporter.flush()
        assert exporter.stats.total_dead_lettered == 1
        assert exporter.stats.total_writes == 1

    async def test_unserializable_attributes_are_dead_lettered(self, db: FakeDB) -> None:
        loop: dict[str, Any] = {}
        loop["self"] = loop  # circular reference
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc("sensor.loop", attributes=loop))
        exporter.enqueue(make_sc("sensor.ok", seq=1))
        await exporter.flush()
        assert exporter.stats.total_dead_lettered == 1
        assert db.dead_letters[0][0] == "sensor.loop"
        assert db.written_entity_ids[-1] == "sensor.ok"

    async def test_transient_error_during_isolation_does_not_dead_letter_twice(
        self, db: FakeDB
    ) -> None:
        outcomes: list[Exception | None] = [
            asyncpg.DataError("x"),  # [g0, bad, g2, g3]
            asyncpg.DataError("x"),  # [g0, bad]
            None,  # [g0]
            asyncpg.DataError("x"),  # [bad] -> dead letter
            OSError("connection lost"),  # [g2, g3] -> retry the batch
            None,  # retry: [g0, g2, g3]
        ]

        def handler(ids: list[str]) -> int:
            outcome = outcomes.pop(0)
            if outcome:
                raise outcome
            return len(ids)

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool)
        for i, name in enumerate(("sensor.g0", "sensor.bad", "sensor.g2", "sensor.g3")):
            exporter.enqueue(make_sc(name, seq=i))
        await exporter.flush()

        assert len(db.dead_letters) == 1
        assert list(db.writes[-1][1]) == ["sensor.g0", "sensor.g2", "sensor.g3"]
        assert exporter.queue_size == 0
        assert outcomes == []


# ── drain() ──────────────────────────────────────────────────────────────────


class TestDrain:
    async def test_drain_returns_leftovers_on_timeout(
        self, db: FakeDB, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(writer, "backoff_delay", lambda attempt: 0.05)

        def handler(ids: list[str]) -> int:
            raise OSError("down")

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool)
        items = [make_sc(seq=i) for i in range(5)]
        for item in items:
            exporter.enqueue(item)

        leftover = await asyncio.wait_for(exporter.drain(0.3), timeout=2)
        assert leftover == items
        assert exporter.queue_size == 0
        assert exporter.stats.total_dropped == 0

    async def test_drain_cuts_a_hanging_write(self, db: FakeDB) -> None:
        async def hang(sql: str, *args: Any, **kwargs: Any) -> str:
            await asyncio.sleep(10)
            return "INSERT 0 0"

        db.conn.execute.side_effect = hang
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc())
        leftover = await asyncio.wait_for(exporter.drain(0.2), timeout=2)
        assert len(leftover) == 1

    async def test_drain_writes_what_it_can(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool, batch_size=2)
        for i in range(5):
            exporter.enqueue(make_sc(seq=i))
        assert await exporter.drain(5) == []
        assert exporter.stats.total_writes == 5

    async def test_drain_without_pool_returns_everything(self) -> None:
        exporter = TimescaleExporter(pool=None)
        exporter.enqueue(make_sc())
        assert len(await exporter.drain(1)) == 1

    async def test_stop_returns_leftovers(self, db: FakeDB) -> None:
        def handler(ids: list[str]) -> int:
            raise OSError("down")

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool, flush_interval=60)
        await exporter.start()
        exporter.enqueue(make_sc())
        leftover = await exporter.stop(drain_timeout=0.1)
        assert len(leftover) == 1


# ── Metadata ─────────────────────────────────────────────────────────────────


def _meta_attrs(unit: str = "°C") -> dict[str, Any]:
    return {"friendly_name": "Temp", "unit_of_measurement": unit, "device_class": "temperature"}


class TestMetadata:
    async def test_one_statement_per_flush(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc("sensor.a", "1", attributes=_meta_attrs()))
        exporter.enqueue(make_sc("sensor.a", "2", seq=1, attributes=_meta_attrs("K")))
        exporter.enqueue(make_sc("binary_sensor.b", "on", seq=2, attributes={}))
        exporter.enqueue(make_sc("sensor.c", "unavailable", seq=3, attributes={}))
        await exporter.flush()

        assert len(db.metadata) == 1
        entity_ids, domains, names, units, classes, numeric = db.metadata[0]
        # Sorted, like the registry sync; unavailable skipped
        assert entity_ids == ["binary_sensor.b", "sensor.a"]
        assert domains == ["binary_sensor", "sensor"]
        assert names == [None, "Temp"]
        assert units == [None, "K"]  # the latest row wins
        assert classes == [None, "temperature"]
        assert numeric == [False, True]

    async def test_cache_throttles_writes(self, db: FakeDB) -> None:
        exporter = TimescaleExporter(pool=db.pool)

        async def write(seq: int, unit: str = "°C") -> None:
            exporter.enqueue(make_sc("sensor.a", "1", seq=seq, attributes=_meta_attrs(unit)))
            await exporter.flush()

        await write(0)
        await write(1)
        await write(2)
        assert len(db.metadata) == 1  # unchanged: skipped

        await write(3, unit="K")
        assert len(db.metadata) == 2  # changed: written

        exporter._metadata_written_at["sensor.a"] -= writer.METADATA_REFRESH_INTERVAL + 1
        await write(4, unit="K")
        assert len(db.metadata) == 3  # unchanged but stale: written

    async def test_failure_does_not_affect_states(self, db: FakeDB) -> None:
        db.metadata_error = asyncpg.PostgresConnectionError("down")
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc())
        await exporter.flush()
        assert exporter.stats.total_writes == 1
        assert exporter.stats.total_errors == 0
        assert exporter.state == WriterState.CONNECTED
        assert "sensor.temperature" not in exporter._metadata_cache  # retried next time

    async def test_skipped_for_dead_lettered_rows(self, db: FakeDB) -> None:
        def handler(ids: list[str]) -> int:
            raise asyncpg.DataError("bad")

        db.write_handler = handler
        exporter = TimescaleExporter(pool=db.pool)
        exporter.enqueue(make_sc())
        await exporter.flush()
        assert exporter.stats.total_dead_lettered == 1
        assert db.metadata == []


# ── Lifecycle and rename items (shared by WP6 and WP7) ───────────────────────


async def test_mixed_batch_uses_one_statement_per_type(db: FakeDB) -> None:
    exporter = TimescaleExporter(db.pool)
    exporter.enqueue(make_sc())
    exporter.enqueue(LifecycleEvent(BASE_TIME, "ha_stop", "2026.12.1", {"n": 1}))
    exporter.enqueue(EntityRename(BASE_TIME, "sensor.a", "sensor.b", "uid", "mqtt", "event"))
    await exporter.flush()

    assert db.written_entity_ids == ["sensor.temperature"]
    assert db.lifecycle == [([BASE_TIME], ["ha_stop"], ["2026.12.1"], ['{"n":1}'])]
    assert db.renames == [([BASE_TIME], ["sensor.a"], ["sensor.b"], ["uid"], ["mqtt"], ["event"])]
    assert exporter.queue_size == 0
    assert exporter.stats.total_writes == 1  # rows of ha_states only
    assert len(db.metadata) == 1


async def test_bad_rename_is_dead_lettered_alone(db: FakeDB) -> None:
    db.rename_error = asyncpg.DataError("bad")
    exporter = TimescaleExporter(db.pool)
    exporter.enqueue(EntityRename(BASE_TIME, "sensor.a", "sensor.b", None, None, "event"))
    exporter.enqueue(make_sc())
    await exporter.flush()

    assert db.written_entity_ids == ["sensor.temperature"]
    assert [args[0] for args in db.dead_letters] == ["sensor.a"]
    assert json.loads(db.dead_letters[0][2])["new"] == "sensor.b"


async def test_full_queue_drops_items_without_entity_id(db: FakeDB) -> None:
    exporter = TimescaleExporter(None, max_queue_size=1)
    exporter.enqueue(LifecycleEvent(BASE_TIME, "ha_stop"))
    assert exporter.enqueue(make_sc())
    assert exporter.stats.total_dropped == 1


async def test_db_outage_marker_after_reconnecting(db: FakeDB) -> None:
    """WP6: going from DISCONNECTED back to CONNECTED queues one db_outage marker."""
    exporter = TimescaleExporter(pool=db.pool)
    calls = 0

    def handler(ids: list[str]) -> int:
        nonlocal calls
        calls += 1
        if calls == 2:
            exporter._failing_since -= writer.DISCONNECTED_AFTER + 1
        if calls == 3:
            assert exporter.state == WriterState.DISCONNECTED
            exporter.stats.total_spooled += 7  # spooled during the outage
        if calls <= 3:
            raise asyncpg.PostgresConnectionError("down")
        return len(ids)

    exporter.stats.total_spooled = 5  # from an earlier outage
    db.write_handler = handler
    exporter.enqueue(make_sc())
    before = datetime.now(UTC)
    await exporter.flush()
    after = datetime.now(UTC)

    assert len(db.lifecycle) == 1
    times, events, versions, details = db.lifecycle[0]
    assert events == ["db_outage"]
    assert versions[0]
    detail = json.loads(details[0])
    assert set(detail) == {"from", "to", "spooled"}
    assert detail["spooled"] == 7
    start, end = (datetime.fromisoformat(detail[k]) for k in ("from", "to"))
    assert before <= start <= end <= after
    assert times == [end]

    exporter.enqueue(make_sc(seq=1))
    await exporter.flush()
    assert len(db.lifecycle) == 1


async def test_no_db_outage_marker_for_a_short_failure(db: FakeDB) -> None:
    failures = [OSError("refused")]

    def handler(ids: list[str]) -> int:
        if failures:
            raise failures.pop()
        return len(ids)

    db.write_handler = handler
    exporter = TimescaleExporter(pool=db.pool)
    exporter.enqueue(make_sc())
    await exporter.flush()
    assert exporter.stats.total_retries == 1
    assert db.lifecycle == []


async def test_snapshot_rows_do_not_replace_live_metadata(db: FakeDB) -> None:
    """A startup snapshot is written late: its attributes may be out of date."""
    exporter = TimescaleExporter(pool=db.pool)
    exporter.enqueue(make_sc("sensor.a", attributes={"friendly_name": "New"}))
    await exporter.flush()
    for entity_id in ("sensor.a", "sensor.b"):
        exporter.enqueue(
            make_sc(entity_id, attributes={"friendly_name": "Old"}, origin=Origin.SNAPSHOT)
        )
    await exporter.flush()
    assert [(args[0], args[2]) for args in db.metadata] == [
        (["sensor.a"], ["New"]),
        (["sensor.b"], ["Old"]),
    ]


async def test_outage_still_going_on_at_stop_is_recorded(db: FakeDB) -> None:
    """The next run can't know when it began, so stop() hands over an open marker."""
    exporter = TimescaleExporter(pool=db.pool)
    exporter._set_state(WriterState.DISCONNECTED)
    since = exporter._outage_since
    exporter.set_pool(None)
    [marker] = await exporter.stop()
    assert marker.event == "db_outage"
    assert marker.detail == {"from": since.isoformat(), "to": None, "spooled": 0}
    assert await exporter.stop() == []


async def test_refresh_stays_within_the_raw_retention(
    db: FakeDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refreshing buckets whose raw data was dropped would empty them."""
    refresh = AsyncMock()
    monkeypatch.setattr(writer, "refresh_aggregates", refresh)
    exporter = TimescaleExporter(pool=db.pool, retention_raw_days=30)
    now = datetime.now(UTC)
    exporter.refresh_from(now - timedelta(days=50))
    await exporter._refresh_task
    begin = refresh.await_args.args[1]
    assert timedelta() <= begin - (now - timedelta(days=30)) <= timedelta(days=1, seconds=5)

    exporter.refresh_from(now - timedelta(days=5))
    await exporter._refresh_task
    assert refresh.await_args.args[1] == now - timedelta(days=5)
