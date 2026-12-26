"""Integration tests for the legacy backfill, drop_legacy_data and housekeeping (WP5)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
import gc
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch
from urllib.parse import urlsplit

import asyncpg
import pytest

from custom_components.timescaledb_exporter.const import (
    CONF_COMPRESSION_AFTER_DAYS,
    CONF_RETENTION_RAW_DAYS,
    ISSUE_LEGACY_DATA_READY_TO_DROP,
    WriterState,
)
from custom_components.timescaledb_exporter.db import backfill as backfill_module
from custom_components.timescaledb_exporter.db.backfill import (
    LegacyBackfill,
    LegacyDropRefused,
    drop_legacy_data,
    read_progress,
)
from custom_components.timescaledb_exporter.db.housekeeping import (
    Housekeeping,
    gc_attributes,
    prune_dead_letter,
)
from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.sql import LEGACY_CAGGS

from .helpers import OUTAGE_POOL, OutageProxy, migrate, pause_policy_jobs
from .test_db_integration import V2_CAGGS, migrate_up_to, past_hour, refresh_cagg

pytestmark = pytest.mark.integration

ENTITIES = ("sensor.temp", "binary_sensor.door", "sensor.power")
DAYS = 3


class Interrupted(Exception):
    """Raised by a test hook to stop the backfill after a window."""


@pytest.fixture
def issues() -> Any:
    with patch("custom_components.timescaledb_exporter.db.backfill.ir") as ir_mock:
        ir_mock.IssueSeverity = MagicMock()
        yield ir_mock


def make_backfill(**options: Any) -> LegacyBackfill:
    entry = SimpleNamespace(options={CONF_RETENTION_RAW_DAYS: 365, **options})
    exporter = SimpleNamespace(state=WriterState.CONNECTED)
    return LegacyBackfill(
        MagicMock(),
        entry,  # type: ignore[arg-type]
        exporter,  # type: ignore[arg-type]
        None,
        retry_delay=0,
        window_pause=0,
        live_poll=0.01,
    )


def legacy_rows(base: datetime) -> list[tuple[Any, ...]]:
    """3 days of v1 rows every 30 minutes, with attribute-only updates and duplicates."""
    rows: list[tuple[Any, ...]] = []
    for step in range(DAYS * 48):
        t = base + timedelta(minutes=30 * step)
        temp = 20 + (step // 4) % 3  # changes every 2 hours
        # Attribute-only updates in between: same state, new "updated" attribute
        rows.append((t, "sensor.temp", str(temp), float(temp), {"unit": "°C", "n": step % 2}, "c"))
        door = "on" if (step // 3) % 2 else "off"
        rows.append((t, "binary_sensor.door", door, None, None, None))
        rows.append((t, "sensor.power", str(step), float(step), {"unit": "W"}, None))
    # v1 has no unique constraint: exact duplicates, including one of a change
    rows.append(rows[0])
    rows.append(rows[3 * 4])  # sensor.temp at step 4: a state change
    return rows


async def seed_legacy(pool: asyncpg.Pool, tmp_path: Path, base: datetime) -> int:
    """Create a v1 database with legacy data, refresh its caggs, then migrate to v2.

    Returns the number of distinct (entity_id, time) legacy rows.
    """
    await migrate_up_to(pool, tmp_path, 7)
    rows = legacy_rows(base)
    async with pool.acquire() as conn:
        await conn.executemany(
            "INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes, "
            "context_id) VALUES ($1, $2, $3, $4, $5, $6)",
            rows,
        )
        await pause_policy_jobs(conn)
        for view in V2_CAGGS:  # pre-V008 names
            await refresh_cagg(
                conn, view, base - timedelta(days=1), base + timedelta(days=DAYS + 1)
            )
    await migrate(MigrationManager(pool))
    async with pool.acquire() as conn:
        await pause_policy_jobs(conn)  # the V008 jobs too
    return len({(r[1], r[0]) for r in rows})


async def legacy_objects(conn: asyncpg.Connection) -> set[str]:
    names = ("ha_states_legacy", *LEGACY_CAGGS)
    return {n for n in names if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", n)}


@pytest.fixture
def base() -> datetime:
    return past_hour(30).replace(hour=0)


async def test_backfill_copies_everything(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    distinct = await seed_legacy(db_pool, tmp_path, base)
    backfill = make_backfill()
    await backfill.run(db_pool)

    assert backfill.backfill_phase == "done"
    assert backfill.backfill_progress == 100.0
    async with db_pool.acquire() as conn:
        progress = await read_progress(conn)
        assert progress is not None
        assert progress.phase == "done"
        assert progress.completed_at is not None
        assert progress.rows_copied == distinct

        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == distinct
        assert await conn.fetchval("SELECT COUNT(DISTINCT origin) FROM ha_states") == 1
        assert await conn.fetchval("SELECT MIN(origin) FROM ha_states") == "backfill"

        # Attributes deduplicated: 3 distinct sets, hashed like live writes
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_state_attributes") == 3
        assert (
            await conn.fetchval(
                "SELECT COUNT(*) FROM ha_state_attributes "
                "WHERE attributes_id <> md5(attributes::text)::uuid"
            )
            == 0
        )
        assert (
            await conn.fetchval(
                "SELECT COUNT(*) FROM ha_states WHERE entity_id = 'binary_sensor.door' "
                "AND attributes_id IS NOT NULL"
            )
            == 0
        )
        last_used = await conn.fetchval(
            "SELECT last_used FROM ha_state_attributes WHERE attributes->>'unit' = 'W'"
        )
        assert last_used == (base + timedelta(days=DAYS) - timedelta(minutes=30)).date()

        # is_state_change matches LAG over the whole (deduplicated) legacy table,
        # across window boundaries too
        mismatches = await conn.fetchval(
            """
            WITH expected AS (
                SELECT entity_id, time,
                       state IS DISTINCT FROM LAG(state) OVER w AS is_change
                FROM (SELECT DISTINCT entity_id, time, state FROM ha_states_legacy) l
                WINDOW w AS (PARTITION BY entity_id ORDER BY time)
            )
            SELECT COUNT(*) FROM ha_states s JOIN expected e USING (entity_id, time)
            WHERE s.is_state_change IS DISTINCT FROM e.is_change
            """
        )
        assert mismatches == 0
        # Attribute-only updates are not state changes
        temp_changes = await conn.fetchval(
            "SELECT COUNT(*) FROM ha_states WHERE entity_id = 'sensor.temp' AND is_state_change"
        )
        assert temp_changes == DAYS * 48 // 4  # first row + one change every 2 hours

        # Aggregates populated over the whole range
        for day in range(DAYS):
            start, end = base + timedelta(days=day), base + timedelta(days=day + 1)
            # ha_states_* aggregate numeric states only (not binary_sensor.door)
            for view, entities in (
                ("ha_states_5min", 2),
                ("ha_states_hourly", 2),
                ("ha_state_changes_hourly", len(ENTITIES)),
            ):
                n = await conn.fetchval(
                    f"SELECT COUNT(DISTINCT entity_id) FROM {view} "
                    "WHERE bucket >= $1 AND bucket < $2",
                    start,
                    end,
                )
                assert n == entities, (view, day)
        daily = await conn.fetchval(
            "SELECT COUNT(*) FROM ha_states_daily WHERE entity_id = 'sensor.power'"
        )
        assert daily == DAYS
        changes = await conn.fetchval(
            "SELECT SUM(state_change_count) FROM ha_state_changes_daily "
            "WHERE entity_id = 'sensor.temp'"
        )
        assert changes == temp_changes

        # Legacy data is kept until drop_legacy_data
        assert await legacy_objects(conn) == {"ha_states_legacy", *LEGACY_CAGGS}

    issue_ids = [c.args[2] for c in issues.async_create_issue.call_args_list]
    assert issue_ids == [ISSUE_LEGACY_DATA_READY_TO_DROP]

    # A finished backfill doesn't run again
    await backfill.run(db_pool)
    assert len(issues.async_create_issue.call_args_list) == 1


async def test_backfill_compresses_chunks_once_they_are_complete(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime
) -> None:
    """Days are copied newest first into 7-day chunks, compressed when all 7 are in."""
    await migrate_up_to(db_pool, tmp_path, 7)
    days = 24  # at least two whole chunks, wherever their boundaries fall
    start = base - timedelta(days=days)
    await db_pool.executemany(
        "INSERT INTO ha_states (time, entity_id, state) VALUES ($1, 'sensor.a', $2)",
        [(start + timedelta(hours=6 * i), str(i)) for i in range(days * 4)],
    )
    await migrate(MigrationManager(db_pool))
    async with db_pool.acquire() as conn:
        await pause_policy_jobs(conn)
    await make_backfill().run(db_pool)

    chunks = await db_pool.fetch(
        "SELECT range_start, range_end, is_compressed FROM timescaledb_information.chunks "
        "WHERE hypertable_name = 'ha_states' ORDER BY range_start"
    )
    assert {c["range_end"] - c["range_start"] for c in chunks} == {timedelta(days=7)}
    # The oldest chunk may start before the data: it's left for the compression policy.
    complete = [c for c in chunks if c["range_start"] >= start]
    assert len(complete) >= 2
    assert all(c["is_compressed"] for c in complete)
    assert await db_pool.fetchval("SELECT COUNT(*) FROM ha_states") == days * 4


async def test_backfill_resumes_after_interruption(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    distinct = await seed_legacy(db_pool, tmp_path, base)
    backfill = make_backfill(**{CONF_COMPRESSION_AFTER_DAYS: 7})

    def interrupt(_progress: Any) -> None:
        raise Interrupted

    backfill.after_window = interrupt
    with pytest.raises(Interrupted):
        await backfill.run_once(db_pool)

    async with db_pool.acquire() as conn:
        progress = await read_progress(conn)
        assert progress is not None and progress.upper_bound is not None
        assert progress.phase == "copy"
        assert progress.copy_done_from == progress.upper_bound - timedelta(days=1)
        first_window = await conn.fetchval("SELECT COUNT(*) FROM ha_states")
        assert progress.rows_copied == first_window
        assert 0 < first_window < distinct
    assert 0 < (backfill.backfill_progress or 0) < 100

    # The advisory lock was released: a new run can take it and resume
    backfill.after_window = None
    await backfill.run_once(db_pool)

    async with db_pool.acquire() as conn:
        progress = await read_progress(conn)
        assert progress is not None
        assert progress.phase == "done"
        assert progress.rows_copied == distinct  # no window copied twice
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == distinct


async def test_backfill_skips_while_another_holds_the_lock(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    await seed_legacy(db_pool, tmp_path, base)
    async with db_pool.acquire() as holder:
        assert await holder.fetchval("SELECT pg_try_advisory_lock(hashtext('ha_backfill'))")
        await make_backfill().run(db_pool)
        await holder.execute("SELECT pg_advisory_unlock(hashtext('ha_backfill'))")
    async with db_pool.acquire() as conn:
        progress = await read_progress(conn)
        assert progress is not None and progress.lower_bound is None


@pytest.fixture
async def loop_errors() -> AsyncIterator[list[dict[str, Any]]]:
    """Collect what Home Assistant would log as "Error doing job"."""
    loop = asyncio.get_running_loop()
    errors: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: errors.append(context))
    yield errors
    loop.set_exception_handler(previous)


async def wait_for_slow_copy(pool: asyncpg.Pool) -> None:
    """Wait until another connection runs the slow copy."""
    async with asyncio.timeout(10):
        while not await pool.fetchval(SLOW_COPY_SQL):  # noqa: ASYNC110 - polling the server
            await asyncio.sleep(0.02)


SLOW_COPY_SQL = (
    "SELECT COUNT(*) FROM pg_stat_activity "
    "WHERE state = 'active' AND query LIKE '%/* slow copy */%' AND pid <> pg_backend_pid()"
)


@pytest.mark.parametrize("cancels", [1, 2])
async def test_stopping_during_a_copy_is_clean(
    db_pool: asyncpg.Pool,
    tmp_path: Path,
    base: datetime,
    issues: Any,
    loop_errors: list[dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    cancels: int,
) -> None:
    """No error is logged, and the server stops the copy and frees the lock (D8)."""
    await seed_legacy(db_pool, tmp_path, base)
    slow = "SELECT /* slow copy */ pg_sleep(30), $1::timestamptz, $2::timestamptz"
    with monkeypatch.context() as patched:
        patched.setattr(backfill_module, "BACKFILL_COPY_WINDOW_SQL", slow)
        task = asyncio.create_task(make_backfill().run(db_pool))
        await wait_for_slow_copy(db_pool)
        for _ in range(cancels):  # Home Assistant can cancel it too, during the rollback
            task.cancel()
            await asyncio.sleep(0)
        with pytest.raises(asyncio.CancelledError):
            await task
    assert not await db_pool.fetchval(SLOW_COPY_SQL)

    # A backfill that starts right away isn't locked out.
    resumed = make_backfill()
    await resumed.run(db_pool)
    assert resumed.backfill_phase == "done"
    gc.collect()  # reports exceptions nobody retrieved
    await asyncio.sleep(0)
    assert loop_errors == []


async def test_losing_the_database_while_stopping_is_clean(
    db_pool: asyncpg.Pool,
    timescaledb_dsn: str,
    issues: Any,
    loop_errors: list[dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The connection drops while the stopped backfill hands it back."""
    url = urlsplit(timescaledb_dsn)
    proxy = OutageProxy(url.hostname or "127.0.0.1", url.port or 5432)
    await proxy.start()
    dsn = url._replace(netloc=f"{url.username}:{url.password}@127.0.0.1:{proxy.port}").geturl()
    pool = await asyncpg.create_pool(dsn, **OUTAGE_POOL)
    # Make the reset that a returned connection gets slow enough to stop in.
    monkeypatch.setattr(asyncpg.Connection, "get_reset_query", lambda self: "SELECT pg_sleep(3)")
    backfill = make_backfill()
    started = asyncio.Event()

    async def nothing_to_do(conn: asyncpg.Connection) -> None:
        started.set()

    monkeypatch.setattr(backfill, "_backfill", nothing_to_do)
    try:
        task = asyncio.create_task(backfill.run(pool))
        await started.wait()
        await asyncio.wait({task}, timeout=0.5)
        task.cancel()
        proxy.cut()
        await asyncio.wait({task}, timeout=5)
        assert task.done()
        del task
        await asyncio.sleep(0.1)
        gc.collect()
        await asyncio.sleep(0)
        assert loop_errors == []
    finally:
        pool.terminate()
        await proxy.close()


async def test_backfill_copies_only_inside_retention(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    await seed_legacy(db_pool, tmp_path, base)
    # Keep 29 days: roughly the newest day and a half of the 30-32 day old data
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 29})
    started = datetime.now(UTC)
    await backfill.run(db_pool)
    async with db_pool.acquire() as conn:
        oldest = await conn.fetchval("SELECT MIN(time) FROM ha_states")
        cutoff = (started - timedelta(days=29)).replace(hour=0, minute=0, second=0, microsecond=0)
        assert oldest == cutoff  # the whole day the retention starts in
        assert await conn.fetchval("SELECT MIN(time) FROM ha_states_legacy") == base


async def aggregates_match_raw_data(conn: asyncpg.Connection, start: datetime) -> bool:
    """Compare each day's numeric row count from ``start`` on, raw against aggregated."""
    raw = await conn.fetch(
        "SELECT time_bucket('1 day', time) AS day, COUNT(*) AS n FROM ha_states "
        "WHERE state_numeric IS NOT NULL AND time >= $1 GROUP BY 1 ORDER BY 1",
        start,
    )
    for view in ("ha_states_5min", "ha_states_hourly", "ha_states_daily"):
        aggregated = await conn.fetch(
            f"SELECT time_bucket('1 day', bucket) AS day, SUM(sample_count)::bigint AS n "
            f"FROM {view} WHERE bucket >= $1 GROUP BY 1 ORDER BY 1",
            start,
        )
        if [tuple(r) for r in raw] != [tuple(r) for r in aggregated]:
            return False
    return bool(raw)


async def test_raising_the_retention_later_copies_the_rest(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    distinct = await seed_legacy(db_pool, tmp_path, base)
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 29})
    await backfill.run(db_pool)
    first = await db_pool.fetchval("SELECT COUNT(*) FROM ha_states")
    assert 0 < first < distinct

    backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 365  # type: ignore[index]
    windows: list[Any] = []
    backfill.after_window = windows.append
    await backfill.run(db_pool)

    async with db_pool.acquire() as conn:
        progress = await read_progress(conn)
        assert progress is not None
        assert (progress.phase, progress.copy_done_from) == ("done", base)
        assert progress.rows_copied == distinct  # nothing copied twice
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == distinct
        assert await aggregates_match_raw_data(conn, base)
        assert await drop_legacy_data(conn, include_aggregates=False) is True
    # Not ready to drop while it copied, then ready again.
    issues.async_delete_issue.assert_any_call(
        backfill._hass, "timescaledb_exporter", ISSUE_LEGACY_DATA_READY_TO_DROP
    )
    assert issues.async_create_issue.call_count == 2
    assert windows

    # Without the legacy data there's nothing left to copy.
    windows.clear()
    backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 0  # type: ignore[index]
    await backfill.run(db_pool)
    assert backfill.backfill_phase == "done" and not windows


async def test_raising_the_retention_during_the_refresh(
    db_pool: asyncpg.Pool,
    tmp_path: Path,
    base: datetime,
    issues: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    distinct = await seed_legacy(db_pool, tmp_path, base)
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 29})
    refresh = backfill_module.refresh_aggregates

    async def raise_retention(*args: Any) -> None:
        await refresh(*args)
        backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 0  # type: ignore[index]

    monkeypatch.setattr(backfill_module, "refresh_aggregates", raise_retention)
    await backfill.run(db_pool)
    async with db_pool.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == distinct
        assert await aggregates_match_raw_data(conn, base)
    assert issues.async_create_issue.call_count == 1


async def test_lowering_then_raising_the_retention(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    """Dropped legacy rows come back; aggregates of dropped live rows are kept."""
    distinct = await seed_legacy(db_pool, tmp_path, base)
    upgrade_day = base + timedelta(days=DAYS - 1)
    # Written after the upgrade: later on the same day, and the day after.
    live = [upgrade_day + timedelta(hours=23, minutes=m) for m in (40, 50)]
    live += [upgrade_day + timedelta(days=1, hours=5), past_hour(2)]
    await db_pool.executemany(
        "INSERT INTO ha_states (time, entity_id, state, state_numeric) "
        "VALUES ($1, 'sensor.live', '1', 1)",
        [(t,) for t in live],
    )
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 0})
    await backfill.run(db_pool)
    async with db_pool.acquire() as conn:
        for view in V2_CAGGS:
            await refresh_cagg(conn, view, upgrade_day, upgrade_day + timedelta(days=2))
        daily = await conn.fetch("SELECT * FROM ha_states_daily ORDER BY bucket, entity_id")
        assert sum(r["sample_count"] for r in daily if r["entity_id"] == "sensor.live") == 3
        kept = "SELECT COUNT(*) FROM ha_states WHERE entity_id = 'sensor.live'"

        # What the retention policy does after lowering the option to 20 days
        for view in ("ha_states", "ha_states_5min"):
            await conn.execute(f"SELECT drop_chunks('{view}', now() - INTERVAL '20 days')")
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == 1  # the recent one
        backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 20  # type: ignore[index]
        await backfill.run(db_pool)
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == 1

        backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 365  # type: ignore[index]
        await backfill.run(db_pool)
        assert backfill.backfill_phase == "done"
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == distinct + 1
        assert await conn.fetchval(kept) == 1  # the others exist nowhere else
        assert daily == await conn.fetch("SELECT * FROM ha_states_daily ORDER BY bucket, entity_id")


async def apply_retention(pool: asyncpg.Pool, days: int) -> None:
    """Drop what the retention policy would."""
    for view in ("ha_states", "ha_states_5min"):
        await pool.execute(f"SELECT drop_chunks('{view}', now() - INTERVAL '{days} days')")


async def test_lowering_then_raising_the_retention_twice(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    distinct = await seed_legacy(db_pool, tmp_path, base)
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 0})
    await backfill.run(db_pool)
    for _ in range(2):
        await apply_retention(db_pool, 20)
        backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 20  # type: ignore[index]
        await backfill.run(db_pool)
        assert await db_pool.fetchval("SELECT COUNT(*) FROM ha_states") == 0
        backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 0  # type: ignore[index]
        await backfill.run(db_pool)
        assert await db_pool.fetchval("SELECT COUNT(*) FROM ha_states") == distinct
        async with db_pool.acquire() as conn:
            assert await aggregates_match_raw_data(conn, base)


async def test_raising_the_retention_when_nothing_was_copied(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    """The oldest chunk is newer than the legacy data, but nothing was dropped."""
    distinct = await seed_legacy(db_pool, tmp_path, base)
    now = past_hour(2)
    await db_pool.execute(
        "INSERT INTO ha_states (time, entity_id, state) VALUES ($1, 'sensor.live', 'a')", now
    )
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 10})
    await backfill.run(db_pool)
    assert await db_pool.fetchval("SELECT COUNT(*) FROM ha_states") == 1

    backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 365  # type: ignore[index]
    await backfill.run(db_pool)
    assert await db_pool.fetchval("SELECT COUNT(*) FROM ha_states") == distinct + 1
    async with db_pool.acquire() as conn:
        assert await aggregates_match_raw_data(conn, base)  # the last legacy day too


@pytest.mark.parametrize(("chunk_days", "compressed"), [(1, False), (1, True), (7, False)])
async def test_rows_dropped_in_the_middle_of_the_copy_come_back(
    db_pool: asyncpg.Pool,
    tmp_path: Path,
    base: datetime,
    issues: Any,
    chunk_days: int,
    compressed: bool,
) -> None:
    """The retention was lowered and raised while the copy was interrupted."""
    distinct = await seed_legacy(db_pool, tmp_path, base)
    await db_pool.execute(
        "SELECT set_chunk_time_interval('ha_states', $1::interval)", timedelta(days=chunk_days)
    )
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 0})

    def interrupt(_progress: Any) -> None:
        raise Interrupted

    backfill.after_window = interrupt
    with pytest.raises(Interrupted):
        await backfill.run_once(db_pool)
    await apply_retention(db_pool, 20)
    # A row for an old time, such as from the spool, says nothing about the days after it.
    await db_pool.execute(
        "INSERT INTO ha_states (time, entity_id, state) VALUES ($1, 'sensor.late', 'a')",
        base - timedelta(days=20),
    )
    if compressed:
        await db_pool.execute("SELECT compress_chunk(c) FROM show_chunks('ha_states') c")

    resumed = make_backfill(**{CONF_RETENTION_RAW_DAYS: 0})
    await resumed.run(db_pool)
    assert resumed.backfill_phase == "done"
    assert await db_pool.fetchval("SELECT COUNT(*) FROM ha_states") == distinct + 1
    async with db_pool.acquire() as conn:
        assert await aggregates_match_raw_data(conn, base)


async def test_drop_waits_for_a_backfill_that_starts_again(
    db_pool: asyncpg.Pool,
    tmp_path: Path,
    base: datetime,
    issues: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(backfill_module, "DROP_LOCK_ATTEMPTS", 3)
    await seed_legacy(db_pool, tmp_path, base)
    await make_backfill().run(db_pool)
    async with db_pool.acquire() as conn, db_pool.acquire() as other:
        assert await other.fetchval(backfill_module.BACKFILL_TRY_LOCK_SQL)

        async def reopen() -> None:
            await asyncio.sleep(0.3)
            await _set_phase(other, "copy")
            await other.execute(backfill_module.BACKFILL_UNLOCK_SQL)

        task = asyncio.create_task(reopen())
        with pytest.raises(LegacyDropRefused) as err:
            await drop_legacy_data(conn, include_aggregates=True)
        await task
        assert (err.value.key, err.value.placeholders) == ("backfill_not_done", {"phase": "copy"})
        assert "ha_states_legacy" in await legacy_objects(conn)
        # Refusing frees the lock, for the backfill to go on.
        assert await other.fetchval(backfill_module.BACKFILL_TRY_LOCK_SQL)
        await other.execute(backfill_module.BACKFILL_UNLOCK_SQL)


async def test_the_refresh_leaves_out_dropped_raw_data(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    """The retention was lowered while a refresh was still to be finished."""
    await seed_legacy(db_pool, tmp_path, base)
    await make_backfill().run(db_pool)
    async with db_pool.acquire() as conn:
        daily = await conn.fetch("SELECT * FROM ha_states_daily ORDER BY bucket, entity_id")
        assert daily
        for view in ("ha_states", "ha_states_5min"):
            await conn.execute(f"SELECT drop_chunks('{view}', now() - INTERVAL '20 days')")
        await conn.execute(
            "UPDATE ha_backfill_progress SET phase = 'refresh', refresh_done_until = lower_bound"
        )
        await make_backfill(**{CONF_RETENTION_RAW_DAYS: 20}).run(db_pool)
        assert (await read_progress(conn)).phase == "done"  # type: ignore[union-attr]
        assert daily == await conn.fetch("SELECT * FROM ha_states_daily ORDER BY bucket, entity_id")


async def test_a_gap_in_the_legacy_data_does_not_reopen_the_copy(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    await seed_legacy(db_pool, tmp_path, base)
    await db_pool.execute(
        "INSERT INTO ha_states_legacy (time, entity_id, state) VALUES ($1, 'sensor.old', '1')",
        base - timedelta(days=60),
    )
    # The retention starts in the 60 days without rows.
    await make_backfill(**{CONF_RETENTION_RAW_DAYS: 50}).run(db_pool)
    windows: list[Any] = []
    again = make_backfill(**{CONF_RETENTION_RAW_DAYS: 50})  # as after a restart
    again.after_window = windows.append
    await again.run(db_pool)
    assert again.backfill_phase == "done" and not windows


async def test_copying_on_into_a_compressed_chunk(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, timescaledb_dsn: str, issues: Any
) -> None:
    """The copy stopped mid-chunk, and the policy compressed that chunk since."""
    distinct = await seed_legacy(db_pool, tmp_path, base)
    await db_pool.execute("SELECT set_chunk_time_interval('ha_states', INTERVAL '90 days')")
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 29})
    await backfill.run(db_pool)
    await db_pool.execute("SELECT compress_chunk(c) FROM show_chunks('ha_states') c")

    backfill._entry.options[CONF_RETENTION_RAW_DAYS] = 365  # type: ignore[index]
    # Older rows go in without decompressing any: TimescaleDB limits how many it does.
    limit = {"timescaledb.max_tuples_decompressed_per_dml_transaction": "1"}
    async with asyncpg.create_pool(
        timescaledb_dsn, min_size=0, max_size=2, server_settings=limit
    ) as pool:
        await backfill.run_once(pool)
    assert backfill.backfill_phase == "done"
    assert await db_pool.fetchval("SELECT COUNT(*) FROM ha_states") == distinct


async def test_empty_legacy_is_dropped(db_pool: asyncpg.Pool, issues: Any) -> None:
    await migrate(MigrationManager(db_pool))
    async with db_pool.acquire() as conn:
        await pause_policy_jobs(conn)
        assert await legacy_objects(conn) == {"ha_states_legacy", *LEGACY_CAGGS}

    backfill = make_backfill()
    await backfill.run(db_pool)

    assert backfill.backfill_phase == "done"
    async with db_pool.acquire() as conn:
        assert await legacy_objects(conn) == set()
        assert await conn.fetchval("SELECT to_regclass('ha_states') IS NOT NULL")
    issues.async_create_issue.assert_not_called()


async def test_missing_legacy_table_means_done(db_pool: asyncpg.Pool, issues: Any) -> None:
    await migrate(MigrationManager(db_pool))
    async with db_pool.acquire() as conn:
        await pause_policy_jobs(conn)
        # TimescaleDB refuses DROP TABLE ... CASCADE through a cagg: drop them first
        for cagg in LEGACY_CAGGS:
            await conn.execute(f"DROP MATERIALIZED VIEW {cagg} CASCADE")
        await conn.execute("DROP TABLE ha_states_legacy")
    backfill = make_backfill()
    await backfill.run(db_pool)
    assert backfill.backfill_phase == "done"


async def test_drop_refused_until_backfill_done(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    await seed_legacy(db_pool, tmp_path, base)
    async with db_pool.acquire() as conn:
        with pytest.raises(LegacyDropRefused) as err:
            await drop_legacy_data(conn, include_aggregates=True)
        assert err.value.key == "backfill_not_done"
        assert err.value.placeholders == {"phase": "copy"}
        assert await legacy_objects(conn) == {"ha_states_legacy", *LEGACY_CAGGS}


@pytest.mark.parametrize(
    "offset",
    [timedelta(0), timedelta(minutes=3, seconds=7)],
    ids=["starts_at_midnight", "starts_off_bucket_boundary"],
)
async def test_drop_after_full_backfill(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any, offset: timedelta
) -> None:
    # Legacy data starting mid-bucket: the bucket holding the first row starts
    # before it, but it holds nothing that wasn't copied.
    distinct = await seed_legacy(db_pool, tmp_path, base + offset)
    await make_backfill().run(db_pool)
    async with db_pool.acquire() as conn:
        # Everything was copied: no aggregated history is lost
        assert await drop_legacy_data(conn, include_aggregates=False) is True
        assert await legacy_objects(conn) == set()
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == distinct
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states_daily") > 0
        # Nothing left: a second call succeeds without dropping anything
        assert await drop_legacy_data(conn, include_aggregates=False) is False


async def test_drop_refused_when_legacy_aggregates_hold_older_history(
    db_pool: asyncpg.Pool, tmp_path: Path, base: datetime, issues: Any
) -> None:
    await seed_legacy(db_pool, tmp_path, base)
    await make_backfill(**{CONF_RETENTION_RAW_DAYS: 29}).run(db_pool)
    async with db_pool.acquire() as conn:
        with pytest.raises(LegacyDropRefused) as err:
            await drop_legacy_data(conn, include_aggregates=False)
        assert err.value.key == "legacy_aggregates_have_history"
        assert err.value.placeholders["aggregate"] in LEGACY_CAGGS
        assert await legacy_objects(conn) == {"ha_states_legacy", *LEGACY_CAGGS}

        assert await drop_legacy_data(conn, include_aggregates=True) is True
        assert await legacy_objects(conn) == set()


async def _set_phase(conn: asyncpg.Connection, phase: str) -> None:
    await conn.execute("UPDATE ha_backfill_progress SET phase = $1", phase)


async def test_attribute_gc(db_pool: asyncpg.Pool) -> None:
    await migrate(MigrationManager(db_pool))
    ages = {"keep_1": 1, "keep_366": 366, "keep_374": 374, "drop_375": 375, "drop_900": 900}
    async with db_pool.acquire() as conn:
        await pause_policy_jobs(conn)
        today = await conn.fetchval("SELECT CURRENT_DATE")
        for name, age in ages.items():
            await conn.execute(
                "INSERT INTO ha_state_attributes (attributes_id, attributes, last_used) "
                "VALUES (md5($1::text::jsonb::text)::uuid, $1::text::jsonb, $2)",
                f'{{"name": "{name}"}}',
                today - timedelta(days=age),
            )
        # batch=1 exercises the batching loop
        assert await gc_attributes(conn, 365, batch=1) == 2
        left = await conn.fetch("SELECT attributes->>'name' AS name FROM ha_state_attributes")
        assert {r["name"] for r in left} == {"keep_1", "keep_366", "keep_374"}


async def test_housekeeping_run_once(db_pool: asyncpg.Pool) -> None:
    await migrate(MigrationManager(db_pool))
    entry = SimpleNamespace(options={CONF_RETENTION_RAW_DAYS: 30})
    housekeeping = Housekeeping(MagicMock(), entry, lambda: db_pool)  # type: ignore[arg-type]
    async with db_pool.acquire() as conn:
        await pause_policy_jobs(conn)
        await conn.execute(
            "INSERT INTO ha_state_attributes (attributes_id, attributes, last_used) "
            "VALUES (md5('{}'::jsonb::text)::uuid, '{}'::jsonb, CURRENT_DATE - 100)"
        )
        for days in (31, 29):
            await conn.execute(
                "INSERT INTO ha_dead_letter (logged_at, payload, error) "
                "VALUES (NOW() - make_interval(days => $1), '{}', 'boom')",
                days,
            )

        # Backfill not done: attributes are kept; dead letters are pruned anyway
        await housekeeping.run_once()
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_state_attributes") == 1
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_dead_letter") == 1

        await _set_phase(conn, "done")
        await housekeeping.run_once()
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_state_attributes") == 0

        # Unlimited retention: never collected
        await conn.execute(
            "INSERT INTO ha_state_attributes (attributes_id, attributes, last_used) "
            "VALUES (md5('{}'::jsonb::text)::uuid, '{}'::jsonb, CURRENT_DATE - 9999)"
        )
        entry.options[CONF_RETENTION_RAW_DAYS] = 0
        await housekeeping.run_once()
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_state_attributes") == 1
        assert await prune_dead_letter(conn) == 0
