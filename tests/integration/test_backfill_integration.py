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
        assert oldest >= started - timedelta(days=29, minutes=5)
        assert await conn.fetchval("SELECT MIN(time) FROM ha_states_legacy") == base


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
