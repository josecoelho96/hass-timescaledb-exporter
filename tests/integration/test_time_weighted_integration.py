"""Integration tests for the time-weighted averages (WP9)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import random
from unittest.mock import MagicMock, patch

import asyncpg
import pytest

from custom_components.timescaledb_exporter.db import time_weighted
from custom_components.timescaledb_exporter.db.aggregates import refresh_aggregates
from custom_components.timescaledb_exporter.db.housekeeping import Housekeeping
from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.policies import apply_retention_policies
from custom_components.timescaledb_exporter.db.time_weighted import (
    ensure_time_weighted,
    fill_time_weighted,
)
from custom_components.timescaledb_exporter.db.writer import parse_state_numeric

from .helpers import migrate, pause_policy_jobs

pytestmark = pytest.mark.integration

DAY = (datetime.now(UTC) - timedelta(days=10)).replace(hour=0, minute=0, second=0, microsecond=0)
HOUR = timedelta(hours=1)


def at(hours: float) -> datetime:
    return DAY + timedelta(hours=hours)


@pytest.fixture
async def migrated(db_pool: asyncpg.Pool) -> asyncpg.Pool:
    await migrate(MigrationManager(db_pool))
    return db_pool


@pytest.fixture
async def pool(migrated: asyncpg.Pool) -> asyncpg.Pool:
    assert await ensure_time_weighted(migrated)
    async with migrated.acquire() as conn:
        await pause_policy_jobs(conn)
    return migrated


async def insert(pool: asyncpg.Pool, entity_id: str, *states: tuple[datetime, str]) -> None:
    await pool.executemany(
        "INSERT INTO ha_states (time, entity_id, state, state_numeric) VALUES ($1, $2, $3, $4)",
        [(time, entity_id, state, parse_state_numeric(state)) for time, state in states],
    )


async def refresh(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        await refresh_aggregates(conn, DAY - timedelta(days=5), datetime.now(UTC))


async def query(
    pool: asyncpg.Pool, entity_id: str, start: datetime, end: datetime, bucket: timedelta = HOUR
) -> list[tuple[datetime, float | None, float]]:
    rows = await pool.fetch(
        "SELECT * FROM ha_time_weighted($1, $2, $3, $4)", entity_id, start, end, bucket
    )
    return [(r["bucket"], r["avg_value"], r["known_fraction"]) for r in rows]


def approx(expected: float | None):
    return None if expected is None else pytest.approx(expected, abs=1e-6)


async def test_duty_cycle_with_empty_hours(pool: asyncpg.Pool) -> None:
    await insert(
        pool,
        "switch.pump",
        (at(8), "off"),
        (at(10 + 50 / 60), "on"),
        (at(11 + 5 / 60), "off"),
        (at(13 + 10 / 60), "on"),
        (at(13 + 20 / 60), "off"),
    )
    await refresh(pool)
    rows = await query(pool, "switch.pump", at(7), at(15))
    assert [r[0] for r in rows] == [at(h) for h in range(7, 15)]
    expected = [None, 0, 0, 10 / 60, 5 / 60, 0, 10 / 60, 0]
    assert [r[1] for r in rows] == [approx(e) for e in expected]
    assert [r[2] for r in rows] == [0, *[approx(1)] * 7]

    # The starting value comes from before the range.
    assert (await query(pool, "switch.pump", at(11), at(12)))[0][1] == approx(5 / 60)
    # Bigger buckets weigh by time too.
    [(start, value, known)] = await query(pool, "switch.pump", at(8), at(16), timedelta(hours=8))
    assert (start, value, known) == (at(8), approx(25 / 480), approx(1))


async def test_unavailable_time_is_left_out(pool: asyncpg.Pool) -> None:
    await insert(
        pool, "sensor.t", (at(0), "20"), (at(0.5), "unavailable"), (at(3.5), "30"), (at(4), "30")
    )
    await refresh(pool)
    rows = await query(pool, "sensor.t", at(0), at(5))
    assert [r[1] for r in rows] == [approx(20), None, None, approx(30), approx(30)]
    assert [r[2] for r in rows] == [approx(k) for k in (0.5, 0, 0, 0.5, 1)]
    [(_, value, known)] = await query(pool, "sensor.t", at(0), at(5), timedelta(hours=5))
    assert (value, known) == (approx((20 * 0.5 + 30 * 1.5) / 2), approx(0.4))


@pytest.mark.parametrize(
    ("entity_id", "states", "expected"),
    [
        ("person.a", ["home", "work", "home", "not_home"], [1, 0, 1, 0]),
        ("lock.a", ["locked", "unlocked", "locked", "jammed"], [1, 0, 1, 0]),
        ("cover.a", ["open", "closed", "opening", "closing"], [1, 0, 1, 1]),
        ("binary_sensor.a", ["on", "off", "on", "unknown"], [1, 0, 1, None]),
        ("climate.a", ["off", "heat", "off", "cool"], [None] * 4),
        ("sensor.a", ["1.5", "nan", "2", "text"], [1.5, None, 2, None]),
    ],
)
async def test_state_values(
    pool: asyncpg.Pool, entity_id: str, states: list[str], expected: list[float | None]
) -> None:
    await insert(pool, entity_id, *((at(i), state) for i, state in enumerate(states)))
    await refresh(pool)
    rows = await query(pool, entity_id, at(0), at(4))
    assert [r[1] for r in rows] == [approx(e) for e in expected]


async def test_random_events_match_a_direct_calculation(pool: asyncpg.Pool) -> None:
    rng = random.Random(9)
    times = sorted({at(rng.uniform(2, 70)) for _ in range(150)})
    states = [
        (t, "unavailable" if rng.random() < 0.2 else str(round(rng.uniform(-50, 50), 2)))
        for t in times
    ]
    await insert(pool, "sensor.r", *states)
    await refresh(pool)

    for bucket, start in ((1, 0), (1, 30), (5, 3), (24, 0)):
        rows = await query(pool, "sensor.r", at(start), at(72), timedelta(hours=bucket))
        assert len(rows) == -(-(72 - start) // bucket)
        for lo, value, known in rows:
            hi = min(lo + timedelta(hours=bucket), at(72))
            total = seconds = 0.0
            for i, (t, state) in enumerate(states):
                end = states[i + 1][0] if i + 1 < len(states) else at(72)
                overlap = (min(end, hi) - max(t, lo)).total_seconds()
                if overlap > 0 and state != "unavailable":
                    total += float(state) * overlap
                    seconds += overlap
            assert known == approx(seconds / (hi - lo).total_seconds())
            assert value == approx(total / seconds if seconds else None)


async def test_recent_hours_are_current_and_end_now(pool: asyncpg.Pool) -> None:
    """Hours the policy hasn't refreshed are computed when queried."""
    await refresh(pool)
    now = datetime.now(UTC)
    await insert(
        pool,
        "switch.a",
        (now - timedelta(hours=3), "off"),
        (now - timedelta(minutes=90), "on"),
    )
    rows = await query(pool, "switch.a", now - timedelta(hours=2), now + timedelta(hours=5))
    assert rows[-1][0] <= now
    assert rows[-1][1:] == (approx(1), approx(1))


async def test_renames_and_removed_entities(pool: asyncpg.Pool) -> None:
    await insert(pool, "sensor.old", (at(0), "10"))
    await insert(pool, "sensor.new", (at(2.5), "20"))
    await pool.execute(
        "INSERT INTO ha_entity_renames (time, old_entity_id, new_entity_id, source) "
        "VALUES ($1, 'sensor.old', 'sensor.new', 'event')",
        at(2.5),
    )
    await pool.execute(
        "INSERT INTO ha_entity_metadata (entity_id, domain, removed_at) "
        "VALUES ('sensor.new', 'sensor', $1)",
        at(4.5),
    )
    await refresh(pool)
    rows = await query(pool, "sensor.new", at(0), at(8))
    assert [r[1] for r in rows] == [approx(v) for v in (10, 10, 15, 20, 20)]
    assert rows[-1][0] == at(4)


async def test_invalid_buckets_and_empty_ranges(pool: asyncpg.Pool) -> None:
    for bucket in (timedelta(minutes=30), timedelta(minutes=90), timedelta(0)):
        with pytest.raises(asyncpg.InvalidParameterValueError):
            await query(pool, "sensor.x", at(0), at(5), bucket)
    assert await query(pool, "sensor.x", at(5), at(0)) == []
    assert await query(pool, "sensor.x", at(0), at(1)) == [(at(0), None, 0)]


async def test_existing_history_is_filled_by_housekeeping(migrated: asyncpg.Pool) -> None:
    """The extension was installed later: the raw data is there already."""
    async with migrated.acquire() as conn:
        await pause_policy_jobs(conn)
    await insert(migrated, "switch.a", (at(0), "on"), (at(1), "off"))
    # Refresh something recent, so that the hours of the test aren't computed on the fly.
    await insert(migrated, "switch.a", (datetime.now(UTC) - timedelta(hours=5), "off"))
    assert await ensure_time_weighted(migrated)
    async with migrated.acquire() as conn:
        await pause_policy_jobs(conn)
        await conn.execute(
            "CALL refresh_continuous_aggregate('ha_states_hourly_tw', $1::timestamptz, NULL)",
            datetime.now(UTC) - timedelta(days=2),
        )
    assert (await query(migrated, "switch.a", at(0), at(2)))[0][1] is None

    entry = MagicMock()
    entry.options = {}
    housekeeping = Housekeeping(MagicMock(), entry, lambda: migrated)
    await housekeeping.run_once()  # the legacy backfill isn't done: not yet
    assert (await query(migrated, "switch.a", at(0), at(2)))[0][1] is None

    await migrated.execute(
        "UPDATE ha_backfill_progress SET phase = 'done' WHERE task = 'legacy_states_v2'"
    )
    await housekeeping.run_once()
    assert [r[1] for r in await query(migrated, "switch.a", at(0), at(2))] == [approx(1), approx(0)]
    async with migrated.acquire() as conn:
        assert not await fill_time_weighted(conn)  # done

    # Set up again on the next connection: nothing is recreated or refilled.
    assert await ensure_time_weighted(migrated)
    async with migrated.acquire() as conn:
        assert not await fill_time_weighted(conn)


async def test_chunks_are_as_long_as_the_hourly_aggregates(pool: asyncpg.Pool) -> None:
    rows = await pool.fetch(
        "SELECT d.time_interval FROM timescaledb_information.continuous_aggregates c "
        "JOIN timescaledb_information.dimensions d "
        "ON d.hypertable_name = c.materialization_hypertable_name "
        "WHERE c.view_name IN ('ha_states_hourly', 'ha_states_hourly_tw')"
    )
    assert [r["time_interval"] for r in rows] == [timedelta(days=10)] * 2


async def test_retention_follows_the_hourly_option(pool: asyncpg.Pool) -> None:
    async def retention() -> str | None:
        return await pool.fetchval(
            "SELECT config->>'drop_after' FROM timescaledb_information.jobs "
            "WHERE hypertable_name = 'ha_states_hourly_tw' AND proc_name = 'policy_retention'"
        )

    options = {"retention_raw_days": 365, "retention_daily_days": 0}
    await apply_retention_policies(pool, retention_hourly_days=100, **options)
    assert await retention() == "100 days"
    await apply_retention_policies(pool, retention_hourly_days=0, **options)
    assert await retention() is None


async def test_without_the_extension_nothing_is_created(migrated: asyncpg.Pool) -> None:
    status = "SELECT FALSE AS installed, FALSE AS available"
    with patch.object(time_weighted, "TOOLKIT_STATUS_SQL", status):
        assert not await ensure_time_weighted(migrated)
    assert await migrated.fetchval("SELECT to_regclass('ha_states_hourly_tw')") is None
    await insert(migrated, "sensor.a", (at(0), "1"))
    await refresh(migrated)
    assert await migrated.fetchval("SELECT COUNT(*) FROM ha_states_hourly") == 1
