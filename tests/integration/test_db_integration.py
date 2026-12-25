"""Integration tests against a real TimescaleDB instance.

These tests verify the full write path, schema creation, compression,
continuous aggregates, and retention policies.

Run with: pytest tests/ -m integration
Requires a running TimescaleDB instance (see docker-compose.yml).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
import shutil

import asyncpg
import pytest

from custom_components.timescaledb_exporter.const import Origin
from custom_components.timescaledb_exporter.db.migrations import manager as manager_module
from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.writer import (
    StateChange,
    TimescaleExporter,
)

from .helpers import migrate, pause_policy_jobs

pytestmark = pytest.mark.integration

VERSIONS_DIR = Path(manager_module.__file__).parent / "versions"
VERSIONS = sorted(int(f.stem.split("__", 1)[0][1:]) for f in VERSIONS_DIR.glob("V*.sql"))
LATEST_VERSION = VERSIONS[-1]


async def migrate_up_to(pool: asyncpg.Pool, tmp_path: Path, version: int) -> int:
    """Apply only migrations V001..V<version> (copies of the shipped files).

    Copies keep their content, so the stored checksums match the real files and a
    later full ``migrate()`` applies just the remaining versions.
    """
    target = tmp_path / f"versions_upto_{version:03d}"
    target.mkdir(exist_ok=True)
    for sql_file in VERSIONS_DIR.glob("V*.sql"):
        if int(sql_file.stem.split("__", 1)[0][1:]) <= version:
            shutil.copy(sql_file, target / sql_file.name)
    manager = MigrationManager(pool)
    manager._versions_dir = target
    return await migrate(manager)


async def test_migrations_create_schema(db_pool: asyncpg.Pool) -> None:
    """Test that all migrations run successfully and create expected objects."""
    manager = MigrationManager(db_pool)
    count = await migrate(manager)
    assert count == len(VERSIONS)  # every shipped migration

    # Verify the hypertable exists
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT hypertable_name FROM timescaledb_information.hypertables "
            "WHERE hypertable_name = 'ha_states'"
        )
        assert row is not None
        assert row["hypertable_name"] == "ha_states"

        # Verify entity metadata table
        row = await conn.fetchrow(
            "SELECT COUNT(*) AS cnt FROM information_schema.tables "
            "WHERE table_name = 'ha_entity_metadata'"
        )
        assert row["cnt"] == 1


async def test_migrations_idempotent(db_pool: asyncpg.Pool) -> None:
    """Test that running migrations twice is safe (idempotent)."""
    manager = MigrationManager(db_pool)
    count1 = await migrate(manager)
    count2 = await migrate(manager)

    assert count1 == len(VERSIONS)
    assert count2 == 0  # All already applied


async def test_schema_version_tracking(db_pool: asyncpg.Pool) -> None:
    """Test that migration versions are tracked correctly."""
    manager = MigrationManager(db_pool)
    await migrate(manager)

    version = await manager.get_current_version()
    assert version == LATEST_VERSION

    applied = await manager.get_applied_versions()
    assert set(applied.keys()) == set(VERSIONS)


async def test_write_single_state(db_pool: asyncpg.Pool) -> None:
    """Test writing a single state change to TimescaleDB."""
    await migrate(MigrationManager(db_pool))

    now = datetime.now(UTC)
    exporter = TimescaleExporter(pool=db_pool, batch_size=10, flush_interval=60)

    sc = StateChange(
        time=now,
        entity_id="sensor.temperature_living_room",
        state="22.5",
        state_numeric=22.5,
        attributes={"unit_of_measurement": "°C", "friendly_name": "Living Room Temperature"},
        context_id="test_ctx_001",
    )
    exporter.enqueue(sc)
    await exporter.flush()

    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM ha_states WHERE entity_id = $1",
            "sensor.temperature_living_room",
        )
        assert row is not None
        assert row["state"] == "22.5"
        assert row["state_numeric"] == 22.5
        assert row["context_id"] == "test_ctx_001"


async def test_write_batch_states(db_pool: asyncpg.Pool) -> None:
    """Test batch writing multiple state changes."""
    await migrate(MigrationManager(db_pool))

    now = datetime.now(UTC)
    exporter = TimescaleExporter(pool=db_pool, batch_size=100, flush_interval=60)

    for i in range(50):
        sc = StateChange(
            time=now,
            entity_id=f"sensor.test_{i}",
            state=str(float(i)),
            state_numeric=float(i),
            attributes={"index": i},
            context_id=f"ctx_{i}",
        )
        exporter.enqueue(sc)

    await exporter.flush()
    assert exporter.stats.total_writes == 50

    async with db_pool.acquire() as conn:
        count = await conn.fetchval("SELECT COUNT(*) FROM ha_states")
        assert count == 50


async def test_write_non_numeric_state(db_pool: asyncpg.Pool) -> None:
    """Test writing non-numeric states (binary sensors, switches)."""
    await migrate(MigrationManager(db_pool))

    now = datetime.now(UTC)
    exporter = TimescaleExporter(pool=db_pool, batch_size=10, flush_interval=60)

    sc = StateChange(
        time=now,
        entity_id="binary_sensor.front_door",
        state="on",
        state_numeric=None,
        attributes={"device_class": "door", "friendly_name": "Front Door"},
        context_id="test_ctx",
    )
    exporter.enqueue(sc)
    await exporter.flush()

    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM ha_states WHERE entity_id = $1",
            "binary_sensor.front_door",
        )
        assert row["state"] == "on"
        assert row["state_numeric"] is None


async def test_entity_metadata_upsert(db_pool: asyncpg.Pool) -> None:
    """Test that entity metadata is created and updated."""
    await migrate(MigrationManager(db_pool))

    now = datetime.now(UTC)
    exporter = TimescaleExporter(pool=db_pool, batch_size=10, flush_interval=60)

    sc = StateChange(
        time=now,
        entity_id="sensor.outdoor_temp",
        state="15.3",
        state_numeric=15.3,
        attributes={
            "unit_of_measurement": "°C",
            "device_class": "temperature",
            "friendly_name": "Outdoor Temperature",
        },
        context_id="ctx",
    )
    exporter.enqueue(sc)
    await exporter.flush()

    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM ha_entity_metadata WHERE entity_id = $1",
            "sensor.outdoor_temp",
        )
        assert row is not None
        assert row["domain"] == "sensor"
        assert row["friendly_name"] == "Outdoor Temperature"
        assert row["unit_of_measurement"] == "°C"
        assert row["device_class"] == "temperature"
        assert row["is_numeric"] is True


async def test_compression_policy_exists(db_pool: asyncpg.Pool) -> None:
    """Test that compression policy was created by migrations."""
    manager = MigrationManager(db_pool)
    await migrate(manager)

    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM timescaledb_information.jobs WHERE proc_name = 'policy_compression'"
        )
        # Should have compression policies for ha_states + 5 aggregates
        assert len(rows) >= 6


async def test_continuous_aggregates_exist(db_pool: asyncpg.Pool) -> None:
    """Test that continuous aggregates were created."""
    manager = MigrationManager(db_pool)
    await migrate(manager)

    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT view_name FROM timescaledb_information.continuous_aggregates ORDER BY view_name"
        )
        names = {r["view_name"] for r in rows}
        assert "ha_states_5min" in names
        assert "ha_states_hourly" in names
        assert "ha_states_daily" in names
        assert "ha_state_changes_hourly" in names
        assert "ha_state_changes_daily" in names


async def test_retention_policy_exists(db_pool: asyncpg.Pool) -> None:
    """Test that retention policies were created."""
    manager = MigrationManager(db_pool)
    await migrate(manager)

    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM timescaledb_information.jobs WHERE proc_name = 'policy_retention'"
        )
        # Should have retention policies for ha_states, ha_states_5min and ha_states_hourly
        assert len(rows) >= 3


async def test_indexes_exist(db_pool: asyncpg.Pool) -> None:
    """Test that custom indexes were created."""
    manager = MigrationManager(db_pool)
    await migrate(manager)

    async with db_pool.acquire() as conn:
        rows = await conn.fetch("SELECT indexname FROM pg_indexes WHERE tablename = 'ha_states'")
        index_names = {r["indexname"] for r in rows}
        # V008: the UNIQUE (entity_id, time) index replaces ix_ha_states_entity_time
        assert "ha_states_entity_time_key" in index_names
        assert "ix_ha_states_numeric" in index_names
        assert "ix_ha_states_entity_time" not in index_names

        rows = await conn.fetch(
            "SELECT indexname FROM pg_indexes WHERE tablename = 'ha_states_legacy'"
        )
        legacy_index_names = {r["indexname"] for r in rows}
        assert "ix_ha_states_legacy_entity_time" in legacy_index_names
        assert "ix_ha_states_legacy_numeric" in legacy_index_names


async def test_exporter_start_stop_lifecycle(db_pool: asyncpg.Pool) -> None:
    """Test full exporter lifecycle: start, write, stop, verify."""
    await migrate(MigrationManager(db_pool))

    now = datetime.now(UTC)
    exporter = TimescaleExporter(pool=db_pool, batch_size=10, flush_interval=60)

    await exporter.start()

    for i in range(5):
        sc = StateChange(
            time=now,
            entity_id=f"sensor.lifecycle_{i}",
            state=str(float(i * 10)),
            state_numeric=float(i * 10),
            attributes={},
            context_id=f"lc_{i}",
        )
        exporter.enqueue(sc)

    await exporter.stop()

    # All 5 should have been flushed on stop
    assert exporter.stats.total_writes == 5

    async with db_pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT COUNT(*) FROM ha_states WHERE entity_id LIKE 'sensor.lifecycle_%'"
        )
        assert count == 5


# ── Schema v2 (V008) ─────────────────────────────────────────────────────────


def past_hour(days_ago: int = 30) -> datetime:
    """Return a whole hour ``days_ago`` days back.

    Test data must stay well inside the 365-day retention policies (which run as
    soon as they are created) yet be old enough to sit in a closed chunk, so the
    dates are relative to now instead of hard-coded.
    """
    return datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(days=days_ago)


V2_CAGGS = (
    "ha_states_5min",
    "ha_states_hourly",
    "ha_states_daily",
    "ha_state_changes_hourly",
    "ha_state_changes_daily",
)


async def refresh_cagg(conn: asyncpg.Connection, view: str, start: datetime, end: datetime) -> None:
    """Refresh a continuous aggregate (simple query protocol, no transaction)."""
    await conn.execute(
        f"CALL refresh_continuous_aggregate('{view}', "
        f"'{start.isoformat()}'::timestamptz, '{end.isoformat()}'::timestamptz)"
    )


async def jobs_by_view(conn: asyncpg.Connection, proc_name: str) -> dict[str, int]:
    """Return {cagg view name: number of jobs with proc_name} for every cagg.

    On TimescaleDB 2.32, timescaledb_information.jobs reports a cagg policy's
    hypertable_name as the cagg's view name.
    """
    rows = await conn.fetch(
        """
        SELECT ca.view_name, COUNT(j.job_id) AS n
        FROM timescaledb_information.continuous_aggregates ca
        LEFT JOIN timescaledb_information.jobs j
          ON j.hypertable_name = ca.view_name
         AND j.proc_name = $1
        GROUP BY ca.view_name
        """,
        proc_name,
    )
    return {r["view_name"]: r["n"] for r in rows}


async def test_v008_upgrade_preserves_legacy_data(db_pool: asyncpg.Pool, tmp_path: Path) -> None:
    """V008 applies on top of a populated V001-V007 database (WP1 §1.3 #1)."""
    assert await migrate_up_to(db_pool, tmp_path, 7) == 7

    base = past_hour().replace(hour=0)
    rows = []
    for day in range(3):
        for i in range(48):  # every 30 minutes
            t = base + timedelta(days=day, minutes=30 * i)
            rows.append((t, "sensor.temp", str(20.0 + i % 5), 20.0 + i % 5, {"unit": "°C"}, "c"))
            rows.append((t, "binary_sensor.door", "on" if i % 2 else "off", None, None, None))
    # v1 has no unique constraint: legacy data may contain exact duplicates
    rows.append(rows[0])

    async with db_pool.acquire() as conn:
        await conn.executemany(
            "INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes, "
            "context_id) VALUES ($1, $2, $3, $4, $5, $6)",
            rows,
        )
        # Compress the first chunk, like production's older data. Pause the
        # V004-V007 jobs first so the compression policy can't race this.
        await pause_policy_jobs(conn)
        await conn.execute(
            # if_not_compressed: the compression policy job may have done it already
            "SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks('ha_states', "
            f"older_than => '{(base + timedelta(days=1)).isoformat()}'::timestamptz) c"
        )
        # The options flow can add retention to caggs that have none by default
        for view in ("ha_states_daily", "ha_state_changes_hourly", "ha_state_changes_daily"):
            await conn.execute(f"SELECT add_retention_policy('{view}', INTERVAL '900 days')")
        for view in V2_CAGGS:  # pre-V008 names
            await refresh_cagg(conn, view, base - timedelta(days=1), base + timedelta(days=4))

        legacy_rows = await conn.fetchval("SELECT COUNT(*) FROM ha_states")
        cagg_rows = {view: await conn.fetchval(f"SELECT COUNT(*) FROM {view}") for view in V2_CAGGS}
        assert legacy_rows == len(rows)
        assert all(n > 0 for n in cagg_rows.values()), cagg_rows

    manager = MigrationManager(db_pool)
    assert await migrate(manager) == len(VERSIONS) - 7  # V008 onwards
    assert await manager.get_current_version() == LATEST_VERSION

    async with db_pool.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states_legacy") == legacy_rows
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == 0
        for view, n in cagg_rows.items():
            assert await conn.fetchval(f"SELECT COUNT(*) FROM {view}_legacy") == n, view
            assert await conn.fetchval(f"SELECT COUNT(*) FROM {view}") == 0, view

        hypertables = {
            r["hypertable_name"]
            for r in await conn.fetch(
                "SELECT hypertable_name FROM timescaledb_information.hypertables"
            )
        }
        assert {"ha_states", "ha_states_legacy"} <= hypertables

        # Legacy caggs no longer refresh; the new ones do
        refresh = await jobs_by_view(conn, "policy_refresh_continuous_aggregate")
        for view in V2_CAGGS:
            assert refresh[f"{view}_legacy"] == 0, view
            assert refresh[view] == 1, view

        # Legacy data is frozen: no retention job may delete it before the backfill
        retention = await jobs_by_view(conn, "policy_retention")
        for view in V2_CAGGS:
            assert retention[f"{view}_legacy"] == 0, view
        assert retention["ha_states_5min"] == 1
        assert retention["ha_states_hourly"] == 1

        # Legacy compression jobs are kept on the renamed objects
        compression = await jobs_by_view(conn, "policy_compression")
        for view in V2_CAGGS:
            assert compression[f"{view}_legacy"] == 1, view
            assert compression[view] == 1, view
        legacy_jobs = await conn.fetch(
            "SELECT proc_name FROM timescaledb_information.jobs "
            "WHERE hypertable_name = 'ha_states_legacy'"
        )
        assert [r["proc_name"] for r in legacy_jobs] == ["policy_compression"]

        progress = await conn.fetchrow("SELECT * FROM ha_backfill_progress")
        assert progress["task"] == "legacy_states_v2"
        assert progress["phase"] == "copy"
        assert progress["lower_bound"] is None
        assert progress["rows_copied"] == 0


async def test_v008_applies_when_a_legacy_cagg_was_dropped(
    db_pool: asyncpg.Pool, tmp_path: Path
) -> None:
    """V008 still applies if the user dropped V005 aggregates by hand (D4)."""
    assert await migrate_up_to(db_pool, tmp_path, 7) == 7

    async with db_pool.acquire() as conn:
        # Stop the V005-V007 jobs so the drops can't deadlock with a refresh
        await pause_policy_jobs(conn)
        # The daily state-changes cagg alone, and the whole 5min -> daily chain
        # (top-down: CASCADE doesn't drop hierarchical caggs on TimescaleDB)
        for view in (
            "ha_state_changes_daily",
            "ha_states_daily",
            "ha_states_hourly",
            "ha_states_5min",
        ):
            await conn.execute(f"DROP MATERIALIZED VIEW {view}")

    manager = MigrationManager(db_pool)
    assert await migrate(manager) == len(VERSIONS) - 7  # V008 onwards
    assert await manager.get_current_version() == LATEST_VERSION

    async with db_pool.acquire() as conn:
        views = {
            r["view_name"]
            for r in await conn.fetch(
                "SELECT view_name FROM timescaledb_information.continuous_aggregates"
            )
        }
        assert views == {*V2_CAGGS, "ha_state_changes_hourly_legacy"}
        refresh = await jobs_by_view(conn, "policy_refresh_continuous_aggregate")
        assert refresh["ha_state_changes_hourly_legacy"] == 0
        for view in V2_CAGGS:
            assert refresh[view] == 1, view


async def test_v008_fresh_install_schema(db_pool: asyncpg.Pool) -> None:
    """All migrations apply on an empty database and create the v2 objects (§1.3 #2)."""
    manager = MigrationManager(db_pool)
    assert await migrate(manager) == len(VERSIONS)

    async with db_pool.acquire() as conn:
        columns = {
            r["column_name"]: r["data_type"]
            for r in await conn.fetch(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_name = 'ha_states'"
            )
        }
        assert columns == {
            "time": "timestamp with time zone",
            "entity_id": "text",
            "state": "text",
            "state_numeric": "double precision",
            "attributes_id": "uuid",
            "context_id": "text",
            "is_state_change": "boolean",
            "origin": "text",
            "context_user_id": "text",
            "context_parent_id": "text",
        }
        constraint = await conn.fetchval(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conname = 'ha_states_entity_time_key'"
        )
        assert constraint == 'UNIQUE (entity_id, "time")'

        tables = {
            r["table_name"]
            for r in await conn.fetch(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
            )
        }
        assert {
            "ha_states",
            "ha_states_legacy",
            "ha_state_attributes",
            "ha_dead_letter",
            "ha_backfill_progress",
            "ha_entity_metadata",
            "ha_states_with_attributes",
        } <= tables

        caggs = {
            r["view_name"]
            for r in await conn.fetch(
                "SELECT view_name FROM timescaledb_information.continuous_aggregates"
            )
        }
        assert caggs == set(V2_CAGGS) | {f"{v}_legacy" for v in V2_CAGGS}

        retention = await jobs_by_view(conn, "policy_retention")
        assert retention["ha_states_5min"] == 1
        assert retention["ha_states_hourly"] == 1
        assert retention["ha_states_daily"] == 0
        jobs = await conn.fetch(
            "SELECT proc_name FROM timescaledb_information.jobs WHERE hypertable_name = 'ha_states'"
        )
        assert sorted(r["proc_name"] for r in jobs) == ["policy_compression", "policy_retention"]

        # Compatibility view joins attributes back in
        attrs_id = await conn.fetchval(
            "INSERT INTO ha_state_attributes (attributes_id, attributes) "
            "VALUES (md5($1::jsonb::text)::uuid, $1::jsonb) RETURNING attributes_id",
            {"unit": "W"},  # encoded by the pool's jsonb codec
        )
        now = datetime.now(UTC)
        await conn.execute(
            "INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes_id) "
            "VALUES ($1, 'sensor.power', '5', 5, $2), ($1, 'sensor.no_attrs', 'x', NULL, NULL)",
            now,
            attrs_id,
        )
        rows = await conn.fetch(
            "SELECT entity_id, attributes, origin FROM ha_states_with_attributes ORDER BY entity_id"
        )
        assert [(r["entity_id"], r["attributes"], r["origin"]) for r in rows] == [
            ("sensor.no_attrs", None, "live"),
            ("sensor.power", {"unit": "W"}, "live"),
        ]


async def test_v008_on_conflict_do_nothing_compressed_chunk(db_pool: asyncpg.Pool) -> None:
    """Duplicate (entity_id, time) inserts are no-ops, also into compressed chunks (§1.3 #3)."""
    await migrate(MigrationManager(db_pool))

    t_old = past_hour()
    insert = (
        "INSERT INTO ha_states (time, entity_id, state, state_numeric) "
        "VALUES ($1, $2, $3, $4) ON CONFLICT (entity_id, time) DO NOTHING"
    )

    async with db_pool.acquire() as conn:
        ts_version = await conn.fetchval(
            "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"
        )
        print(f"TimescaleDB extversion: {ts_version}")

        assert await conn.execute(insert, t_old, "sensor.a", "1", 1.0) == "INSERT 0 1"
        # Uncompressed chunk: duplicate is a no-op
        assert await conn.execute(insert, t_old, "sensor.a", "2", 2.0) == "INSERT 0 0"

        # The compression policy job runs on creation and could compress this old
        # chunk at the same moment; pause it (if_not_compressed alone isn't enough)
        await pause_policy_jobs(conn)
        await conn.execute(
            "SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks('ha_states') c"
        )
        compressed = await conn.fetch(
            "SELECT is_compressed FROM timescaledb_information.chunks "
            "WHERE hypertable_name = 'ha_states'"
        )
        assert [r["is_compressed"] for r in compressed] == [True], f"TimescaleDB {ts_version}"

        # Compressed chunk: duplicate is a no-op, a new key is inserted
        assert await conn.execute(insert, t_old, "sensor.a", "3", 3.0) == "INSERT 0 0"
        assert (
            await conn.execute(insert, t_old + timedelta(seconds=1), "sensor.a", "4", 4.0)
            == "INSERT 0 1"
        )
        rows = await conn.fetch(
            "SELECT time, state FROM ha_states WHERE entity_id = 'sensor.a' ORDER BY time"
        )
        assert [r["state"] for r in rows] == ["1", "4"]

        # Without ON CONFLICT the constraint is enforced on compressed data too
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                "INSERT INTO ha_states (time, entity_id, state) VALUES ($1, 'sensor.a', 'x')",
                t_old,
            )


async def test_v008_origin_check_is_enforced_and_replaceable(db_pool: asyncpg.Pool) -> None:
    """origin only accepts Origin values, and a later migration can extend the list."""
    await migrate(MigrationManager(db_pool))

    t_old = past_hour()
    insert = "INSERT INTO ha_states (time, entity_id, origin) VALUES ($1, $2, $3)"

    async with db_pool.acquire() as conn:
        for origin in Origin:
            await conn.execute(insert, t_old, f"sensor.{origin}", origin)
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(insert, t_old, "sensor.bad", "bogus")

        await pause_policy_jobs(conn)
        await conn.execute(
            "SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks('ha_states') c"
        )
        assert await conn.fetchval(
            "SELECT bool_and(is_compressed) FROM timescaledb_information.chunks "
            "WHERE hypertable_name = 'ha_states'"
        )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(insert, t_old, "sensor.bad", "bogus")

        # Extend the list the way a later migration would, with compressed chunks
        values = ", ".join(f"'{v}'" for v in (*Origin, "future"))
        for suffix in ("", " NOT VALID"):
            async with conn.transaction():
                await conn.execute("ALTER TABLE ha_states DROP CONSTRAINT ha_states_origin_check")
                await conn.execute(
                    "ALTER TABLE ha_states ADD CONSTRAINT ha_states_origin_check "
                    f"CHECK (origin IN ({values})){suffix}"
                )
            await conn.execute(insert, t_old, f"sensor.future{suffix}", "future")
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(insert, t_old, "sensor.bad", "bogus")


async def test_v008_attribute_hash_is_key_order_independent(db_pool: asyncpg.Pool) -> None:
    """md5(jsonb::text) ignores key order, so the attribute id is canonical (§1.3 #4)."""
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT md5('{"b":1,"a":2}'::jsonb::text) AS h1,
                   md5('{"a":2,"b":1}'::jsonb::text) AS h2,
                   md5('{"a":2, "b":1, "a":2}'::jsonb::text) AS h3,
                   md5('{"b":1,"a":2}'::jsonb::text)::uuid AS id
            """
        )
        assert row["h1"] == row["h2"] == row["h3"]
        assert row["id"].hex == row["h1"]


async def test_v008_weighted_hourly_average(db_pool: asyncpg.Pool) -> None:
    """Hourly/daily avg_value is weighted by sample count (fixes B4, §1.3 #5)."""
    await migrate(MigrationManager(db_pool))

    hour = past_hour()
    samples = [
        (hour + timedelta(minutes=1), 0.0),  # bucket 10:00, 1 sample of 0
        (hour + timedelta(minutes=6), 4.0),  # bucket 10:05, 3 samples of 4
        (hour + timedelta(minutes=7), 4.0),
        (hour + timedelta(minutes=8), 4.0),
    ]
    async with db_pool.acquire() as conn:
        await conn.executemany(
            "INSERT INTO ha_states (time, entity_id, state, state_numeric, is_state_change) "
            "VALUES ($1, 'sensor.w', $2, $3, TRUE)",
            [(t, str(v), v) for t, v in samples],
        )
        start, end = hour - timedelta(days=1), hour + timedelta(days=2)
        for view in V2_CAGGS:
            await refresh_cagg(conn, view, start, end)

        five = await conn.fetch(
            "SELECT avg_value, sample_count FROM ha_states_5min WHERE entity_id = 'sensor.w' "
            "ORDER BY bucket"
        )
        assert [(r["avg_value"], r["sample_count"]) for r in five] == [(0.0, 1), (4.0, 3)]
        # The old AVG(avg_value) formula would give 2.0
        assert sum(r["avg_value"] for r in five) / len(five) == 2.0

        for view in ("ha_states_hourly", "ha_states_daily"):
            row = await conn.fetchrow(
                f"SELECT avg_value, sum_value, sample_count, min_value, max_value, "
                f"first_value, last_value FROM {view} WHERE entity_id = 'sensor.w'"
            )
            assert row["avg_value"] == 3.0, view
            assert row["sum_value"] == 12.0, view
            assert row["sample_count"] == 4, view
            assert (row["min_value"], row["max_value"]) == (0.0, 4.0), view
            assert (row["first_value"], row["last_value"]) == (0.0, 4.0), view


async def test_v008_state_changes_exclude_attribute_only_updates(db_pool: asyncpg.Pool) -> None:
    """ha_state_changes_* count is_state_change TRUE/NULL rows, not FALSE ones."""
    await migrate(MigrationManager(db_pool))

    hour = past_hour()
    async with db_pool.acquire() as conn:
        await conn.executemany(
            "INSERT INTO ha_states (time, entity_id, state, is_state_change) "
            "VALUES ($1, 'switch.s', $2, $3)",
            [
                (hour + timedelta(minutes=1), "on", None),  # unknown -> counted
                (hour + timedelta(minutes=2), "on", False),  # attribute-only -> not counted
                (hour + timedelta(minutes=3), "off", True),
                (hour + timedelta(minutes=4), "on", True),
            ],
        )
        start, end = hour - timedelta(days=1), hour + timedelta(days=2)
        for view in ("ha_state_changes_hourly", "ha_state_changes_daily"):
            await refresh_cagg(conn, view, start, end)
            rows = await conn.fetch(
                f"SELECT state, state_change_count FROM {view} "
                "WHERE entity_id = 'switch.s' ORDER BY state"
            )
            assert [(r["state"], r["state_change_count"]) for r in rows] == [
                ("off", 1),
                ("on", 2),
            ], view


async def test_v012_keeps_existing_chunks(db_pool: asyncpg.Pool, tmp_path: Path) -> None:
    """Existing 1-day chunks stay; a new chunk is 7 days, or shorter next to an old one."""
    await migrate_up_to(db_pool, tmp_path, 11)
    base = past_hour(60).replace(hour=0)
    insert = "INSERT INTO ha_states (time, entity_id, state) VALUES ($1, 'sensor.a', $2)"
    before = [(base + timedelta(days=d), f"old {d}") for d in range(3)]
    await db_pool.executemany(insert, before)
    await migrate(MigrationManager(db_pool))
    after = [(base + timedelta(days=d, hours=1), f"new {d}") for d in range(30)]
    await db_pool.executemany(insert, after)

    chunks = await db_pool.fetch(
        "SELECT range_start, range_end FROM timescaledb_information.chunks "
        "WHERE hypertable_name = 'ha_states' ORDER BY range_start"
    )
    lengths = [c["range_end"] - c["range_start"] for c in chunks]
    assert lengths[:3] == [timedelta(days=1)] * 3
    assert lengths.count(timedelta(days=7)) >= 3
    assert all(a["range_end"] == b["range_start"] for a, b in pairwise(chunks))
    assert await db_pool.fetchval("SELECT COUNT(*) FROM ha_states") == len(before) + len(after)


async def test_v013_with_compressed_rows(db_pool: asyncpg.Pool, tmp_path: Path) -> None:
    """Rows from before V013, compressed or not, have no user or parent id."""
    await migrate_up_to(db_pool, tmp_path, 12)
    old = past_hour(60)
    insert = "INSERT INTO ha_states (time, entity_id, state) VALUES ($1, 'sensor.a', 'old')"
    await db_pool.executemany(insert, [(old,), (past_hour(1),)])
    async with db_pool.acquire() as conn:
        await pause_policy_jobs(conn)
        await conn.execute(
            "SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks('ha_states', "
            f"older_than => '{past_hour(30).isoformat()}'::timestamptz) c"
        )
    await migrate(MigrationManager(db_pool))

    exporter = TimescaleExporter(pool=db_pool)
    for time in (old + timedelta(minutes=1), past_hour(1) + timedelta(minutes=1)):
        exporter.enqueue(
            StateChange(
                time=time,
                entity_id="sensor.a",
                state="new",
                state_numeric=None,
                attributes={"unit": "W"},
                context_id="ctx",
                context_user_id="user",
                context_parent_id="parent",
            )
        )
    await exporter.flush()

    rows = await db_pool.fetch(
        "SELECT state, attributes, context_user_id, context_parent_id "
        "FROM ha_states_with_attributes ORDER BY time"
    )
    assert [tuple(r) for r in rows] == [
        ("old", None, None, None),
        ("new", {"unit": "W"}, "user", "parent"),
    ] * 2
