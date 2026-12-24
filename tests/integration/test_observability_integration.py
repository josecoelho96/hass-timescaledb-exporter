"""Diagnostics and Grafana queries against a real TimescaleDB (WP8)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path

import asyncpg
import pytest

from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.writer import (
    EntityRename,
    LifecycleEvent,
    StateChange,
    TimescaleExporter,
)
from custom_components.timescaledb_exporter.diagnostics import (
    DATABASE_QUERIES,
    _async_database_info,
)

from .helpers import migrate, pause_policy_jobs

pytestmark = pytest.mark.integration

DASHBOARD = json.loads((Path(__file__).parents[2] / "grafana" / "dashboard.json").read_text())
NOW = datetime.now(UTC).replace(microsecond=0)
START, END = NOW - timedelta(hours=24), NOW + timedelta(minutes=1)
RENAMED_AT = NOW - timedelta(hours=2)


def _state(entity_id: str, ago: timedelta, value: float, changed: bool = True) -> StateChange:
    return StateChange(
        time=NOW - ago,
        entity_id=entity_id,
        state=str(value),
        state_numeric=value,
        attributes={"unit_of_measurement": "W"},
        context_id=None,
        is_state_change=changed,
    )


def _fill(sql: str, entity_id: str = "sensor.new") -> str:
    """Replace the Grafana variables and macros used by the dashboard."""
    for column in ("s.time", "s.bucket", "bucket", "time"):
        sql = sql.replace(
            f"$__timeFilter({column})",
            f"{column} BETWEEN '{START.isoformat()}' AND '{END.isoformat()}'",
        )
    sql = sql.replace("$__timeFrom()", f"'{START.isoformat()}'")
    sql = sql.replace("$__timeTo()", f"'{END.isoformat()}'")
    sql = sql.replace("$entity_id", entity_id)
    assert "$" not in sql
    return sql


def _panel(title: str) -> str:
    panel = next(p for p in DASHBOARD["panels"] if p["title"].startswith(title))
    return _fill(panel["targets"][0]["rawSql"])


@pytest.fixture
async def conn(db_pool: asyncpg.Pool):
    """Return a connection to a migrated database with a renamed entity and an outage."""
    await migrate(MigrationManager(db_pool))
    exporter = TimescaleExporter(pool=db_pool)
    for item in (
        _state("sensor.old", timedelta(hours=3), 1.0),
        _state("sensor.new", timedelta(hours=1), 2.0),
        _state("sensor.new", timedelta(minutes=30), 2.0, changed=False),
        # Before the rename, sensor.new was another entity.
        _state("sensor.new", timedelta(hours=5), 99.0),
        LifecycleEvent(NOW - timedelta(hours=4), "ha_started", "2026.12.2", {"run": "a"}),
        LifecycleEvent(
            NOW - timedelta(hours=1),
            "db_outage",
            "2026.12.2",
            {"from": (NOW - timedelta(hours=2)).isoformat(), "to": NOW.isoformat(), "spooled": 3},
        ),
        LifecycleEvent(NOW - timedelta(days=3), "ha_stop", "2026.12.2", {"run": "a"}),
    ):
        exporter.enqueue(item)
    await exporter.flush()
    # On its own: a rename marks the old id's metadata row, which exists by now.
    exporter.enqueue(EntityRename(RENAMED_AT, "sensor.old", "sensor.new", "uid", "test", "event"))
    await exporter.flush()
    async with db_pool.acquire() as connection:
        await pause_policy_jobs(connection)
        yield connection


async def test_diagnostics_queries(conn: asyncpg.Connection, db_pool: asyncpg.Pool) -> None:
    await conn.execute("SELECT compress_chunk(c) FROM show_chunks('ha_states') c")
    info = await _async_database_info(db_pool, "postgres")
    assert set(info) == set(DATABASE_QUERIES)  # no errors
    assert info["schema_version"] >= 10
    assert info["database_size_bytes"] > 0
    assert info["dead_letters"] == 0
    assert info["entity_renames"] == 1
    assert info["backfill_progress"]["phase"] == "copy"
    assert [row["event"] for row in info["recent_lifecycle"]] == [
        "db_outage",
        "ha_started",
        "ha_stop",
    ]
    assert info["recent_lifecycle"][0]["detail"]["spooled"] == 3
    stats = {row["hypertable_name"]: row for row in info["compression_stats"]}
    assert stats["ha_states"]["compressed_chunks"] >= 1
    assert stats["ha_states"]["before_bytes"] > 0


async def test_every_dashboard_query_runs(conn: asyncpg.Connection) -> None:
    for panel in DASHBOARD["panels"]:
        for target in panel.get("targets", []):
            await conn.fetch(_fill(target["rawSql"]))


async def test_panels_follow_renames(conn: asyncpg.Connection) -> None:
    rows = await conn.fetch(_panel("Entity State History"))
    assert [row["value"] for row in rows] == [1.0, 2.0, 2.0]

    # Hour buckets, minus the one before the rename that held the other entity.
    await conn.execute("CALL refresh_continuous_aggregate('ha_states_5min', NULL, NULL)")
    await conn.execute("CALL refresh_continuous_aggregate('ha_states_hourly', NULL, NULL)")
    rows = await conn.fetch(_panel("Hourly Aggregates"))
    assert {row["avg_value"] for row in rows} == {1.0, 2.0}

    variable = next(v for v in DASHBOARD["templating"]["list"] if v["name"] == "entity_id")
    assert variable["definition"] == variable["query"]
    entities = [row["entity_id"] for row in await conn.fetch(variable["query"])]
    assert entities == ["sensor.new"]
    # The new id is offered even if it never exported a state (e.g. excluded).
    await conn.execute(
        "UPDATE ha_entity_metadata SET last_seen = NULL WHERE entity_id = 'sensor.new'"
    )
    entities = [row["entity_id"] for row in await conn.fetch(variable["query"])]
    assert entities == ["sensor.new"]


async def test_activity_panels_skip_attribute_updates(conn: asyncpg.Connection) -> None:
    assert await conn.fetchval(_panel("Total State Changes")) == 3
    rows = await conn.fetch(_panel("Top 20"))
    assert {row["entity_id"]: row["changes"] for row in rows} == {
        "sensor.new": 2,
        "sensor.old": 1,
    }


async def test_compression_ratio(conn: asyncpg.Connection) -> None:
    assert await conn.fetchval(_panel("Compression Ratio")) == 0
    await conn.execute("SELECT compress_chunk(c) FROM show_chunks('ha_states') c")
    assert await conn.fetchval(_panel("Compression Ratio")) != 0


async def test_lifecycle_annotation(conn: asyncpg.Connection) -> None:
    """Markers in the time range show; an outage is a region from its start to its end."""
    annotation = next(a for a in DASHBOARD["annotations"]["list"] if a["name"] == "Lifecycle")
    rows = await conn.fetch(_fill(annotation["target"]["rawSql"]))
    assert [(row["tags"], row["time"], row["timeend"]) for row in rows] == [
        ("ha_started", NOW - timedelta(hours=4), None),
        ("db_outage", NOW - timedelta(hours=2), NOW - timedelta(hours=1)),
    ]
    assert rows[0]["text"] == "ha_started (Home Assistant 2026.12.2)"
