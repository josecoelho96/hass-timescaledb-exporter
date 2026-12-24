"""Integration tests for the bus event export (WP9, V011)."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import asyncpg
from homeassistant.core import Context, HomeAssistant
import pytest

from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.policies import apply_events_retention
from custom_components.timescaledb_exporter.db.writer import BusEvent, TimescaleExporter
from custom_components.timescaledb_exporter.events import BusEventExporter
from custom_components.timescaledb_exporter.listener import async_setup_listener
from custom_components.timescaledb_exporter.spool import decode_item, encode_item

from .helpers import migrate, pause_policy_jobs

pytestmark = pytest.mark.integration

NOW = datetime.now(UTC)


@pytest.fixture
async def pool(db_pool: asyncpg.Pool) -> asyncpg.Pool:
    await migrate(MigrationManager(db_pool))
    return db_pool


def event(**changes) -> BusEvent:
    base = BusEvent(NOW, "test", str(uuid4()), '{"a": 1}', "ctx", None, None, "LOCAL")
    return replace(base, **changes)


async def write(pool: asyncpg.Pool, *items: BusEvent) -> TimescaleExporter:
    exporter = TimescaleExporter(pool)
    for item in items:
        exporter.enqueue(item)
    await exporter.flush()
    return exporter


async def test_from_the_bus_to_the_database(hass: HomeAssistant, pool: asyncpg.Pool) -> None:
    """The README's query: which event caused a state change?"""
    exporter = TimescaleExporter(pool)
    events = BusEventExporter(hass, exporter)
    events.async_set_types(["automation_triggered", "call_service"])
    unsub = async_setup_listener(hass, exporter)
    context = Context()
    hass.bus.async_fire("automation_triggered", {"name": "Night"}, context=context)
    hass.bus.async_fire(
        "call_service",
        {"domain": "lock", "service_data": {"code": "1234", "x": "a\x00b"}},
        context=context,
    )
    hass.states.async_set("light.a", "on", context=context)
    await exporter.flush()
    unsub()
    events.async_stop()
    assert exporter.stats.total_events == 2
    assert exporter.stats.total_dead_lettered == 0

    rows = await pool.fetch(
        """
        SELECT s.state, e.event_type, e.data
        FROM ha_states s
        JOIN ha_events e ON e.context_id = s.context_id
         AND e.time BETWEEN s.time - INTERVAL '1 hour' AND s.time + INTERVAL '1 second'
        WHERE s.entity_id = 'light.a'
        ORDER BY e.time
        """
    )
    assert [(r["state"], r["event_type"]) for r in rows] == [
        ("on", "automation_triggered"),
        ("on", "call_service"),
    ]
    assert rows[1]["data"]["service_data"] == {"code": "**REDACTED**", "x": "ab"}


async def test_writing_twice_changes_nothing(pool: asyncpg.Pool) -> None:
    first = event()
    twin = event(data=None)  # same type and time, but another event
    assert (await write(pool, first, twin)).stats.total_events == 2
    again = await write(pool, decode_item(encode_item(first)), twin)
    assert again.stats.total_events == 0
    assert await pool.fetchval("SELECT COUNT(*) FROM ha_events") == 2


async def test_late_events_reach_compressed_chunks(pool: asyncpg.Pool) -> None:
    """A spool replay can bring events whose chunk is compressed already."""
    old = event(time=NOW - timedelta(days=30))
    await write(pool, old)
    async with pool.acquire() as conn:
        await pause_policy_jobs(conn)
        await conn.execute(
            "SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks('ha_events') c"
        )
    exporter = await write(pool, old, event(time=old.time + timedelta(seconds=1)))
    assert exporter.stats.total_events == 1
    assert exporter.stats.total_errors == 0


async def test_a_bad_event_is_dead_lettered_alone(pool: asyncpg.Pool) -> None:
    exporter = await write(pool, event(), event(data="{not json"), event())
    assert exporter.stats.total_events == 2
    assert exporter.stats.total_dead_lettered == 1


async def test_retention_follows_the_option(pool: asyncpg.Pool) -> None:
    async def retention() -> str | None:
        return await pool.fetchval(
            "SELECT config->>'drop_after' FROM timescaledb_information.jobs "
            "WHERE hypertable_name = 'ha_events' AND proc_name = 'policy_retention'"
        )

    assert await retention() == "365 days"
    await apply_events_retention(pool, 30)
    assert await retention() == "30 days"
    await apply_events_retention(pool, 0)
    assert await retention() is None
