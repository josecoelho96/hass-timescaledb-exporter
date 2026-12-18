"""Integration tests for the v2 write path (WP2) against a real TimescaleDB."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
import json
import math
import os
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

from custom_components.timescaledb_exporter.const import WriterState
from custom_components.timescaledb_exporter.db import writer as writer_module
from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager
from custom_components.timescaledb_exporter.db.writer import StateChange, TimescaleExporter

from .helpers import migrate

pytestmark = pytest.mark.integration

# Length of the simulated outage in the no-data-loss test (the plan says 2 minutes).
OUTAGE_SECONDS = float(os.environ.get("WP2_OUTAGE_SECONDS", "120"))

BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


def sc(
    entity_id: str = "sensor.temp",
    state: str | None = "1.5",
    *,
    seq: int = 0,
    attributes: dict | None = None,
    state_numeric: float | None = None,
    base: datetime = BASE_TIME,
) -> StateChange:
    numeric = state_numeric
    if numeric is None and state is not None:
        try:
            numeric = float(state)
        except ValueError:
            numeric = None
    return StateChange(
        time=base + timedelta(milliseconds=seq),
        entity_id=entity_id,
        state=state,
        state_numeric=numeric,
        attributes=attributes if attributes is not None else {"unit_of_measurement": "°C"},
        context_id=f"ctx_{seq}",
        is_state_change=True,
    )


@pytest.fixture
async def migrated(db_pool: asyncpg.Pool) -> asyncpg.Pool:
    await migrate(MigrationManager(db_pool))
    return db_pool


async def test_duplicate_batch_is_a_no_op(migrated: asyncpg.Pool) -> None:
    exporter = TimescaleExporter(pool=migrated, batch_size=100)
    batch = [sc(f"sensor.s{i % 5}", str(i), seq=i) for i in range(50)]

    for item in batch:
        exporter.enqueue(item)
    await exporter.flush()
    assert exporter.stats.total_writes == 50
    assert exporter.stats.total_duplicates == 0

    for item in batch:
        exporter.enqueue(item)
    await exporter.flush()
    assert exporter.stats.total_writes == 50
    assert exporter.stats.total_duplicates == 50

    async with migrated.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == 50


async def test_attributes_are_deduplicated(migrated: asyncpg.Pool) -> None:
    exporter = TimescaleExporter(pool=migrated, batch_size=30)  # spans several statements
    attrs = {"unit_of_measurement": "W", "friendly_name": "Power", "nested": {"b": 1, "a": 2}}
    for i in range(100):
        exporter.enqueue(sc("sensor.power", str(i), seq=i, attributes=dict(attrs)))
    exporter.enqueue(sc("sensor.power", "x", seq=1000, attributes={}))
    exporter.enqueue(
        StateChange(
            time=BASE_TIME + timedelta(seconds=5),
            entity_id="sensor.power",
            state="y",
            state_numeric=None,
            attributes=None,
            context_id=None,
        )
    )
    await exporter.flush()

    async with migrated.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == 102
        # one row for attrs, one for {}; NULL attributes store no row
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_state_attributes") == 2
        assert (
            await conn.fetchval(
                "SELECT COUNT(DISTINCT attributes_id) FROM ha_states WHERE state ~ '^[0-9]+$'"
            )
            == 1
        )
        assert await conn.fetchval("SELECT attributes_id FROM ha_states WHERE state = 'y'") is None
        row = await conn.fetchrow(
            "SELECT attributes, is_state_change, origin FROM ha_states_with_attributes "
            "WHERE state = '7'"
        )
        assert row["attributes"] == attrs
        assert row["is_state_change"] is True
        assert row["origin"] == "live"
        # The id is the hash of the canonical jsonb text (decision 6).
        assert await conn.fetchval(
            "SELECT bool_and(attributes_id = md5(attributes::text)::uuid) FROM ha_state_attributes"
        )


async def test_unstorable_values_are_sanitized(migrated: asyncpg.Pool) -> None:
    exporter = TimescaleExporter(pool=migrated)
    exporter.enqueue(
        sc(
            "sensor.weird\x00",
            "o\x00n",
            attributes={"nan": math.nan, "inf": math.inf, "k\x00": "v\x00"},
        )
    )
    exporter.enqueue(sc("sensor.nan", "nan", seq=1, state_numeric=math.nan))
    await exporter.flush()

    assert exporter.stats.total_writes == 2
    assert exporter.stats.total_dead_lettered == 0
    async with migrated.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT state, attributes FROM ha_states_with_attributes "
            "WHERE entity_id = 'sensor.weird'"
        )
        assert row["state"] == "on"
        assert row["attributes"] == {"nan": None, "inf": None, "k": "v"}
        assert (
            await conn.fetchval(
                "SELECT state_numeric FROM ha_states WHERE entity_id = 'sensor.nan'"
            )
            is None
        )


async def test_poison_row_is_dead_lettered(migrated: asyncpg.Pool) -> None:
    """A lone surrogate can't be encoded as UTF-8: only that row is dead-lettered."""
    exporter = TimescaleExporter(pool=migrated, batch_size=100)
    for i in range(20):
        exporter.enqueue(sc(f"sensor.s{i}", "bad\ud800" if i == 13 else str(i), seq=i))
    await exporter.flush()

    assert exporter.stats.total_writes == 19
    assert exporter.stats.total_dead_lettered == 1
    assert exporter.state == WriterState.CONNECTED
    async with migrated.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == 19
        row = await conn.fetchrow("SELECT entity_id, event_time, payload FROM ha_dead_letter")
        assert row["entity_id"] == "sensor.s13"
        assert row["event_time"] == BASE_TIME + timedelta(milliseconds=13)
        assert json.loads(row["payload"])["entity_id"] == "sensor.s13"


async def test_metadata_upsert_can_clear_fields(migrated: asyncpg.Pool) -> None:
    exporter = TimescaleExporter(pool=migrated)
    exporter.enqueue(
        sc(
            "sensor.outdoor",
            "15.3",
            attributes={
                "unit_of_measurement": "°C",
                "device_class": "temperature",
                "friendly_name": "Outdoor",
            },
        )
    )
    await exporter.flush()
    exporter.enqueue(sc("sensor.outdoor", "unavailable", seq=1, attributes={}))
    await exporter.flush()

    async with migrated.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM ha_entity_metadata WHERE entity_id = 'sensor.outdoor'"
        )
        # The unavailable state (no unit) didn't wipe the metadata.
        assert row["unit_of_measurement"] == "°C"

    exporter.enqueue(sc("sensor.outdoor", "warm", seq=2, attributes={"friendly_name": "Out"}))
    await exporter.flush()
    async with migrated.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM ha_entity_metadata WHERE entity_id = 'sensor.outdoor'"
        )
        assert row["friendly_name"] == "Out"
        assert row["unit_of_measurement"] is None  # cleared
        assert row["device_class"] is None
        assert row["is_numeric"] is True  # sticky once numeric


# ── No data loss across a database outage ────────────────────────────────────


class OutageProxy:
    """TCP proxy in front of PostgreSQL that can simulate the server going away."""

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self.down = False
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def close(self) -> None:
        self.cut()
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    def cut(self) -> None:
        """Drop every open connection and refuse new ones until restore()."""
        self.down = True
        for writer in list(self._writers):
            writer.transport.abort()
        self._writers.clear()

    def restore(self) -> None:
        self.down = False

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.down:
            writer.transport.abort()
            return
        try:
            up_reader, up_writer = await asyncio.open_connection(*self._target)
        except OSError:
            writer.transport.abort()
            return
        self._writers.update((writer, up_writer))

        async def pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            try:
                while data := await src.read(65536):
                    dst.write(data)
                    await dst.drain()
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                dst.transport.abort()

        await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))
        self._writers.difference_update((writer, up_writer))


@pytest.fixture
async def outage_proxy(timescaledb_dsn: str) -> AsyncIterator[tuple[OutageProxy, str]]:
    parts = urlsplit(timescaledb_dsn)
    proxy = OutageProxy(parts.hostname or "127.0.0.1", parts.port or 5432)
    await proxy.start()
    netloc = f"{parts.username}:{parts.password}@127.0.0.1:{proxy.port}"
    yield proxy, urlunsplit(parts._replace(netloc=netloc))
    await proxy.close()


async def test_outage_loses_no_events(
    migrated: asyncpg.Pool,
    outage_proxy: tuple[OutageProxy, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acceptance test for WP2: a 2-minute DB outage loses no events."""
    # Keep the post-outage wait short; the real cap (60 s) is covered by unit tests.
    monkeypatch.setattr(writer_module, "MAX_BACKOFF", 5)
    proxy, dsn = outage_proxy
    pool = await asyncpg.create_pool(dsn=dsn, min_size=1, max_size=2)
    exporter = TimescaleExporter(pool=pool, batch_size=100, flush_interval=0.2)
    await exporter.start()

    produced = 0
    states_seen: set[WriterState] = set()
    stop_producing = asyncio.Event()

    async def produce() -> None:
        nonlocal produced
        base = datetime.now(UTC)
        while not stop_producing.is_set():
            item = sc(f"sensor.s{produced % 10}", str(produced), seq=produced, base=base)
            assert exporter.enqueue(item)
            produced += 1
            states_seen.add(exporter.state)
            await asyncio.sleep(0.05)

    producer = asyncio.create_task(produce())
    try:
        await asyncio.sleep(2)
        proxy.cut()
        await asyncio.sleep(OUTAGE_SECONDS)
        assert exporter.queue_size > 0
        proxy.restore()
        await asyncio.sleep(2)
        stop_producing.set()
        await producer

        async with asyncio.timeout(60):
            await exporter.flush()  # returns once the queue is written
        assert exporter.queue_size == 0
        assert exporter.state == WriterState.CONNECTED
    finally:
        stop_producing.set()
        await exporter.stop()
        await pool.close()

    assert WriterState.RETRYING in states_seen
    if OUTAGE_SECONDS > writer_module.DISCONNECTED_AFTER:
        assert WriterState.DISCONNECTED in states_seen
    assert exporter.stats.total_dropped == 0
    assert exporter.stats.total_dead_lettered == 0
    async with migrated.acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ha_states") == produced
    # A cut can land after PostgreSQL committed a batch but before the reply
    # arrived: the retry then counts those rows as duplicates (ON CONFLICT DO
    # NOTHING). Every row is counted exactly once, as inserted or duplicate.
    assert exporter.stats.total_writes + exporter.stats.total_duplicates == produced
