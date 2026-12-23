"""Tests for the lifecycle markers and the startup snapshot (WP6)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from homeassistant.const import (
    EVENT_HOMEASSISTANT_FINAL_WRITE,
    EVENT_HOMEASSISTANT_STARTED,
    EVENT_HOMEASSISTANT_STOP,
    __version__ as HA_VERSION,
)
from homeassistant.core import CoreState, HomeAssistant
from homeassistant.loader import async_get_integration
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter import lifecycle as lifecycle_module
from custom_components.timescaledb_exporter.const import DOMAIN, Origin
from custom_components.timescaledb_exporter.db.sql import LAST_STATE_BETWEEN_SQL
from custom_components.timescaledb_exporter.db.writer import (
    LifecycleEvent,
    QueueItem,
    StateChange,
    TimescaleExporter,
)
from custom_components.timescaledb_exporter.lifecycle import LifecycleTracker
from custom_components.timescaledb_exporter.spool import decode_item

CONNECTION = "custom_components.timescaledb_exporter.db.connection"
WRITER = "custom_components.timescaledb_exporter.db.writer"
LAST_EVENT_TIME = datetime(2026, 1, 1, tzinfo=UTC)


def _events(items: list[QueueItem]) -> list[str]:
    return [item.event for item in items if isinstance(item, LifecycleEvent)]


def _spooled(directory: str) -> list[QueueItem]:
    return [
        decode_item(line)
        for path in sorted(Path(directory).glob("seg-*.jsonl"))
        for line in path.read_text(encoding="utf-8").splitlines()
    ]


# ── Through the integration, with the database down ─────────────────────────


@pytest.fixture
def config_entry(mock_config_data: dict, mock_options: dict) -> MockConfigEntry:
    return MockConfigEntry(domain=DOMAIN, data=mock_config_data, options=mock_options)


@pytest.fixture
def db_down() -> Iterator[None]:
    """Keep the database unreachable, so everything stays queued."""
    with (
        patch(f"{CONNECTION}.create_pool", AsyncMock(side_effect=OSError("refused"))),
        patch(f"{CONNECTION}.backoff_delay", return_value=0.01),
        patch(f"{WRITER}.STOP_DRAIN_TIMEOUT", 0),
    ):
        yield


async def _setup(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    if hass.config_entries.async_get_entry(entry.entry_id) is None:
        entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()


async def _unload(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_markers_of_a_full_run(
    hass: HomeAssistant,
    config_entry: MockConfigEntry,
    db_down: None,
    isolated_spool_directory: str,
) -> None:
    """STOP then FINAL_WRITE with the DB down: everything is in the spool, once."""
    hass.set_state(CoreState.not_running)
    await _setup(hass, config_entry)
    queue = config_entry.runtime_data.exporter._queue
    assert _events(list(queue)) == ["exporter_start"]
    start = queue[0]
    integration = await async_get_integration(hass, DOMAIN)
    assert start.detail == {"version": str(integration.version)}
    assert start.ha_version == HA_VERSION

    hass.set_state(CoreState.running)
    hass.bus.async_fire(EVENT_HOMEASSISTANT_STARTED)
    await hass.async_block_till_done()
    assert _events(list(queue)) == ["exporter_start", "ha_started"]

    for i in range(5):
        hass.states.async_set(f"sensor.final_{i}", str(i))
    hass.bus.async_fire(EVENT_HOMEASSISTANT_STOP)
    hass.bus.async_fire(EVENT_HOMEASSISTANT_FINAL_WRITE)
    await hass.async_block_till_done()

    expected = ["exporter_start", "ha_started", "ha_stop", "exporter_stop"]
    spooled = _spooled(isolated_spool_directory)
    assert _events(spooled) == expected
    states = {item.entity_id for item in spooled if isinstance(item, StateChange)}
    assert {f"sensor.final_{i}" for i in range(5)} <= states
    stats = config_entry.runtime_data.exporter.stats
    assert stats.total_dropped == 0
    assert stats.total_spooled == len(spooled)

    # An unload after the final write doesn't run the sequence again.
    await _unload(hass, config_entry)
    assert _events(_spooled(isolated_spool_directory)) == expected


async def test_unload_records_exporter_stop_and_removes_the_listeners(
    hass: HomeAssistant,
    config_entry: MockConfigEntry,
    db_down: None,
    isolated_spool_directory: str,
) -> None:
    """After an unload, Home Assistant starting or stopping records nothing."""
    hass.set_state(CoreState.not_running)
    await _setup(hass, config_entry)
    await _unload(hass, config_entry)
    with patch.object(TimescaleExporter, "enqueue") as enqueue:
        hass.bus.async_fire(EVENT_HOMEASSISTANT_STARTED)
        hass.bus.async_fire(EVENT_HOMEASSISTANT_STOP)
        hass.bus.async_fire(EVENT_HOMEASSISTANT_FINAL_WRITE)
        await hass.async_block_till_done()
    enqueue.assert_not_called()
    assert _events(_spooled(isolated_spool_directory)) == ["exporter_start", "exporter_stop"]


async def test_reload_while_running_records_ha_started_and_snapshots(
    hass: HomeAssistant, config_entry: MockConfigEntry, db_down: None
) -> None:
    """With Home Assistant already running, the snapshot is taken at setup."""
    hass.states.async_set("sensor.before", "1")
    await _setup(hass, config_entry)
    queue = list(config_entry.runtime_data.exporter._queue)
    assert _events(queue) == ["exporter_start", "ha_started"]
    rows = [i for i in queue if isinstance(i, StateChange) and i.entity_id == "sensor.before"]
    assert [(r.origin, r.is_state_change) for r in rows] == [(Origin.SNAPSHOT, None)]


@pytest.mark.parametrize("ignore", [False, True])
async def test_startup_noise_option(
    hass: HomeAssistant, config_entry: MockConfigEntry, db_down: None, ignore: bool
) -> None:
    """The option (off by default) drops initial unavailable states until started."""
    hass.set_state(CoreState.not_running)
    await _setup(hass, config_entry)
    if ignore:  # read when each event arrives: no reload needed
        hass.config_entries.async_update_entry(
            config_entry, options={**config_entry.options, "ignore_startup_unavailable": True}
        )
    queue = config_entry.runtime_data.exporter._queue

    def live(entity_id: str) -> list[str | None]:
        return [
            i.state
            for i in queue
            if isinstance(i, StateChange) and i.entity_id == entity_id and i.origin == Origin.LIVE
        ]

    hass.states.async_set("sensor.noise", "unavailable")
    hass.states.async_set("sensor.noise", "20")
    await hass.async_block_till_done()
    assert live("sensor.noise") == (["20"] if ignore else ["unavailable", "20"])

    hass.set_state(CoreState.running)
    hass.bus.async_fire(EVENT_HOMEASSISTANT_STARTED)
    await hass.async_block_till_done()
    hass.states.async_set("sensor.late", "unavailable")
    await hass.async_block_till_done()
    assert live("sensor.late") == ["unavailable"]


# ── LifecycleTracker on its own ─────────────────────────────────────────────


class FakeSpool:
    pending_records = 0


@pytest.fixture
def exporter() -> TimescaleExporter:
    return TimescaleExporter(pool=None, excluded_domains=["automation"])


@pytest.fixture
def spool() -> FakeSpool:
    return FakeSpool()


@pytest.fixture
def tracker(
    hass: HomeAssistant,
    exporter: TimescaleExporter,
    spool: FakeSpool,
    monkeypatch: pytest.MonkeyPatch,
) -> LifecycleTracker:
    monkeypatch.setattr(lifecycle_module, "SPOOL_POLL", 0.01)
    monkeypatch.setattr(lifecycle_module, "backoff_delay", lambda attempt: 0)
    entry = MockConfigEntry(domain=DOMAIN)
    entry.add_to_hass(hass)
    tracker = LifecycleTracker(hass, entry, exporter, spool)  # type: ignore[arg-type]
    tracker.spool_loaded.set()
    return tracker


async def test_snapshot_has_one_row_per_included_entity(
    hass: HomeAssistant,
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every chunk is queued, with each state's own last_updated."""
    monkeypatch.setattr(lifecycle_module, "SNAPSHOT_CHUNK", 3)
    for i in range(10):
        hass.states.async_set(f"sensor.s{i}", str(i), {"i": i})
    hass.states.async_set("automation.excluded", "on")

    tracker.async_start("1.2.3")
    async with asyncio.timeout(5):
        await tracker._snapshot_task

    rows = [i for i in exporter._queue if isinstance(i, StateChange)]
    assert sorted(r.entity_id for r in rows) == [f"sensor.s{i}" for i in range(10)]
    for row in rows:
        state = hass.states.get(row.entity_id)
        assert row.time == state.last_updated
        assert row.state == state.state
        assert row.attributes == state.attributes
        assert row.origin is Origin.SNAPSHOT
        assert row.is_state_change is None


async def test_stop_cancels_the_snapshot(
    hass: HomeAssistant,
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing is queued once stop() has returned."""
    monkeypatch.setattr(lifecycle_module, "SNAPSHOT_CHUNK", 1)
    for i in range(50):
        hass.states.async_set(f"sensor.s{i}", str(i))
    tracker.async_start("1.2.3")
    await tracker.stop()
    size = exporter.queue_size
    assert size < 50
    await asyncio.sleep(0.01)
    assert exporter.queue_size == size


def _previous_run(conn: AsyncMock, event: str | None, last_state: datetime | None = None) -> None:
    conn.fetchrow.return_value = (
        None if event is None else {"time": LAST_EVENT_TIME, "event": event}
    )
    conn.fetchval.return_value = last_state


async def _check(tracker: LifecycleTracker, pool: MagicMock) -> None:
    await tracker.async_on_ready(pool)
    async with asyncio.timeout(5):
        await tracker._unclean_check_task


@pytest.mark.parametrize("last_event", ["exporter_start", "ha_started", "unclean_shutdown"])
async def test_unclean_shutdown_is_detected_once(
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
    last_event: str,
) -> None:
    last_state = LAST_EVENT_TIME + timedelta(hours=3)
    _previous_run(mock_conn, last_event, last_state)
    tracker.async_start("1.2.3")
    await _check(tracker, mock_pool)
    await _check(tracker, mock_pool)  # READY again, e.g. after a re-migration

    unclean = [
        i
        for i in exporter._queue
        if isinstance(i, LifecycleEvent) and i.event == "unclean_shutdown"
    ]
    assert [i.detail for i in unclean] == [
        {
            "last_event": last_event,
            "last_event_time": LAST_EVENT_TIME.isoformat(),
            "last_state_time": last_state.isoformat(),
        }
    ]
    # Only what's from before this run counts.
    assert mock_conn.fetchrow.await_args.args[1] == tracker.started_at
    mock_conn.fetchval.assert_awaited_once_with(
        LAST_STATE_BETWEEN_SQL, LAST_EVENT_TIME, tracker.started_at
    )


@pytest.mark.parametrize("last_event", ["ha_stop", "exporter_stop", None])
async def test_clean_shutdown_or_first_run_records_nothing(
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
    last_event: str | None,
) -> None:
    _previous_run(mock_conn, last_event)
    tracker.async_start("1.2.3")
    await _check(tracker, mock_pool)
    assert "unclean_shutdown" not in _events(list(exporter._queue))


async def test_unclean_check_waits_for_the_spool(
    tracker: LifecycleTracker, spool: FakeSpool, mock_pool: MagicMock, mock_conn: AsyncMock
) -> None:
    """The previous run's stop markers may still be in the spool."""
    _previous_run(mock_conn, "exporter_stop")
    tracker.spool_loaded.clear()
    tracker.async_start("1.2.3")
    await tracker.async_on_ready(mock_pool)
    await asyncio.sleep(0.03)
    mock_conn.fetchrow.assert_not_awaited()

    spool.pending_records = 3
    tracker.spool_loaded.set()
    await asyncio.sleep(0.03)
    mock_conn.fetchrow.assert_not_awaited()

    spool.pending_records = 0
    await _check(tracker, mock_pool)
    mock_conn.fetchrow.assert_awaited_once()


async def test_unclean_check_is_retried(
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
) -> None:
    mock_conn.fetchrow.side_effect = [
        OSError("connection lost"),
        {"time": LAST_EVENT_TIME, "event": "ha_started"},
    ]
    mock_conn.fetchval.return_value = None
    tracker.async_start("1.2.3")
    await _check(tracker, mock_pool)
    unclean = [i for i in exporter._queue if getattr(i, "event", None) == "unclean_shutdown"]
    assert len(unclean) == 1
    assert unclean[0].detail["last_state_time"] is None
