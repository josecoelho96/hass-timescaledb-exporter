"""Tests for the lifecycle markers and the startup snapshot (WP6)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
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

from custom_components.timescaledb_exporter import (
    DATA_SHUTDOWN_TASKS,
    lifecycle as lifecycle_module,
)
from custom_components.timescaledb_exporter.const import DOMAIN, Origin, WriterState
from custom_components.timescaledb_exporter.db.sql import (
    LAST_STATE_BETWEEN_SQL,
    RAW_DROPPED_BEFORE_SQL,
    SNAPSHOT_NOT_AGGREGATED_SQL,
    UNCLEAN_RUNS_SQL,
)
from custom_components.timescaledb_exporter.db.writer import (
    LifecycleEvent,
    QueueItem,
    StateChange,
    TimescaleExporter,
)
from custom_components.timescaledb_exporter.lifecycle import LifecycleTracker
from custom_components.timescaledb_exporter.listener import state_change_from_state
from custom_components.timescaledb_exporter.spool import decode_item

CONNECTION = "custom_components.timescaledb_exporter.db.connection"
SPOOL = "custom_components.timescaledb_exporter.spool.DiskSpool"
WRITER = "custom_components.timescaledb_exporter.db.writer"
LAST_EVENT_TIME = datetime(2026, 1, 1, tzinfo=UTC)


def _events(items: list[QueueItem]) -> list[str]:
    markers = [item for item in items if isinstance(item, LifecycleEvent)]
    return [m.event for m in sorted(markers, key=lambda m: m.time)]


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


async def _setup(
    hass: HomeAssistant, entry: MockConfigEntry, *, wait_for_spool: bool = True
) -> None:
    if hass.config_entries.async_get_entry(entry.entry_id) is None:
        entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    if wait_for_spool:  # exporter_start is recorded then
        async with asyncio.timeout(5):
            await entry.runtime_data.lifecycle.spool_loaded.wait()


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
    start = next(i for i in queue if isinstance(i, LifecycleEvent))
    integration = await async_get_integration(hass, DOMAIN)
    run_id = config_entry.runtime_data.lifecycle.run_id
    assert start.detail == {
        "run": run_id,
        "instance": config_entry.entry_id,
        "version": str(integration.version),
        "spool": True,
    }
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
    markers = [item for item in spooled if isinstance(item, LifecycleEvent)]
    assert {item.detail["run"] for item in markers} == {run_id}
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
    hass: HomeAssistant,
    config_entry: MockConfigEntry,
    db_down: None,
    isolated_spool_directory: str,
) -> None:
    """With the DB down, only live rows are spooled: a snapshot could push them out."""
    hass.states.async_set("sensor.before", "1")
    await _setup(hass, config_entry)
    queue = list(config_entry.runtime_data.exporter._queue)
    assert _events(queue) == ["exporter_start", "ha_started"]
    hass.states.async_set("sensor.before", "2")
    await _unload(hass, config_entry)

    states = [i for i in _spooled(isolated_spool_directory) if isinstance(i, StateChange)]
    rows = [r for r in states if r.entity_id == "sensor.before"]
    assert [(r.state, r.origin, r.is_state_change) for r in rows] == [
        ("2", Origin.LIVE, True),
    ]


async def test_run_with_an_unreadable_spool_is_marked(
    hass: HomeAssistant, config_entry: MockConfigEntry, db_down: None
) -> None:
    """Its stop markers may be lost, so the next run must not check it."""
    with patch(f"{SPOOL}.load", AsyncMock(side_effect=OSError("denied"))):
        await _setup(hass, config_entry)
    queue = config_entry.runtime_data.exporter._queue
    start = next(i for i in queue if getattr(i, "event", None) == "exporter_start")
    assert start.detail["spool"] is False
    assert start.time == config_entry.runtime_data.lifecycle.started_at
    await _unload(hass, config_entry)


async def test_setup_waits_for_the_old_run_before_scanning_the_spool(
    hass: HomeAssistant, config_entry: MockConfigEntry, db_down: None
) -> None:
    """An old run still shutting down may not have spooled its leftovers yet."""
    release = asyncio.Event()
    old_run = hass.async_create_background_task(release.wait(), "old run")
    hass.data[DATA_SHUTDOWN_TASKS] = {config_entry.entry_id: {old_run}}
    await _setup(hass, config_entry, wait_for_spool=False)
    lifecycle = config_entry.runtime_data.lifecycle
    await asyncio.sleep(0.05)
    assert not lifecycle.spool_loaded.is_set()

    release.set()
    async with asyncio.timeout(5):
        await lifecycle.spool_loaded.wait()
    await _unload(hass, config_entry)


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
    enabled = True
    load_failed = False
    lost_records = False


@pytest.fixture
def exporter() -> TimescaleExporter:
    exporter = TimescaleExporter(pool=None)
    exporter.state = WriterState.CONNECTED
    return exporter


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
    tracker = LifecycleTracker(
        hass,
        entry,
        exporter,
        spool,  # type: ignore[arg-type]
        lambda entity_id: entity_id.startswith("automation."),
    )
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


async def test_snapshot_waits_for_the_spool_and_the_database(
    hass: HomeAssistant,
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    spool: FakeSpool,
) -> None:
    """Live rows left by an earlier run must be written before their snapshot."""

    def queued() -> int:
        return sum(isinstance(i, StateChange) for i in exporter._queue)

    hass.states.async_set("sensor.a", "1")
    spool.pending_records = 1
    tracker.async_start("1.2.3")
    await asyncio.sleep(0.03)
    assert queued() == 0

    exporter.state = WriterState.STARTING
    spool.pending_records = 0
    await asyncio.sleep(0.03)
    assert queued() == 0

    exporter.state = WriterState.CONNECTED
    async with asyncio.timeout(5):
        await tracker._snapshot_task
    assert queued() == 1


async def test_snapshot_waits_for_the_live_rows_before_it(
    hass: HomeAssistant, exporter: TimescaleExporter, tracker: LifecycleTracker
) -> None:
    """Connected isn't enough: a later outage could spool the live rows still queued."""
    hass.states.async_set("sensor.a", "1")
    state = hass.states.get("sensor.a")
    exporter.enqueue(state_change_from_state(state, is_state_change=False))
    tracker.async_start("1.2.3")
    await asyncio.sleep(0.03)
    assert not exporter.is_queued(lambda i: i.origin == Origin.SNAPSHOT)

    exporter._queue.clear()  # written
    later = datetime.now(UTC) + timedelta(seconds=1)
    exporter.enqueue(StateChange(later, "sensor.b", "1", 1.0, {}, None))  # doesn't hold it up
    async with asyncio.timeout(5):
        await tracker._snapshot_task
    assert exporter.is_queued(lambda i: i.origin == Origin.SNAPSHOT)


@pytest.mark.parametrize("missing", [True, False])
async def test_old_snapshot_states(
    hass: HomeAssistant,
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
    missing: bool,
) -> None:
    """States from before the raw data are left out; the others reach the aggregates."""
    now = datetime.now(UTC)
    ages = {"sensor.dropped": 50, "sensor.old": 20, "sensor.new": 0}
    for entity_id, days in ages.items():
        when = now - timedelta(days=days)
        hass.states.async_set(entity_id, "1", timestamp=when.timestamp())
    old = hass.states.get("sensor.old").last_updated
    answers = {
        RAW_DROPPED_BEFORE_SQL: now - timedelta(days=30),
        SNAPSHOT_NOT_AGGREGATED_SQL: old if missing else None,
    }
    mock_conn.fetch.return_value = []
    mock_conn.fetchval.side_effect = lambda sql, *args: answers[sql]
    exporter.refresh_from = MagicMock()
    tracker.async_start("1.2.3")
    await tracker.async_on_ready(mock_pool)
    async with asyncio.timeout(5):
        while not exporter.is_queued(lambda i: i.entity_id == "sensor.new"):  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    assert not exporter.is_queued(lambda i: i.entity_id == "sensor.dropped")
    assert exporter.is_queued(lambda i: i.entity_id == "sensor.old")
    await asyncio.sleep(0.03)
    exporter.refresh_from.assert_not_called()  # not written yet

    exporter._queue.clear()
    async with asyncio.timeout(5):
        await tracker._snapshot_task
    assert exporter.refresh_from.call_args_list == ([((old,),)] if missing else [])
    assert mock_conn.fetchval.await_args.args[1:] == (["sensor.old"], [old])


async def test_snapshot_respects_the_raw_retention(
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
) -> None:
    mock_conn.fetchval.return_value = None
    assert await tracker._oldest_kept(mock_pool) is None
    exporter.retention_raw_days = 30
    oldest = await tracker._oldest_kept(mock_pool)
    cutoff = datetime.now(UTC) - timedelta(days=30)
    assert timedelta() <= oldest - cutoff <= timedelta(days=1)


async def test_nothing_is_queued_after_stop(
    hass: HomeAssistant,
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lifecycle_module, "SNAPSHOT_CHUNK", 1)
    for i in range(50):
        hass.states.async_set(f"sensor.s{i}", str(i))
    tracker.async_start("1.2.3")
    await tracker.stop()
    size = exporter.queue_size
    await asyncio.sleep(0.01)
    assert exporter.queue_size == size < 50


def _run(run: str, last_event: str = "ha_started", **kwargs: Any) -> dict[str, Any]:
    return {
        "run": run,
        "last_time": LAST_EVENT_TIME,
        "last_event": last_event,
        "next_start": None,
        **kwargs,
    }


async def _check(tracker: LifecycleTracker, pool: MagicMock) -> None:
    await tracker.async_on_ready(pool)
    async with asyncio.timeout(5):
        await tracker._unclean_check_task


def _unclean(exporter: TimescaleExporter) -> list[LifecycleEvent]:
    return [
        i
        for i in exporter._queue
        if isinstance(i, LifecycleEvent) and i.event == "unclean_shutdown"
    ]


async def test_unclean_shutdowns_are_recorded_once(
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
) -> None:
    """Every unreported run gets a row, bounded by the start of the run after it."""
    last_state = LAST_EVENT_TIME + timedelta(hours=3)
    next_start = LAST_EVENT_TIME + timedelta(hours=4)
    mock_conn.fetch.return_value = [_run("a", next_start=next_start), _run("b", "exporter_start")]
    mock_conn.fetchval.side_effect = [last_state, None]
    tracker.async_start("1.2.3")
    await _check(tracker, mock_pool)
    await _check(tracker, mock_pool)  # READY again, e.g. after a re-migration

    mock_conn.fetch.assert_awaited_once_with(
        UNCLEAN_RUNS_SQL, tracker.run_id, tracker._entry.entry_id
    )
    rows = _unclean(exporter)
    assert [r.detail for r in rows] == [
        {
            "run": tracker.run_id,
            "crashed_run": run,
            "last_event": event,
            "last_event_time": LAST_EVENT_TIME.isoformat(),
            "last_state_time": state,
        }
        for run, event, state in (
            ("a", "ha_started", last_state.isoformat()),
            ("b", "exporter_start", None),
        )
    ]
    assert rows[0].time != rows[1].time  # (time, event) is unique
    assert [c.args for c in mock_conn.fetchval.await_args_list] == [
        (LAST_STATE_BETWEEN_SQL, LAST_EVENT_TIME, next_start),
        (LAST_STATE_BETWEEN_SQL, LAST_EVENT_TIME, tracker.started_at),
    ]


async def test_unclean_check_waits_for_the_spool(
    tracker: LifecycleTracker, spool: FakeSpool, mock_pool: MagicMock, mock_conn: AsyncMock
) -> None:
    """The previous run's stop markers may still be in the spool."""
    tracker.spool_loaded.clear()
    tracker.async_start("1.2.3")
    await tracker.async_on_ready(mock_pool)
    await asyncio.sleep(0.03)
    mock_conn.fetch.assert_not_awaited()

    spool.pending_records = 3
    tracker.spool_loaded.set()
    await asyncio.sleep(0.03)
    mock_conn.fetch.assert_not_awaited()

    spool.pending_records = 0
    await _check(tracker, mock_pool)
    mock_conn.fetch.assert_awaited_once()


async def test_unclean_check_is_skipped_if_the_spool_is_unreadable(
    tracker: LifecycleTracker, spool: FakeSpool, mock_pool: MagicMock, mock_conn: AsyncMock
) -> None:
    spool.load_failed = True
    tracker.async_start("1.2.3")
    await _check(tracker, mock_pool)
    mock_conn.fetch.assert_not_awaited()


async def test_unclean_check_is_retried(
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
) -> None:
    mock_conn.fetch.side_effect = [OSError("connection lost"), [_run("a")]]
    mock_conn.fetchval.return_value = None
    tracker.async_start("1.2.3")
    await _check(tracker, mock_pool)
    assert len(_unclean(exporter)) == 1


async def test_lost_spool_records_make_the_result_unknown(
    exporter: TimescaleExporter,
    tracker: LifecycleTracker,
    spool: FakeSpool,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
) -> None:
    """The stop marker may have been in the part that can't be read."""
    spool.lost_records = True
    mock_conn.fetch.return_value = [_run("a")]
    mock_conn.fetchval.return_value = None
    tracker.async_start("1.2.3")
    await _check(tracker, mock_pool)
    assert _unclean(exporter) == []
    unknown = next(i for i in exporter._queue if i.event == "shutdown_unknown")
    assert unknown.detail["crashed_run"] == "a"
