"""Tests for the TimescaleDB Exporter sensor platform."""

from __future__ import annotations

from datetime import UTC, datetime
import json
from pathlib import Path
from unittest.mock import MagicMock

from homeassistant.components.sensor import SensorDeviceClass, SensorStateClass
from homeassistant.const import PERCENTAGE, EntityCategory, UnitOfInformation
from homeassistant.helpers.device_registry import DeviceEntryType
import pytest

from custom_components.timescaledb_exporter.const import (
    DOMAIN,
    ExporterStatus,
    SupervisorState,
    WriterState,
)
from custom_components.timescaledb_exporter.db.writer import ExporterStats
from custom_components.timescaledb_exporter.sensor import (
    SENSOR_DESCRIPTIONS,
    TimescaleDBExporterStatusSensor,
    TimescaleDBStatsSensor,
)


def _strings(name: str) -> dict:
    root = Path(__file__).parents[1] / "custom_components" / "timescaledb_exporter"
    return json.loads((root / name).read_text())


@pytest.fixture
def mock_entry() -> MagicMock:
    """Create a mock config entry with runtime data."""
    entry = MagicMock()
    entry.entry_id = "test_entry_id_123"

    exporter = MagicMock()
    exporter.stats = ExporterStats()
    exporter.queue_size = 0
    exporter.state = WriterState.CONNECTED

    runtime = MagicMock()
    runtime.exporter = exporter
    runtime.supervisor.state = SupervisorState.READY
    runtime.supervisor.unreachable_for = None
    runtime.spool.pending_records = 0
    runtime.spool.size_bytes = 0
    runtime.backfill.backfill_phase = None
    runtime.backfill.backfill_progress = None

    entry.runtime_data = runtime
    return entry


# ---------------------------------------------------------------------------
# Status sensor
# ---------------------------------------------------------------------------


class TestStatusSensor:
    """Tests for TimescaleDBExporterStatusSensor."""

    def test_unique_id(self, mock_entry: MagicMock) -> None:
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        assert sensor.unique_id == "test_entry_id_123_status"

    def test_device_info(self, mock_entry: MagicMock) -> None:
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        assert sensor.device_info is not None
        assert (DOMAIN, "test_entry_id_123") in sensor.device_info["identifiers"]
        assert sensor.device_info["entry_type"] is DeviceEntryType.SERVICE

    def test_entity_category_diagnostic(self, mock_entry: MagicMock) -> None:
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        assert sensor.entity_category is EntityCategory.DIAGNOSTIC

    def test_icon(self, mock_entry: MagicMock) -> None:
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        assert sensor.icon == "mdi:database-export"

    def test_state_ok(self, mock_entry: MagicMock) -> None:
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        assert sensor.native_value == "ok"

    @pytest.mark.parametrize(
        ("supervisor", "unreachable_for", "writer", "expected"),
        [
            (SupervisorState.CONNECTING, 5, WriterState.STARTING, "starting"),
            (SupervisorState.CONNECTING, 60, WriterState.STARTING, "disconnected"),
            (SupervisorState.MIGRATING, None, WriterState.STARTING, "migrating"),
            (SupervisorState.MIGRATING, 60, WriterState.STARTING, "disconnected"),
            (SupervisorState.AUTH_FAILED, None, WriterState.STARTING, "auth_failed"),
            (SupervisorState.READY, None, WriterState.STARTING, "starting"),
            (SupervisorState.READY, None, WriterState.CONNECTED, "ok"),
            (SupervisorState.READY, None, WriterState.RETRYING, "retrying"),
            (SupervisorState.READY, None, WriterState.DISCONNECTED, "disconnected"),
        ],
    )
    def test_state_from_supervisor_and_writer(
        self, mock_entry: MagicMock, supervisor, unreachable_for, writer, expected: str
    ) -> None:
        runtime = mock_entry.runtime_data
        runtime.supervisor.state = supervisor
        runtime.supervisor.unreachable_for = unreachable_for
        runtime.exporter.state = writer
        assert TimescaleDBExporterStatusSensor(mock_entry).native_value == expected

    async def test_error_for_one_poll_after_a_dead_letter(self, mock_entry: MagicMock) -> None:
        """Home Assistant reads the state after async_update(): the error must survive it."""
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        stats = mock_entry.runtime_data.exporter.stats
        stats.total_errors = 5  # retried errors alone aren't an error state
        await sensor.async_update()
        assert sensor.native_value == "ok"
        stats.total_dead_lettered = 1
        await sensor.async_update()
        assert sensor.native_value == "error"
        await sensor.async_update()
        assert sensor.native_value == "ok"

    async def test_connection_problem_wins_over_error(self, mock_entry: MagicMock) -> None:
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        mock_entry.runtime_data.exporter.stats.total_dead_lettered = 1
        mock_entry.runtime_data.exporter.state = WriterState.RETRYING
        await sensor.async_update()
        assert sensor.native_value == "retrying"

    def test_enum_options_are_translated(self, mock_entry: MagicMock) -> None:
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        assert sensor.device_class is SensorDeviceClass.ENUM
        assert sensor.options == [status.value for status in ExporterStatus]
        states = _strings("strings.json")["entity"]["sensor"]["status"]["state"]
        assert set(states) == set(sensor.options)

    def test_state_disconnected_when_no_runtime(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data = None
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        assert sensor.native_value == "disconnected"

    async def test_async_update_noop_without_runtime(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data = None
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        await sensor.async_update()  # Should not raise

    def test_attributes(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data.backfill.backfill_phase = "copy"
        mock_entry.runtime_data.spool.pending_records = 12
        sensor = TimescaleDBExporterStatusSensor(mock_entry)
        assert sensor.extra_state_attributes == {"backfill_phase": "copy", "spool_pending": 12}
        mock_entry.runtime_data = None
        assert sensor.extra_state_attributes is None


# ---------------------------------------------------------------------------
# Stats sensors (description-driven)
# ---------------------------------------------------------------------------


class TestStatsSensors:
    """Tests for TimescaleDBStatsSensor entities."""

    def test_all_descriptions_create_sensors(self, mock_entry: MagicMock) -> None:
        """Every description produces a valid sensor."""
        for desc in SENSOR_DESCRIPTIONS:
            sensor = TimescaleDBStatsSensor(mock_entry, desc)
            assert sensor.unique_id == f"test_entry_id_123_{desc.key}"
            assert sensor.entity_category is EntityCategory.DIAGNOSTIC
            assert sensor.has_entity_name is True

    def test_device_info_shared(self, mock_entry: MagicMock) -> None:
        """All stats sensors share the same device."""
        sensors = [TimescaleDBStatsSensor(mock_entry, d) for d in SENSOR_DESCRIPTIONS]
        device_ids = {tuple(sorted(s.device_info["identifiers"])) for s in sensors}
        assert len(device_ids) == 1

    # -- Counter sensors (TOTAL_INCREASING) --

    @pytest.mark.parametrize(
        "key",
        [
            "total_writes",
            "total_errors",
            "total_retries",
            "total_dropped",
            "total_duplicates",
            "total_dead_lettered",
            "total_spooled",
            "total_replayed",
        ],
    )
    def test_counter_state_class(self, mock_entry: MagicMock, key: str) -> None:
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == key)
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.state_class is SensorStateClass.TOTAL_INCREASING

    def test_total_writes_value(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data.exporter.stats.total_writes = 42
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "total_writes")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.native_value == 42

    def test_total_errors_value(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data.exporter.stats.total_errors = 7
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "total_errors")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.native_value == 7

    def test_total_retries_value(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data.exporter.stats.total_retries = 3
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "total_retries")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.native_value == 3

    def test_total_dropped_value(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data.exporter.stats.total_dropped = 10
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "total_dropped")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.native_value == 10

    # -- Gauge sensors (MEASUREMENT) --

    @pytest.mark.parametrize(
        "key",
        ["queue_size", "queue_high_watermark", "spool_pending", "spool_size", "backfill_progress"],
    )
    def test_gauge_state_class(self, mock_entry: MagicMock, key: str) -> None:
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == key)
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.state_class is SensorStateClass.MEASUREMENT

    def test_queue_size_value(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data.exporter.queue_size = 15
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "queue_size")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.native_value == 15

    def test_queue_high_watermark_value(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data.exporter.stats.queue_high_watermark = 200
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "queue_high_watermark")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.native_value == 200

    @pytest.mark.parametrize(
        "key", ["total_duplicates", "total_dead_lettered", "total_spooled", "total_replayed"]
    )
    def test_writer_counter_value(self, mock_entry: MagicMock, key: str) -> None:
        setattr(mock_entry.runtime_data.exporter.stats, key, 9)
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == key)
        assert TimescaleDBStatsSensor(mock_entry, desc).native_value == 9

    def test_spool_and_backfill_values(self, mock_entry: MagicMock) -> None:
        runtime = mock_entry.runtime_data
        runtime.spool.pending_records = 7
        runtime.spool.size_bytes = 3 * 1048576 // 2
        runtime.backfill.backfill_progress = 42.5
        sensors = {
            d.key: TimescaleDBStatsSensor(mock_entry, d)
            for d in SENSOR_DESCRIPTIONS
            if d.key in ("spool_pending", "spool_size", "backfill_progress")
        }
        assert sensors["spool_pending"].native_value == 7
        assert sensors["spool_size"].native_value == 1.5
        assert sensors["spool_size"].device_class is SensorDeviceClass.DATA_SIZE
        assert sensors["spool_size"].native_unit_of_measurement == UnitOfInformation.MEBIBYTES
        assert sensors["backfill_progress"].native_value == 42.5
        assert sensors["backfill_progress"].native_unit_of_measurement == PERCENTAGE

    def test_every_sensor_is_translated(self) -> None:
        strings = _strings("strings.json")
        assert strings == _strings("translations/en.json")
        assert {d.translation_key for d in SENSOR_DESCRIPTIONS} | {"status"} == set(
            strings["entity"]["sensor"]
        )

    # -- Timestamp sensor --

    def test_last_flush_at_device_class(self, mock_entry: MagicMock) -> None:
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "last_flush_at")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.device_class is SensorDeviceClass.TIMESTAMP

    def test_last_flush_at_value(self, mock_entry: MagicMock) -> None:
        ts = datetime(2026, 3, 18, 12, 0, 0, tzinfo=UTC)
        mock_entry.runtime_data.exporter.stats.last_flush_at = ts
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "last_flush_at")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.native_value == ts

    def test_last_flush_at_none_before_first_flush(self, mock_entry: MagicMock) -> None:
        desc = next(d for d in SENSOR_DESCRIPTIONS if d.key == "last_flush_at")
        sensor = TimescaleDBStatsSensor(mock_entry, desc)
        assert sensor.native_value is None

    # -- No runtime --

    def test_value_none_when_no_runtime(self, mock_entry: MagicMock) -> None:
        mock_entry.runtime_data = None
        for desc in SENSOR_DESCRIPTIONS:
            sensor = TimescaleDBStatsSensor(mock_entry, desc)
            assert sensor.native_value is None, f"{desc.key} should be None without runtime"
