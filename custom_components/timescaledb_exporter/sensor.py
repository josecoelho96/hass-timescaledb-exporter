"""Sensor platform for TimescaleDB Exporter integration."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
import logging
from typing import TYPE_CHECKING, Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
    SensorStateClass,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import PERCENTAGE, EntityCategory, UnitOfInformation
from homeassistant.core import HomeAssistant
from homeassistant.helpers.device_registry import DeviceEntryType, DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DOMAIN, ExporterStatus, SupervisorState, WriterState
from .db.writer import DISCONNECTED_AFTER

if TYPE_CHECKING:
    from . import TimescaleExporterRuntimeData

_LOGGER = logging.getLogger(__name__)

SCAN_INTERVAL = timedelta(seconds=30)


@dataclass(frozen=True, kw_only=True)
class TimescaleDBSensorEntityDescription(SensorEntityDescription):
    """Describes a TimescaleDB Exporter sensor entity."""

    value_fn: Callable[[TimescaleExporterRuntimeData], Any]


SENSOR_DESCRIPTIONS: tuple[TimescaleDBSensorEntityDescription, ...] = (
    TimescaleDBSensorEntityDescription(
        key="total_writes",
        translation_key="total_writes",
        state_class=SensorStateClass.TOTAL_INCREASING,
        icon="mdi:database-arrow-up",
        value_fn=lambda r: r.exporter.stats.total_writes,
    ),
    TimescaleDBSensorEntityDescription(
        key="total_errors",
        translation_key="total_errors",
        state_class=SensorStateClass.TOTAL_INCREASING,
        icon="mdi:alert-circle",
        value_fn=lambda r: r.exporter.stats.total_errors,
    ),
    TimescaleDBSensorEntityDescription(
        key="total_retries",
        translation_key="total_retries",
        state_class=SensorStateClass.TOTAL_INCREASING,
        icon="mdi:refresh",
        value_fn=lambda r: r.exporter.stats.total_retries,
    ),
    TimescaleDBSensorEntityDescription(
        key="total_dropped",
        translation_key="total_dropped",
        state_class=SensorStateClass.TOTAL_INCREASING,
        icon="mdi:package-down",
        value_fn=lambda r: r.exporter.stats.total_dropped,
    ),
    TimescaleDBSensorEntityDescription(
        key="queue_size",
        translation_key="queue_size",
        state_class=SensorStateClass.MEASUREMENT,
        icon="mdi:tray-full",
        value_fn=lambda r: r.exporter.queue_size,
    ),
    TimescaleDBSensorEntityDescription(
        key="queue_high_watermark",
        translation_key="queue_high_watermark",
        state_class=SensorStateClass.MEASUREMENT,
        icon="mdi:waves-arrow-up",
        value_fn=lambda r: r.exporter.stats.queue_high_watermark,
    ),
    TimescaleDBSensorEntityDescription(
        key="last_flush_at",
        translation_key="last_flush_at",
        device_class=SensorDeviceClass.TIMESTAMP,
        value_fn=lambda r: r.exporter.stats.last_flush_at,
    ),
    TimescaleDBSensorEntityDescription(
        key="total_duplicates",
        translation_key="total_duplicates",
        state_class=SensorStateClass.TOTAL_INCREASING,
        icon="mdi:content-duplicate",
        value_fn=lambda r: r.exporter.stats.total_duplicates,
    ),
    TimescaleDBSensorEntityDescription(
        key="total_dead_lettered",
        translation_key="total_dead_lettered",
        state_class=SensorStateClass.TOTAL_INCREASING,
        icon="mdi:email-off",
        value_fn=lambda r: r.exporter.stats.total_dead_lettered,
    ),
    TimescaleDBSensorEntityDescription(
        key="total_spooled",
        translation_key="total_spooled",
        state_class=SensorStateClass.TOTAL_INCREASING,
        icon="mdi:content-save-move",
        value_fn=lambda r: r.exporter.stats.total_spooled,
    ),
    TimescaleDBSensorEntityDescription(
        key="total_replayed",
        translation_key="total_replayed",
        state_class=SensorStateClass.TOTAL_INCREASING,
        icon="mdi:history",
        value_fn=lambda r: r.exporter.stats.total_replayed,
    ),
    # From the spool itself: the writer's stats don't count what an earlier run
    # left on disk until the writer next uses the spool.
    TimescaleDBSensorEntityDescription(
        key="spool_pending",
        translation_key="spool_pending",
        state_class=SensorStateClass.MEASUREMENT,
        icon="mdi:tray-arrow-down",
        value_fn=lambda r: r.spool.pending_records,
    ),
    TimescaleDBSensorEntityDescription(
        key="spool_size",
        translation_key="spool_size",
        device_class=SensorDeviceClass.DATA_SIZE,
        state_class=SensorStateClass.MEASUREMENT,
        native_unit_of_measurement=UnitOfInformation.MEBIBYTES,
        suggested_display_precision=1,
        value_fn=lambda r: round(r.spool.size_bytes / 1048576, 3),
    ),
    TimescaleDBSensorEntityDescription(
        key="backfill_progress",
        translation_key="backfill_progress",
        state_class=SensorStateClass.MEASUREMENT,
        native_unit_of_measurement=PERCENTAGE,
        suggested_display_precision=1,
        icon="mdi:database-sync",
        value_fn=lambda r: r.backfill.backfill_progress,
    ),
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up TimescaleDB Exporter sensors from a config entry."""
    entities: list[SensorEntity] = [TimescaleDBExporterStatusSensor(entry)]
    entities.extend(
        TimescaleDBStatsSensor(entry, description) for description in SENSOR_DESCRIPTIONS
    )
    async_add_entities(entities)


class _TimescaleDBSensorBase(SensorEntity):
    """Shared base for all TimescaleDB Exporter sensors."""

    _attr_has_entity_name = True
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, entry: ConfigEntry) -> None:
        """Initialize common attributes."""
        self._entry = entry
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, entry.entry_id)},
            name="TimescaleDB Exporter",
            entry_type=DeviceEntryType.SERVICE,
        )


def _connection_status(runtime: TimescaleExporterRuntimeData) -> ExporterStatus:
    """Combine the supervisor and writer states (OK: writing works)."""
    supervisor, writer = runtime.supervisor, runtime.exporter
    if supervisor.state == SupervisorState.AUTH_FAILED:
        return ExporterStatus.AUTH_FAILED
    if (supervisor.unreachable_for or 0) >= DISCONNECTED_AFTER:
        return ExporterStatus.DISCONNECTED
    if supervisor.state == SupervisorState.MIGRATING:
        return ExporterStatus.MIGRATING
    if supervisor.state != SupervisorState.READY:
        return ExporterStatus.STARTING
    return {
        WriterState.STARTING: ExporterStatus.STARTING,
        WriterState.CONNECTED: ExporterStatus.OK,
        WriterState.RETRYING: ExporterStatus.RETRYING,
        WriterState.DISCONNECTED: ExporterStatus.DISCONNECTED,
    }[writer.state]


class TimescaleDBExporterStatusSensor(_TimescaleDBSensorBase):
    """Sensor showing the health status of the TimescaleDB exporter."""

    _attr_translation_key = "status"
    _attr_icon = "mdi:database-export"
    _attr_device_class = SensorDeviceClass.ENUM

    def __init__(self, entry: ConfigEntry) -> None:
        """Initialize the status sensor."""
        super().__init__(entry)
        self._attr_unique_id = f"{entry.entry_id}_status"
        self._attr_options = [status.value for status in ExporterStatus]
        self._dead_lettered_seen = 0
        self._new_dead_letters = False

    @property
    def native_value(self) -> str:
        """Return the current status."""
        runtime = self._entry.runtime_data
        if runtime is None:
            return ExporterStatus.DISCONNECTED.value
        status = _connection_status(runtime)
        if status == ExporterStatus.OK and self._new_dead_letters:
            status = ExporterStatus.ERROR
        return status.value

    @property
    def extra_state_attributes(self) -> dict[str, Any] | None:
        """Return the backfill phase and the number of items on disk."""
        runtime = self._entry.runtime_data
        if runtime is None:
            return None
        return {
            "backfill_phase": runtime.backfill.backfill_phase,
            "spool_pending": runtime.spool.pending_records,
        }

    async def async_update(self) -> None:
        """Check for rows dead-lettered since the last poll.

        Home Assistant reads the state right after this, so the result is kept
        until the next poll.
        """
        runtime = self._entry.runtime_data
        if runtime is not None:
            total = runtime.exporter.stats.total_dead_lettered
            self._new_dead_letters = total > self._dead_lettered_seen
            self._dead_lettered_seen = total


class TimescaleDBStatsSensor(_TimescaleDBSensorBase):
    """Sensor exposing a single exporter statistic."""

    entity_description: TimescaleDBSensorEntityDescription

    def __init__(
        self,
        entry: ConfigEntry,
        description: TimescaleDBSensorEntityDescription,
    ) -> None:
        """Initialize a stats sensor."""
        super().__init__(entry)
        self.entity_description = description
        self._attr_unique_id = f"{entry.entry_id}_{description.key}"

    @property
    def native_value(self) -> int | float | datetime | None:
        """Return the current value of this statistic."""
        runtime = self._entry.runtime_data
        if runtime is None:
            return None
        return self.entity_description.value_fn(runtime)
