"""The TimescaleDB Exporter integration."""

from __future__ import annotations

import logging

import asyncpg
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant

from .const import (
    CONF_BATCH_SIZE,
    CONF_EXCLUDED_DOMAINS,
    CONF_EXCLUDED_ENTITY_GLOBS,
    CONF_FLUSH_INTERVAL,
    DEFAULT_BATCH_SIZE,
    DEFAULT_FLUSH_INTERVAL,
    DOMAIN,  # noqa: F401 - used by HA integration loader
)
from .db import TimescaleExporter
from .db.connection import ConnectionSupervisor
from .listener import async_setup_listener

_LOGGER = logging.getLogger(__name__)

PLATFORMS: list[Platform] = [Platform.SENSOR]


type TimescaleDBExporterConfigEntry = ConfigEntry[TimescaleExporterRuntimeData]


class TimescaleExporterRuntimeData:
    """Runtime data stored on the config entry."""

    def __init__(
        self,
        exporter: TimescaleExporter,
        supervisor: ConnectionSupervisor,
    ) -> None:
        """Initialize runtime data."""
        self.exporter = exporter
        self.supervisor = supervisor

    @property
    def pool(self) -> asyncpg.Pool | None:
        """Return the connection pool, or None while the database isn't connected."""
        return self.supervisor.pool


async def async_setup_entry(hass: HomeAssistant, entry: TimescaleDBExporterConfigEntry) -> bool:
    """Set up TimescaleDB Exporter from a config entry.

    Never waits for the database: events are queued from the start, and the
    connection supervisor connects and migrates in the background (WP3).
    """
    options = entry.options

    # 1. The exporter starts without a pool (STARTING) and only queues.
    def _request_remigrate() -> None:
        supervisor.request_remigrate()

    exporter = TimescaleExporter(
        pool=None,
        batch_size=options.get(CONF_BATCH_SIZE, DEFAULT_BATCH_SIZE),
        flush_interval=options.get(CONF_FLUSH_INTERVAL, DEFAULT_FLUSH_INTERVAL),
        excluded_entity_globs=options.get(CONF_EXCLUDED_ENTITY_GLOBS, []),
        excluded_domains=options.get(CONF_EXCLUDED_DOMAINS, []),
        on_undefined_table=_request_remigrate,
    )
    supervisor = ConnectionSupervisor(hass, entry, exporter)
    await exporter.start()
    entry.runtime_data = TimescaleExporterRuntimeData(exporter=exporter, supervisor=supervisor)

    # 2. Cleanup, in order: stop the supervisor, drain the writer, close the pool.
    #    on_unload callbacks run last-registered first, so registering this
    #    before the listener removes the listener before the writer drains.
    async def _async_shutdown() -> None:
        await supervisor.stop()
        await exporter.stop()
        await supervisor.close()

    entry.async_on_unload(_async_shutdown)

    # 3. Capture state changes immediately.
    entry.async_on_unload(async_setup_listener(hass, exporter))
    entry.async_on_unload(entry.add_update_listener(_async_options_updated))

    # 4. Connect, migrate and apply policies in the background.
    supervisor.start()

    # 5. Forward the sensor platform.
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    _LOGGER.info("TimescaleDB Exporter started; connecting to the database in the background")
    return True


async def _async_options_updated(
    hass: HomeAssistant, entry: TimescaleDBExporterConfigEntry
) -> None:
    """Handle options update — update exporter filters and DB policies."""
    runtime: TimescaleExporterRuntimeData = entry.runtime_data
    options = entry.options

    runtime.exporter.update_filters(
        excluded_entity_globs=options.get(CONF_EXCLUDED_ENTITY_GLOBS, []),
        excluded_domains=options.get(CONF_EXCLUDED_DOMAINS, []),
    )

    # Policies are applied now if the database is ready; otherwise the next
    # migration cycle applies the current options.
    try:
        if not await runtime.supervisor.async_apply_policies():
            _LOGGER.debug("Database not ready; policies will be applied once it is")
    except Exception:
        _LOGGER.exception("Failed to apply updated policies to TimescaleDB")

    _LOGGER.debug("Exporter options updated (filters + policies)")


async def async_unload_entry(hass: HomeAssistant, entry: TimescaleDBExporterConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    # Cleanup callbacks registered via entry.async_on_unload() are called automatically
    _LOGGER.info("TimescaleDB Exporter unloaded")
    return unload_ok
