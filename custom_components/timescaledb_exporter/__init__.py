"""The TimescaleDB Exporter integration."""

from __future__ import annotations

import asyncio
import logging

import asyncpg
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_FINAL_WRITE, Platform
from homeassistant.core import Event, HomeAssistant, callback

from .const import (
    CONF_BATCH_SIZE,
    CONF_EXCLUDED_DOMAINS,
    CONF_EXCLUDED_ENTITY_GLOBS,
    CONF_FLUSH_INTERVAL,
    CONF_SPOOL_MAX_MB,
    DEFAULT_BATCH_SIZE,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_SPOOL_MAX_MB,
    DOMAIN,  # noqa: F401 - used by HA integration loader
)
from .db import TimescaleExporter
from .db.connection import ConnectionSupervisor
from .listener import async_setup_listener
from .spool import DiskSpool, spool_directory

_LOGGER = logging.getLogger(__name__)

PLATFORMS: list[Platform] = [Platform.SENSOR]


type TimescaleDBExporterConfigEntry = ConfigEntry[TimescaleExporterRuntimeData]


class TimescaleExporterRuntimeData:
    """Runtime data stored on the config entry."""

    def __init__(
        self,
        exporter: TimescaleExporter,
        supervisor: ConnectionSupervisor,
        spool: DiskSpool,
    ) -> None:
        """Initialize runtime data."""
        self.exporter = exporter
        self.supervisor = supervisor
        self.spool = spool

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

    # 1. The exporter starts without a pool (STARTING) and only queues; items it
    #    can't hold move to the disk spool (WP4). Spooled items from an earlier
    #    run are loaded in the background (step 4) and replayed once the
    #    database is reachable.
    spool = DiskSpool(
        hass,
        spool_directory(hass, entry.entry_id),
        options.get(CONF_SPOOL_MAX_MB, DEFAULT_SPOOL_MAX_MB) * 1024 * 1024,
    )

    def _request_remigrate() -> None:
        supervisor.request_remigrate()

    exporter = TimescaleExporter(
        pool=None,
        batch_size=options.get(CONF_BATCH_SIZE, DEFAULT_BATCH_SIZE),
        flush_interval=options.get(CONF_FLUSH_INTERVAL, DEFAULT_FLUSH_INTERVAL),
        excluded_entity_globs=options.get(CONF_EXCLUDED_ENTITY_GLOBS, []),
        excluded_domains=options.get(CONF_EXCLUDED_DOMAINS, []),
        on_undefined_table=_request_remigrate,
        spool=spool,
    )
    supervisor = ConnectionSupervisor(hass, entry, exporter)
    await exporter.start()
    entry.runtime_data = TimescaleExporterRuntimeData(
        exporter=exporter, supervisor=supervisor, spool=spool
    )

    # 2. Cleanup, in order: stop the supervisor, drain the writer (what it
    #    can't write in time goes to the spool), close the pool. It runs once:
    #    at EVENT_HOMEASSISTANT_FINAL_WRITE, since Home Assistant doesn't
    #    unload config entries when it stops, or on unload, whichever is first.
    #    on_unload callbacks run last-registered first, so registering this
    #    before the listener removes the listener before the writer drains.
    shutdown_task: asyncio.Task[None] | None = None

    async def _async_stop_writing() -> None:
        await supervisor.stop()
        leftover = await exporter.stop()
        if leftover:
            await exporter.spool_leftovers(leftover)
        await supervisor.close()

    async def _async_shutdown() -> None:
        nonlocal shutdown_task
        if shutdown_task is None:
            shutdown_task = hass.async_create_task(
                _async_stop_writing(), "timescaledb_exporter shutdown", eager_start=True
            )
        await shutdown_task

    entry.async_on_unload(_async_shutdown)

    final_write_fired = False

    async def _async_final_write(_event: Event) -> None:
        nonlocal final_write_fired
        final_write_fired = True
        await _async_shutdown()

    remove_final_write = hass.bus.async_listen_once(
        EVENT_HOMEASSISTANT_FINAL_WRITE, _async_final_write
    )

    @callback
    def _remove_final_write_listener() -> None:
        if not final_write_fired:  # a fired listen_once listener is already gone
            remove_final_write()

    entry.async_on_unload(_remove_final_write_listener)

    # 3. Capture state changes immediately.
    entry.async_on_unload(async_setup_listener(hass, exporter))
    entry.async_on_unload(entry.add_update_listener(_async_options_updated))

    # 4. Load the spool and connect, migrate and apply policies, in the
    #    background: setup doesn't wait for the disk or the database.
    entry.async_create_background_task(
        hass, _async_load_spool(spool), "timescaledb_exporter spool load"
    )
    supervisor.start()

    # 5. Forward the sensor platform.
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    _LOGGER.info("TimescaleDB Exporter started; connecting to the database in the background")
    return True


async def _async_load_spool(spool: DiskSpool) -> None:
    """Scan the spool left by earlier runs; on failure, run without spooling."""
    try:
        await spool.load()
    except OSError:
        _LOGGER.exception("Can't read the TimescaleDB disk spool; continuing without it")
        spool.load_failed = True
        spool.max_bytes = 0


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
    runtime.exporter.set_spool_max_bytes(
        options.get(CONF_SPOOL_MAX_MB, DEFAULT_SPOOL_MAX_MB) * 1024 * 1024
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
