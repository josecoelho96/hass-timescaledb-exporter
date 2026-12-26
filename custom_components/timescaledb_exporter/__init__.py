"""The TimescaleDB Exporter integration."""

from __future__ import annotations

import asyncio
import logging

import asyncpg
from homeassistant.config_entries import ConfigEntry, ConfigEntryState
from homeassistant.const import EVENT_HOMEASSISTANT_FINAL_WRITE, Platform
from homeassistant.core import Event, HomeAssistant, ServiceCall, callback
from homeassistant.exceptions import ServiceValidationError
from homeassistant.helpers import config_validation as cv, issue_registry as ir
from homeassistant.helpers.typing import ConfigType
from homeassistant.loader import async_get_integration
from homeassistant.util.hass_dict import HassKey
import voluptuous as vol

from .const import (
    ATTR_INCLUDE_AGGREGATES,
    CONF_BATCH_SIZE,
    CONF_EXPORTED_EVENT_TYPES,
    CONF_FLUSH_INTERVAL,
    CONF_IGNORE_STARTUP_UNAVAILABLE,
    CONF_RETENTION_RAW_DAYS,
    CONF_SPOOL_MAX_MB,
    DEFAULT_BATCH_SIZE,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_IGNORE_STARTUP_UNAVAILABLE,
    DEFAULT_RETENTION_RAW_DAYS,
    DEFAULT_SPOOL_MAX_MB,
    DOMAIN,
    ISSUE_LEGACY_DATA_READY_TO_DROP,
    SERVICE_DROP_LEGACY_DATA,
    SupervisorState,
)
from .db import TimescaleExporter
from .db.backfill import LegacyBackfill, LegacyDropRefused, drop_legacy_data
from .db.connection import ConnectionSupervisor
from .db.housekeeping import Housekeeping
from .events import BusEventExporter
from .filters import EntityFilter
from .issues import IssueMonitor
from .lifecycle import LifecycleTracker
from .listener import async_setup_listener
from .registry import RegistrySync
from .spool import DiskSpool, spool_directory

_LOGGER = logging.getLogger(__name__)

PLATFORMS: list[Platform] = [Platform.SENSOR]

CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)

DROP_LEGACY_DATA_SCHEMA = vol.Schema(
    {vol.Optional(ATTR_INCLUDE_AGGREGATES, default=False): cv.boolean}
)


# Shutdown sequences still running, by entry id (see _async_load_spool).
DATA_SHUTDOWN_TASKS: HassKey[dict[str, set[asyncio.Task[None]]]] = HassKey(f"{DOMAIN}_shutdown")

type TimescaleDBExporterConfigEntry = ConfigEntry[TimescaleExporterRuntimeData]


class TimescaleExporterRuntimeData:
    """Runtime data stored on the config entry."""

    def __init__(
        self,
        exporter: TimescaleExporter,
        supervisor: ConnectionSupervisor,
        spool: DiskSpool,
        backfill: LegacyBackfill,
        housekeeping: Housekeeping,
        lifecycle: LifecycleTracker,
        bus_events: BusEventExporter,
        entity_filter: EntityFilter,
    ) -> None:
        """Initialize runtime data."""
        self.exporter = exporter
        self.supervisor = supervisor
        self.spool = spool
        self.backfill = backfill
        self.housekeeping = housekeeping
        self.lifecycle = lifecycle
        self.bus_events = bus_events
        self.entity_filter = entity_filter

    @property
    def pool(self) -> asyncpg.Pool | None:
        """Return the connection pool, or None while the database isn't connected."""
        return self.supervisor.pool


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Register the integration's services."""

    async def _async_drop_legacy_data(call: ServiceCall) -> None:
        await _async_handle_drop_legacy_data(hass, call)

    hass.services.async_register(
        DOMAIN,
        SERVICE_DROP_LEGACY_DATA,
        _async_drop_legacy_data,
        schema=DROP_LEGACY_DATA_SCHEMA,
    )
    return True


async def _async_handle_drop_legacy_data(hass: HomeAssistant, call: ServiceCall) -> None:
    """Drop the legacy table and aggregates once the backfill is done (WP5)."""
    entries = [
        entry
        for entry in hass.config_entries.async_entries(DOMAIN)
        if entry.state is ConfigEntryState.LOADED
    ]
    if not entries:
        raise ServiceValidationError(translation_domain=DOMAIN, translation_key="not_loaded")
    supervisor = entries[0].runtime_data.supervisor
    pool = supervisor.pool
    if supervisor.state != SupervisorState.READY or pool is None:
        raise ServiceValidationError(
            translation_domain=DOMAIN, translation_key="database_not_ready"
        )

    async with pool.acquire() as conn:
        try:
            dropped = await drop_legacy_data(conn, call.data[ATTR_INCLUDE_AGGREGATES])
        except LegacyDropRefused as err:
            raise ServiceValidationError(
                translation_domain=DOMAIN,
                translation_key=err.key,
                translation_placeholders=err.placeholders,
            ) from err

    ir.async_delete_issue(hass, DOMAIN, ISSUE_LEGACY_DATA_READY_TO_DROP)
    if dropped:
        _LOGGER.info("Dropped the legacy TimescaleDB data (ha_states_legacy and its aggregates)")
    else:
        _LOGGER.info("No legacy TimescaleDB data left to drop")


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
        on_undefined_table=_request_remigrate,
        spool=spool,
        retention_raw_days=options.get(CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS),
    )
    supervisor = ConnectionSupervisor(hass, entry, exporter)
    # WP5: the legacy backfill and the daily housekeeping start once the
    # database is READY; their ready callbacks only start background tasks.
    backfill = LegacyBackfill(hass, entry, exporter, spool)
    housekeeping = Housekeeping(
        hass,
        entry,
        lambda: supervisor.pool if supervisor.state == SupervisorState.READY else None,
    )
    supervisor.add_ready_callback(backfill.async_on_ready)
    supervisor.add_ready_callback(housekeeping.async_on_ready)
    entity_filter = EntityFilter(hass, options)  # WP9
    lifecycle = LifecycleTracker(hass, entry, exporter, spool, entity_filter.is_excluded)
    supervisor.add_ready_callback(lifecycle.async_on_ready)
    # WP7: entity renames and registry metadata.
    registry = RegistrySync(hass, entry, exporter)
    supervisor.add_ready_callback(registry.async_on_ready)
    bus_events = BusEventExporter(hass, exporter)  # WP9
    await exporter.start()
    entry.runtime_data = TimescaleExporterRuntimeData(
        exporter=exporter,
        supervisor=supervisor,
        spool=spool,
        backfill=backfill,
        housekeeping=housekeeping,
        lifecycle=lifecycle,
        bus_events=bus_events,
        entity_filter=entity_filter,
    )

    # 2. Cleanup, in order: stop the supervisor, drain the writer (what it
    #    can't write in time goes to the spool), close the pool. The backfill
    #    and housekeeping tasks are stopped first, so they release their
    #    connections before the pool closes (Home Assistant cancels background
    #    tasks only after the unload callbacks). It runs once:
    #    at EVENT_HOMEASSISTANT_FINAL_WRITE, since Home Assistant doesn't
    #    unload config entries when it stops, or on unload, whichever is first.
    #    on_unload callbacks run last-registered first, so registering this
    #    before the listener removes the listener before the writer drains.
    shutdown_task: asyncio.Task[None] | None = None
    shutdown_tasks = hass.data.setdefault(DATA_SHUTDOWN_TASKS, {})

    async def _async_stop_writing() -> None:
        await lifecycle.stop()
        await backfill.stop()
        await housekeeping.stop()
        await supervisor.stop()
        await registry.stop()  # after the supervisor, whose READY (re)starts it
        lifecycle.async_record_stop()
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
            running = shutdown_tasks.setdefault(entry.entry_id, set())
            running.add(shutdown_task)
            shutdown_task.add_done_callback(running.discard)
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

    # 3. Record this start, capture state changes immediately, and queue a
    #    snapshot of all states once Home Assistant has started (WP6).
    def _ignore_initial_unavailable() -> bool:
        return not lifecycle.ha_started and entry.options.get(
            CONF_IGNORE_STARTUP_UNAVAILABLE, DEFAULT_IGNORE_STARTUP_UNAVAILABLE
        )

    integration = await async_get_integration(hass, DOMAIN)
    entry.async_on_unload(entity_filter.async_setup_listeners())
    entry.async_on_unload(
        async_setup_listener(
            hass,
            exporter,
            _ignore_initial_unavailable,
            is_excluded=entity_filter.is_excluded,
        )
    )
    entry.async_on_unload(registry.async_setup_listeners())
    bus_events.async_set_types(options.get(CONF_EXPORTED_EVENT_TYPES, []))
    entry.async_on_unload(bus_events.async_stop)
    lifecycle.async_start(str(integration.version))
    entry.async_on_unload(entry.add_update_listener(_async_options_updated))

    # 4. Load the spool and connect, migrate and apply policies, in the
    #    background: setup doesn't wait for the disk or the database.
    earlier_shutdowns = set(shutdown_tasks.get(entry.entry_id, ()))
    registry.spool_load = entry.async_create_background_task(
        hass,
        _async_load_spool(spool, lifecycle, earlier_shutdowns),
        "timescaledb_exporter spool load",
    )
    supervisor.start()

    # 5. Raise and clear the Repairs issues about the connection and the spool (WP8).
    issues = IssueMonitor(hass, entry, exporter, supervisor, spool)
    issues.async_start()
    entry.async_on_unload(issues.async_stop)

    # 6. Forward the sensor platform.
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    _LOGGER.info("TimescaleDB Exporter started; connecting to the database in the background")
    return True


async def _async_load_spool(
    spool: DiskSpool,
    lifecycle: LifecycleTracker,
    earlier_shutdowns: set[asyncio.Task[None]],
) -> None:
    """Scan the spool left by earlier runs; on failure, run without spooling.

    On a reload, Home Assistant waits only 10 s for the old run to shut down.
    Let it finish first, or what it's still spooling would be missed.
    """
    if earlier_shutdowns:
        await asyncio.wait(earlier_shutdowns)
    try:
        await spool.load()
    except OSError:
        _LOGGER.exception("Can't read the TimescaleDB disk spool; continuing without it")
        spool.load_failed = True
        spool.max_bytes = 0
    lifecycle.async_spool_loaded()


async def _async_options_updated(
    hass: HomeAssistant, entry: TimescaleDBExporterConfigEntry
) -> None:
    """Apply changed options to the running exporter and the DB policies."""
    runtime: TimescaleExporterRuntimeData = entry.runtime_data
    options = entry.options

    runtime.entity_filter.async_update(options)
    runtime.exporter.set_batching(
        options.get(CONF_BATCH_SIZE, DEFAULT_BATCH_SIZE),
        options.get(CONF_FLUSH_INTERVAL, DEFAULT_FLUSH_INTERVAL),
    )
    runtime.exporter.set_spool_max_bytes(
        options.get(CONF_SPOOL_MAX_MB, DEFAULT_SPOOL_MAX_MB) * 1024 * 1024
    )

    runtime.exporter.retention_raw_days = options.get(
        CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS
    )

    runtime.bus_events.async_set_types(options.get(CONF_EXPORTED_EVENT_TYPES, []))

    # Policies are applied now if the database is ready; otherwise the next
    # migration cycle applies the current options.
    applied = failed = False
    try:
        applied = await runtime.supervisor.async_apply_policies()
        if not applied:
            _LOGGER.debug("Database not ready; policies will be applied once it is")
    except Exception:
        failed = True
        _LOGGER.exception("Failed to apply updated policies to TimescaleDB")
    # After the policies: the old retention could drop what this copies.
    await runtime.backfill.async_options_changed(runtime.pool if applied else None)
    if failed:
        # Waits for the database, applies the policies and runs the ready callbacks.
        runtime.supervisor.request_remigrate("The new options couldn't be applied")

    _LOGGER.debug("Exporter options updated")


async def async_unload_entry(hass: HomeAssistant, entry: TimescaleDBExporterConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    # Cleanup callbacks registered via entry.async_on_unload() are called automatically
    _LOGGER.info("TimescaleDB Exporter unloaded")
    return unload_ok
