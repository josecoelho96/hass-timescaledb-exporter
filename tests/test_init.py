"""Tests for integration setup, the connection supervisor and teardown (WP3)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
from homeassistant.config_entries import SOURCE_REAUTH, ConfigEntryState
from homeassistant.const import EVENT_HOMEASSISTANT_FINAL_WRITE
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er, issue_registry as ir
from homeassistant.util import dt as dt_util
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry, async_fire_time_changed

from custom_components.timescaledb_exporter.const import (
    DOMAIN,
    ISSUE_DB_UNREACHABLE,
    SupervisorState,
    WriterState,
)
from custom_components.timescaledb_exporter.db.backfill import BackfillProgress
from custom_components.timescaledb_exporter.db.sql import (
    DIAG_DEAD_LETTERS_SQL,
    SELECT_REGISTRY_IDS_SQL,
    UPSERT_REGISTRY_METADATA_SQL,
    WRITE_STATES_SQL,
)
from custom_components.timescaledb_exporter.db.writer import (
    BusEvent,
    EntityRename,
    TimescaleExporter,
)
from custom_components.timescaledb_exporter.diagnostics import (
    async_get_config_entry_diagnostics,
)
from custom_components.timescaledb_exporter.spool import DiskSpool

CONNECTION = "custom_components.timescaledb_exporter.db.connection"
WRITER = "custom_components.timescaledb_exporter.db.writer"


@dataclass
class DbMocks:
    """Patched database entry points used by the supervisor."""

    create_pool: AsyncMock
    migrate: AsyncMock
    retention: AsyncMock
    compression: AsyncMock


@pytest.fixture
def config_entry(mock_config_data: dict, mock_options: dict) -> MockConfigEntry:
    """Create a mock config entry."""
    return MockConfigEntry(
        domain=DOMAIN,
        title="TimescaleDB (localhost)",
        data=mock_config_data,
        options=mock_options,
    )


@pytest.fixture
def db(mock_pool: MagicMock) -> Iterator[DbMocks]:
    """Patch pool creation, migrations and policies; no backoff delays."""
    with (
        patch(f"{CONNECTION}.create_pool", AsyncMock(return_value=mock_pool)) as create_pool,
        patch(f"{CONNECTION}.MigrationManager") as manager_cls,
        patch(f"{CONNECTION}.apply_retention_policies", AsyncMock()) as retention,
        patch(f"{CONNECTION}.apply_compression_policy", AsyncMock()) as compression,
        patch(f"{CONNECTION}.apply_events_retention", AsyncMock()),
        patch(f"{CONNECTION}.ensure_time_weighted", AsyncMock()),
        patch(f"{CONNECTION}.backoff_delay", return_value=0),
        patch(f"{WRITER}.backoff_delay", return_value=0),
    ):
        migrate = AsyncMock(return_value=0)
        manager_cls.return_value.migrate = migrate
        yield DbMocks(create_pool, migrate, retention, compression)


async def _setup(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()


def _queued(runtime, entity_id: str) -> bool:
    return any(getattr(item, "entity_id", None) == entity_id for item in runtime.exporter._queue)


async def _wait_for(predicate, timeout: float = 5) -> None:  # noqa: ASYNC109
    async with asyncio.timeout(timeout):
        while not predicate():  # noqa: ASYNC110 - polling mocks
            await asyncio.sleep(0.01)


async def test_setup_reaches_ready(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_pool: MagicMock
) -> None:
    """Setup loads, then the supervisor connects, migrates and applies policies."""
    await _setup(hass, config_entry)
    assert config_entry.state is ConfigEntryState.LOADED

    runtime = config_entry.runtime_data
    async with asyncio.timeout(5):
        assert await runtime.supervisor.wait_ready() is mock_pool
    assert runtime.supervisor.state is SupervisorState.READY
    assert runtime.pool is mock_pool
    assert runtime.exporter.state is WriterState.CONNECTED
    db.migrate.assert_awaited_once()
    db.retention.assert_awaited_once()
    db.compression.assert_awaited_once()


async def test_setup_succeeds_with_db_unreachable(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """The DB being down doesn't fail setup, and events are queued meanwhile."""
    db.create_pool.side_effect = OSError("Connection refused")

    await _setup(hass, config_entry)
    assert config_entry.state is ConfigEntryState.LOADED

    runtime = config_entry.runtime_data
    await _wait_for(lambda: db.create_pool.await_count >= 3)
    assert runtime.supervisor.state is SupervisorState.CONNECTING
    assert runtime.exporter.state is WriterState.STARTING
    assert runtime.pool is None
    db.migrate.assert_not_awaited()

    hass.states.async_set("sensor.temperature", "21.5")
    await hass.async_block_till_done()
    assert _queued(runtime, "sensor.temperature")

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()
    assert config_entry.state is ConfigEntryState.NOT_LOADED


async def test_ready_once_db_comes_up_and_queue_is_written(
    hass: HomeAssistant,
    config_entry: MockConfigEntry,
    db: DbMocks,
    mock_pool: MagicMock,
    mock_conn: AsyncMock,
) -> None:
    """Events captured while the DB was down are written once it's reachable."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    await _wait_for(lambda: db.create_pool.await_count >= 2)

    hass.states.async_set("sensor.temperature", "21.5")
    await hass.async_block_till_done()
    assert _queued(runtime, "sensor.temperature")
    mock_conn.execute.reset_mock()

    db.create_pool.side_effect = None
    db.create_pool.return_value = mock_pool
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()
    await runtime.exporter.flush()

    assert runtime.exporter.queue_size == 0
    sqls = [c.args[0] for c in mock_conn.execute.await_args_list]
    assert WRITE_STATES_SQL in sqls


async def test_migration_failure_is_retried(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """A failed migration is retried; the writer gets no pool until it succeeds."""
    db.migrate.side_effect = [asyncpg.DeadlockDetectedError("deadlock"), RuntimeError("x"), 0]

    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()

    assert db.migrate.await_count == 3
    db.retention.assert_awaited_once()
    assert runtime.exporter.state is WriterState.CONNECTED


async def test_policy_failure_does_not_block_ready(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """Policies failing falls back to the migration defaults."""
    db.retention.side_effect = RuntimeError("policy error")

    await _setup(hass, config_entry)
    async with asyncio.timeout(5):
        await config_entry.runtime_data.supervisor.wait_ready()


@pytest.mark.parametrize(
    "error",
    [
        asyncpg.InvalidPasswordError("password authentication failed"),
        asyncpg.InvalidAuthorizationSpecificationError("role does not exist"),
    ],
)
async def test_auth_error_starts_reauth(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, error: Exception
) -> None:
    """Rejected credentials start reauth once; connecting keeps being retried."""
    db.create_pool.side_effect = error

    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    await _wait_for(lambda: runtime.supervisor.state is SupervisorState.AUTH_FAILED)
    await _wait_for(lambda: db.create_pool.await_count >= 3)  # still retrying
    await hass.async_block_till_done()

    assert config_entry.state is ConfigEntryState.LOADED
    assert runtime.supervisor.state is SupervisorState.AUTH_FAILED
    flows = hass.config_entries.flow.async_progress_by_handler(DOMAIN)
    assert len(flows) == 1  # started once, not on every attempt
    assert flows[0]["context"]["source"] == SOURCE_REAUTH
    assert flows[0]["context"]["entry_id"] == config_entry.entry_id

    # Events are still queued while waiting for new credentials.
    hass.states.async_set("sensor.temperature", "21.5")
    await hass.async_block_till_done()
    assert _queued(runtime, "sensor.temperature")


async def test_recovers_when_credentials_work_again(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_pool: MagicMock
) -> None:
    """If auth starts working (e.g. role created late), it recovers and drops reauth."""
    db.create_pool.side_effect = asyncpg.InvalidAuthorizationSpecificationError(
        'role "homeassistant" does not exist'
    )
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    await _wait_for(lambda: runtime.supervisor.state is SupervisorState.AUTH_FAILED)
    await hass.async_block_till_done()
    assert len(hass.config_entries.flow.async_progress_by_handler(DOMAIN)) == 1

    db.create_pool.side_effect = None
    async with asyncio.timeout(5):
        assert await runtime.supervisor.wait_ready() is mock_pool
    await hass.async_block_till_done()

    assert runtime.exporter.state is WriterState.CONNECTED
    assert hass.config_entries.flow.async_progress_by_handler(DOMAIN) == []


async def test_pg_hba_rejection_is_retried_without_reauth(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """A pg_hba.conf rejection can't be fixed by new credentials: no reauth."""
    db.create_pool.side_effect = asyncpg.InvalidAuthorizationSpecificationError(
        'no pg_hba.conf entry for host "10.0.0.5", user "postgres", database '
        '"homeassistant", no encryption'
    )
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    await _wait_for(lambda: db.create_pool.await_count >= 3)
    await hass.async_block_till_done()

    assert runtime.supervisor.state is SupervisorState.CONNECTING
    assert hass.config_entries.flow.async_progress_by_handler(DOMAIN) == []

    db.create_pool.side_effect = None
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()


async def test_auth_error_during_migration_starts_reauth(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """Credentials rejected after the pool exists (e.g. password changed) also reauth."""
    db.migrate.side_effect = asyncpg.InvalidPasswordError("password authentication failed")

    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    await _wait_for(lambda: runtime.supervisor.state is SupervisorState.AUTH_FAILED)
    assert runtime.exporter.state is WriterState.STARTING
    await _wait_for(lambda: db.migrate.await_count >= 3)  # still retrying
    await hass.async_block_till_done()
    flows = hass.config_entries.flow.async_progress_by_handler(DOMAIN)
    assert [f["context"]["source"] for f in flows] == [SOURCE_REAUTH]

    db.migrate.side_effect = None
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()
    await hass.async_block_till_done()
    assert hass.config_entries.flow.async_progress_by_handler(DOMAIN) == []


async def test_changed_options_reach_the_backfill_after_the_policies(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """The old retention policy could drop what a reopened backfill copies."""
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()
    await hass.async_block_till_done()
    applied = db.retention.await_count

    async def changed(pool: MagicMock) -> None:
        assert db.retention.await_count == applied + 1

    with patch.object(runtime.backfill, "async_options_changed", side_effect=changed) as check:
        hass.config_entries.async_update_entry(
            config_entry, options={**config_entry.options, "retention_raw_days": 3000}
        )
        await hass.async_block_till_done()
    check.assert_awaited_once_with(runtime.pool)


async def test_options_saved_during_an_outage_reach_the_database_and_the_backfill(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()
    await hass.async_block_till_done()
    await runtime.backfill.stop()
    runtime.backfill.progress = BackfillProgress(phase="done")
    db.retention.reset_mock()
    db.retention.side_effect = [ConnectionError("down"), None]

    started = asyncio.Event()

    async def run(pool: MagicMock) -> None:
        assert db.retention.await_count == 2
        started.set()

    with patch.object(runtime.backfill, "run", run):
        hass.config_entries.async_update_entry(
            config_entry, options={**config_entry.options, "retention_raw_days": 3000}
        )
        async with asyncio.timeout(5):
            await started.wait()
    assert db.retention.await_args.kwargs["retention_raw_days"] == 3000


async def test_options_saved_while_applying_policies_are_applied(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """Options saved during the post-migration policy run aren't lost."""

    async def retention(pool, **kwargs):
        if db.retention.await_count == 1:
            # The user saves new options while policies are being applied; the
            # options listener runs while the supervisor is still MIGRATING.
            hass.config_entries.async_update_entry(
                config_entry, options={**config_entry.options, "retention_raw_days": 30}
            )
            await asyncio.sleep(0)

    db.retention.side_effect = retention

    await _setup(hass, config_entry)
    async with asyncio.timeout(5):
        await config_entry.runtime_data.supervisor.wait_ready()
    await hass.async_block_till_done()

    assert db.retention.await_count == 2
    assert db.retention.await_args.kwargs["retention_raw_days"] == 30


async def test_undefined_table_triggers_remigrate(
    hass: HomeAssistant,
    config_entry: MockConfigEntry,
    db: DbMocks,
    mock_conn: AsyncMock,
) -> None:
    """A write hitting a missing table makes the supervisor re-run migrations."""
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()
    assert db.migrate.await_count == 1

    calls = 0

    async def execute(sql, *args, **kwargs):
        nonlocal calls
        if sql == WRITE_STATES_SQL:
            calls += 1
            if calls == 1:
                raise asyncpg.UndefinedTableError('relation "ha_states" does not exist')
        return "INSERT 0 1"

    mock_conn.execute.side_effect = execute

    hass.states.async_set("sensor.temperature", "21.5")
    await hass.async_block_till_done()
    async with asyncio.timeout(5):
        await runtime.exporter.flush()
        await _wait_for(lambda: db.migrate.await_count == 2)
        await runtime.supervisor.wait_ready()
        await runtime.exporter.flush()

    assert runtime.exporter.queue_size == 0
    assert runtime.exporter.stats.total_writes >= 1
    assert db.retention.await_count == 2


async def test_request_remigrate_ignored_unless_ready(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """Requests while connecting are ignored (a migration is pending anyway)."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    supervisor = config_entry.runtime_data.supervisor
    supervisor.request_remigrate()
    assert not supervisor._remigrate.is_set()


async def test_ready_callbacks(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_pool: MagicMock
) -> None:
    """Ready callbacks run on every READY, and at once if already READY."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    supervisor = config_entry.runtime_data.supervisor

    early = AsyncMock()
    failing = AsyncMock(side_effect=RuntimeError("callback bug"))
    supervisor.add_ready_callback(failing)
    supervisor.add_ready_callback(early)

    db.create_pool.side_effect = None
    async with asyncio.timeout(5):
        await supervisor.wait_ready()
        await _wait_for(lambda: early.await_count == 1)
    early.assert_awaited_with(mock_pool)  # a failing callback doesn't stop the others

    late = AsyncMock()
    remove = supervisor.add_ready_callback(late)
    await hass.async_block_till_done()
    late.assert_awaited_once_with(mock_pool)

    remove()
    supervisor.request_remigrate()
    async with asyncio.timeout(5):
        await _wait_for(lambda: early.await_count == 2)
    late.assert_awaited_once()


async def test_options_update_applies_policies_only_when_ready(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_pool: MagicMock
) -> None:
    """Policy changes wait for the next migration cycle while not READY."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data

    hass.config_entries.async_update_entry(
        config_entry,
        options={**config_entry.options, "excluded_domains": ["automation"]},
    )
    await hass.async_block_till_done()
    db.retention.assert_not_awaited()
    queued = runtime.exporter.queue_size
    hass.states.async_set("automation.foo", "on")
    assert runtime.exporter.queue_size == queued
    hass.states.async_set("sensor.foo", "1")
    assert runtime.exporter.queue_size == queued + 1

    db.create_pool.side_effect = None
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()
    assert db.retention.await_count == 1

    hass.config_entries.async_update_entry(
        config_entry, options={**config_entry.options, "retention_raw_days": 30}
    )
    await hass.async_block_till_done()
    assert db.retention.await_count == 2
    assert db.retention.await_args.kwargs["retention_raw_days"] == 30


async def test_batching_options_apply_without_a_reload(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """Saving the batch size or flush interval changes the running writer."""
    await _setup(hass, config_entry)
    exporter = config_entry.runtime_data.exporter

    with patch.object(exporter, "set_batching", wraps=exporter.set_batching) as set_batching:
        hass.config_entries.async_update_entry(
            config_entry,
            options={**config_entry.options, "batch_size": 50, "flush_interval": 20},
        )
        await hass.async_block_till_done()

    set_batching.assert_called_once_with(50, 20)
    assert config_entry.runtime_data.exporter is exporter


async def test_unload_entry(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_pool: MagicMock
) -> None:
    """Unloading stops the supervisor, drains the writer and closes the pool."""
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    async with asyncio.timeout(5):
        await runtime.supervisor.wait_ready()

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()

    assert config_entry.state is ConfigEntryState.NOT_LOADED
    mock_pool.close.assert_awaited_once()
    assert runtime.pool is None


async def test_unload_while_connecting(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_pool: MagicMock
) -> None:
    """Unloading before the DB was ever reachable works and closes nothing."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()

    assert config_entry.state is ConfigEntryState.NOT_LOADED
    mock_pool.close.assert_not_awaited()


async def test_unload_with_db_down_spools_queue_and_next_setup_replays_it(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_pool: MagicMock
) -> None:
    """WP4: events queued while the DB is down survive an unload via the disk spool."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    for i in range(5):
        hass.states.async_set(f"sensor.spool_{i}", str(i))
    await hass.async_block_till_done()

    with patch(f"{WRITER}.STOP_DRAIN_TIMEOUT", 0):
        assert await hass.config_entries.async_unload(config_entry.entry_id)
        await hass.async_block_till_done()
    # The integration's own sensors are captured too, so there are more than 5.
    spooled = runtime.spool.pending_records
    assert spooled >= 5
    assert runtime.exporter.stats.total_spooled == spooled

    # Next start: the spool is loaded and replayed once the DB is reachable.
    db.create_pool.side_effect = None
    assert await hass.config_entries.async_setup(config_entry.entry_id)
    await hass.async_block_till_done()
    runtime = config_entry.runtime_data
    conn = mock_pool.acquire.return_value.__aenter__.return_value
    # The spool loads in the background; wait for the replay itself.
    await _wait_for(lambda: runtime.exporter.stats.total_replayed == spooled)
    await _wait_for(lambda: runtime.spool.pending_records == 0)
    written = [
        entity
        for call in conn.execute.call_args_list
        if call.args and call.args[0] == WRITE_STATES_SQL
        for entity in call.args[2]
    ]
    assert {f"sensor.spool_{i}" for i in range(5)} <= set(written)
    assert runtime.exporter.stats.total_replayed == spooled

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()


async def test_final_write_with_db_down_spools_the_queue(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """Home Assistant doesn't unload entries when it stops: FINAL_WRITE spools."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    for i in range(5):
        hass.states.async_set(f"sensor.final_{i}", str(i))
    await hass.async_block_till_done()

    with patch(f"{WRITER}.STOP_DRAIN_TIMEOUT", 0):
        hass.bus.async_fire(EVENT_HOMEASSISTANT_FINAL_WRITE)
        await hass.async_block_till_done()
    assert runtime.spool.pending_records >= 5
    assert runtime.exporter.stats.total_spooled == runtime.spool.pending_records

    # A later unload doesn't run the shutdown sequence again.
    with patch.object(runtime.exporter, "stop", AsyncMock(return_value=[])) as stop:
        assert await hass.config_entries.async_unload(config_entry.entry_id)
        await hass.async_block_till_done()
    stop.assert_not_awaited()
    assert config_entry.state is ConfigEntryState.NOT_LOADED


async def test_unload_removes_the_final_write_listener(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """After an unload, FINAL_WRITE does nothing (and nothing is stopped twice)."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    listeners = hass.bus.async_listeners().get(EVENT_HOMEASSISTANT_FINAL_WRITE, 0)
    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()
    assert hass.bus.async_listeners().get(EVENT_HOMEASSISTANT_FINAL_WRITE, 0) == listeners - 1

    with patch.object(runtime.exporter, "stop", AsyncMock(return_value=[])) as stop:
        hass.bus.async_fire(EVENT_HOMEASSISTANT_FINAL_WRITE)
        await hass.async_block_till_done()
    stop.assert_not_awaited()


async def test_options_update_changes_the_spool_cap(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    runtime = config_entry.runtime_data
    assert runtime.spool.max_bytes == 512 * 1024 * 1024

    hass.config_entries.async_update_entry(
        config_entry, options={**config_entry.options, "spool_max_mb": 0}
    )
    await hass.async_block_till_done()
    assert runtime.spool.max_bytes == 0
    assert not runtime.spool.enabled

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()


async def test_spool_directory_is_per_entry(hass: HomeAssistant) -> None:
    from custom_components.timescaledb_exporter.spool import spool_directory

    assert spool_directory(hass, "a") != spool_directory(hass, "b")
    assert spool_directory(hass, "a").endswith("timescaledb_exporter/spool/a")


async def test_spool_load_failure_disables_spooling_for_good(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """A spool that can't be loaded stays disabled, even after an options update."""
    db.create_pool.side_effect = OSError("Connection refused")
    with patch(
        "custom_components.timescaledb_exporter.spool.DiskSpool._load",
        side_effect=PermissionError("denied"),
    ):
        await _setup(hass, config_entry)
        runtime = config_entry.runtime_data
        await _wait_for(lambda: runtime.spool.load_failed)
    assert not runtime.spool.enabled

    hass.config_entries.async_update_entry(
        config_entry, options={**config_entry.options, "spool_max_mb": 100}
    )
    await hass.async_block_till_done()
    assert not runtime.spool.enabled

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()


async def test_setup_does_not_wait_for_the_spool_to_load(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """The listener captures events while the spool is still being scanned."""
    db.create_pool.side_effect = OSError("Connection refused")
    release = asyncio.Event()

    async def slow_load(self) -> None:
        await release.wait()

    with patch("custom_components.timescaledb_exporter.spool.DiskSpool.load", slow_load):
        await _setup(hass, config_entry)
        runtime = config_entry.runtime_data
        hass.states.async_set("sensor.during_load", "1")
        await hass.async_block_till_done()
        assert _queued(runtime, "sensor.during_load")
        release.set()

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()


async def test_diagnostics_without_pool(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """Diagnostics work while the DB isn't connected."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)

    diag = await async_get_config_entry_diagnostics(hass, config_entry)
    assert diag["supervisor"] == {"state": "connecting"}
    assert diag["exporter"]["state"] == "starting"
    assert diag["exporter"]["spool_pending"] == 0
    assert diag["exporter"]["total_spooled"] == 0
    assert diag["pool"] is None
    assert diag["spool"]["segments"] == 0
    assert diag["spool"]["pending"] == 0
    assert diag["backfill"] == {
        "phase": None,
        "progress": None,
        "running": False,
        "gave_up": False,
    }
    assert "not connected" in diag["database"]["error"]
    assert diag["config_entry"]["password"] == "**REDACTED**"


async def test_diagnostics_survive_a_failing_query(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_conn: AsyncMock
) -> None:
    """One failing query is reported and doesn't hide the other results."""
    await _setup(hass, config_entry)
    await _wait_for(lambda: config_entry.runtime_data.pool is not None)

    async def fetchval(sql, *args, **kwargs):
        if sql == DIAG_DEAD_LETTERS_SQL:
            raise asyncpg.UndefinedTableError("no such table")
        return 3

    mock_conn.fetchval.side_effect = fetchval
    diag = await async_get_config_entry_diagnostics(hass, config_entry)
    assert diag["database"]["entity_renames"] == 3
    assert "no such table" in diag["database"]["errors"]["dead_letters"]
    assert "error" not in diag["database"]

    mock_conn.fetchval.side_effect = ConnectionResetError("gone")
    diag = await async_get_config_entry_diagnostics(hass, config_entry)
    assert list(diag["database"]) == ["error"]

    # Login errors quote the username, which is redacted elsewhere.
    mock_conn.fetchval.side_effect = asyncpg.InvalidPasswordError(
        'password authentication failed for user "postgres"'
    )
    diag = await async_get_config_entry_diagnostics(hass, config_entry)
    assert 'user "**REDACTED**"' in diag["database"]["errors"]["schema_version"]
    assert "postgres" not in str(diag["database"])


async def test_diagnostics_give_up_on_a_stalled_database(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_conn: AsyncMock
) -> None:
    """All queries share one time limit."""
    await _setup(hass, config_entry)
    await _wait_for(lambda: config_entry.runtime_data.pool is not None)

    async def hang(*args, **kwargs):
        await asyncio.sleep(60)

    mock_conn.fetchval.side_effect = hang
    with patch("custom_components.timescaledb_exporter.diagnostics.TOTAL_TIMEOUT", 0.05):
        async with asyncio.timeout(5):
            diag = await async_get_config_entry_diagnostics(hass, config_entry)
    assert diag["database"] == {"error": "TimeoutError: "}


async def test_outage_during_migration_counts_as_unreachable(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """The time counts from the first failed attempt until the database answers."""
    db.migrate.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    supervisor = config_entry.runtime_data.supervisor
    await _wait_for(lambda: db.migrate.await_count > 1)
    assert supervisor.state is SupervisorState.MIGRATING
    since = supervisor._unreachable_since
    assert since is not None
    attempts = db.migrate.await_count
    await _wait_for(lambda: db.migrate.await_count > attempts)
    assert supervisor._unreachable_since == since  # not restarted by each attempt

    db.migrate.side_effect = asyncpg.PostgresSyntaxError("a broken migration")
    await _wait_for(lambda: supervisor.unreachable_for is None)
    db.migrate.side_effect = None
    await _wait_for(lambda: supervisor.state is SupervisorState.READY)
    assert supervisor.unreachable_for is None


# ── Status and Repairs issues (WP8) ──────────────────────────────────────────


async def test_status_sensor_and_unreachable_issue(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """With the DB down since startup, status and issue say so; unloading clears the issue."""
    db.create_pool.side_effect = OSError("Connection refused")
    await _setup(hass, config_entry)
    entity_id = er.async_get(hass).async_get_entity_id(
        "sensor", DOMAIN, f"{config_entry.entry_id}_status"
    )
    assert entity_id is not None
    state = hass.states.get(entity_id)
    assert state is not None and state.state == "starting"

    config_entry.runtime_data.supervisor._unreachable_since -= 301
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=31))
    await hass.async_block_till_done()
    state = hass.states.get(entity_id)
    assert state is not None and state.state == "disconnected"
    issues = ir.async_get(hass)
    issue = issues.async_get_issue(DOMAIN, ISSUE_DB_UNREACHABLE)
    assert issue is not None and issue.severity is ir.IssueSeverity.ERROR

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()
    assert issues.async_get_issue(DOMAIN, ISSUE_DB_UNREACHABLE) is None


# ── Entity registry (WP7) ────────────────────────────────────────────────────


async def test_registry_sync_is_wired(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_conn: AsyncMock
) -> None:
    """READY syncs the registry, and a rename is queued."""
    entities = er.async_get(hass)
    entities.async_get_or_create("sensor", "test", "uid", suggested_object_id="a")
    with patch.object(
        TimescaleExporter, "enqueue", autospec=True, side_effect=TimescaleExporter.enqueue
    ) as enqueue:
        await _setup(hass, config_entry)
        await _wait_for(
            lambda: any(
                c.args[0] == UPSERT_REGISTRY_METADATA_SQL for c in mock_conn.execute.await_args_list
            )
        )
        entities.async_update_entity("sensor.a", new_entity_id="sensor.b")
        await hass.async_block_till_done()
    renames = [c.args[1] for c in enqueue.call_args_list if isinstance(c.args[1], EntityRename)]
    assert [(r.old, r.new) for r in renames] == [("sensor.a", "sensor.b")]


async def test_registry_sync_stops_before_the_pool_closes(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_pool: MagicMock
) -> None:
    await _setup(hass, config_entry)
    async with asyncio.timeout(5):
        await config_entry.runtime_data.supervisor.wait_ready()
    name = "timescaledb_exporter registry sync"

    def running() -> bool:
        return any(t.get_name() == name for t in asyncio.all_tasks())

    await _wait_for(running)
    at_close: list[bool] = []
    mock_pool.close.side_effect = lambda: at_close.append(running())
    hass.bus.async_fire(EVENT_HOMEASSISTANT_FINAL_WRITE)
    await hass.async_block_till_done()
    assert at_close == [False]


async def test_registry_diff_waits_for_the_spool_load(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks, mock_conn: AsyncMock
) -> None:
    release = asyncio.Event()

    async def load(self: DiskSpool) -> None:
        await release.wait()

    def diffed() -> bool:
        return any(c.args[0] == SELECT_REGISTRY_IDS_SQL for c in mock_conn.fetch.await_args_list)

    with patch.object(DiskSpool, "load", load):
        await _setup(hass, config_entry)
        async with asyncio.timeout(5):
            await config_entry.runtime_data.supervisor.wait_ready()
        await asyncio.sleep(0.05)
        assert not diffed()
        release.set()
        await _wait_for(diffed)


async def test_exported_event_types_follow_the_options(
    hass: HomeAssistant, config_entry: MockConfigEntry, db: DbMocks
) -> None:
    """Changing the option takes effect without a reload; unloading stops the export."""
    db.create_pool.side_effect = OSError("Connection refused")  # keep everything queued
    await _setup(hass, config_entry)
    exporter = config_entry.runtime_data.exporter

    def exported() -> list[str]:
        return [e.event_type for e in exporter._queue if isinstance(e, BusEvent)]

    hass.bus.async_fire("doorbell")
    assert exported() == []
    options = {**config_entry.options, "exported_event_types": ["doorbell"]}
    hass.config_entries.async_update_entry(config_entry, options=options)
    await hass.async_block_till_done()
    hass.bus.async_fire("doorbell")
    assert exported() == ["doorbell"]

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    assert "doorbell" not in hass.bus.async_listeners()
