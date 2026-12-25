"""Unit tests for the legacy backfill, drop_legacy_data service and housekeeping (WP5)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ServiceValidationError
from homeassistant.helpers import issue_registry as ir
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter.const import (
    CONF_RETENTION_RAW_DAYS,
    DOMAIN,
    ISSUE_BACKFILL_FAILED,
    ISSUE_LEGACY_DATA_READY_TO_DROP,
    SERVICE_DROP_LEGACY_DATA,
    SupervisorState,
    WriterState,
)
from custom_components.timescaledb_exporter.db import backfill as backfill_module
from custom_components.timescaledb_exporter.db.backfill import (
    BackfillProgress,
    LegacyBackfill,
    LegacyDropRefused,
    effective_lower,
    rows_from_status,
)
from custom_components.timescaledb_exporter.db.housekeeping import Housekeeping

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)


def test_rows_from_status() -> None:
    assert rows_from_status("INSERT 0 42") == 42
    assert rows_from_status("DELETE 10000") == 10000
    assert rows_from_status("") == 0
    assert rows_from_status("CALL") == 0


def test_effective_lower() -> None:
    lower = NOW - timedelta(days=500)
    # The whole day the retention starts in
    assert effective_lower(lower, 365, NOW) == datetime(2025, 12, 19, tzinfo=UTC)
    assert effective_lower(lower, 0, NOW) == lower  # keep forever
    recent = NOW - timedelta(days=10)
    assert effective_lower(recent, 365, NOW) == recent


def make_backfill(
    hass: Any = None, exporter_state: WriterState = WriterState.CONNECTED, **options: Any
) -> LegacyBackfill:
    entry = MagicMock()
    entry.options = {CONF_RETENTION_RAW_DAYS: 0, **options}
    exporter = SimpleNamespace(state=exporter_state)
    return LegacyBackfill(
        hass or MagicMock(), entry, exporter, None, retry_delay=0, live_poll=0.001
    )  # type: ignore[arg-type]


def test_progress_values() -> None:
    backfill = make_backfill()
    assert backfill.backfill_phase is None
    assert backfill.backfill_progress is None

    upper = NOW
    backfill.progress = BackfillProgress(
        phase="copy",
        lower_bound=upper - timedelta(days=10),
        upper_bound=upper,
        copy_done_from=upper - timedelta(days=4),
    )
    assert backfill.backfill_phase == "copy"
    assert backfill.backfill_progress == 40.0

    backfill.progress.copy_done_from = None
    assert backfill.backfill_progress == 0.0

    for phase in ("refresh", "done"):
        backfill.progress.phase = phase
        assert backfill.backfill_progress == 100.0


def test_progress_uses_retention() -> None:
    backfill = make_backfill(**{CONF_RETENTION_RAW_DAYS: 10})
    upper = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    backfill.progress = BackfillProgress(
        phase="copy",
        lower_bound=upper - timedelta(days=1000),  # older than retention: not copied
        upper_bound=upper,
        copy_done_from=upper - timedelta(days=5),
    )
    assert backfill.backfill_progress == pytest.approx(50.0, abs=0.1)


async def test_run_gives_up_after_five_failures(hass: HomeAssistant) -> None:
    backfill = make_backfill(hass)
    with patch.object(backfill, "run_once", AsyncMock(side_effect=RuntimeError("boom"))) as once:
        await backfill.run(MagicMock())
    assert once.await_count == backfill_module.MAX_FAILURES
    assert backfill.gave_up
    issue = ir.async_get(hass).async_get_issue(DOMAIN, ISSUE_BACKFILL_FAILED)
    assert issue is not None
    assert "boom" in issue.translation_placeholders["error"]

    # Not restarted by a later reconnection
    entry = backfill._entry
    await backfill.async_on_ready(MagicMock())
    entry.async_create_background_task.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [TimeoutError(), asyncpg.QueryCanceledError("canceling statement due to statement timeout")],
    ids=["client_timeout", "statement_timeout"],
)
async def test_timeouts_count_as_failures(hass: HomeAssistant, error: Exception) -> None:
    """A statement that runs too long would again: it counts, unlike a lost connection."""
    assert not backfill_module.is_connection_error(error)
    backfill = make_backfill(hass)
    with patch.object(backfill, "run_once", AsyncMock(side_effect=error)) as once:
        await backfill.run(MagicMock())
    assert once.await_count == backfill_module.MAX_FAILURES
    assert backfill.gave_up
    assert ir.async_get(hass).async_get_issue(DOMAIN, ISSUE_BACKFILL_FAILED) is not None


async def test_run_recovers_and_clears_the_failure_issue(hass: HomeAssistant) -> None:
    ir.async_create_issue(
        hass,
        DOMAIN,
        ISSUE_BACKFILL_FAILED,
        is_fixable=False,
        severity=ir.IssueSeverity.ERROR,
        translation_key=ISSUE_BACKFILL_FAILED,
    )
    backfill = make_backfill(hass)
    once = AsyncMock(side_effect=[RuntimeError("boom"), None])
    with patch.object(backfill, "run_once", once):
        await backfill.run(MagicMock())
    assert once.await_count == 2
    assert not backfill.gave_up
    assert ir.async_get(hass).async_get_issue(DOMAIN, ISSUE_BACKFILL_FAILED) is None


async def test_connection_errors_do_not_count(hass: HomeAssistant) -> None:
    backfill = make_backfill(hass)
    errors = [asyncpg.ConnectionDoesNotExistError("gone")] * 7 + [None]
    with (
        patch.object(backfill, "run_once", AsyncMock(side_effect=errors)) as once,
        patch.object(backfill_module.asyncio, "sleep", AsyncMock()),
    ):
        await backfill.run(MagicMock())
    assert once.await_count == 8
    assert not backfill.gave_up


async def test_waits_for_live_data() -> None:
    backfill = make_backfill(exporter_state=WriterState.DISCONNECTED)
    spool = SimpleNamespace(pending_records=3)
    backfill._spool = spool  # type: ignore[assignment]
    waiter = asyncio.create_task(backfill._wait_for_live())
    await asyncio.sleep(0.01)
    assert not waiter.done()
    backfill._exporter.state = WriterState.CONNECTED  # type: ignore[misc]
    await asyncio.sleep(0.01)
    assert not waiter.done()  # spool still has records to replay
    spool.pending_records = 0
    async with asyncio.timeout(1):
        await waiter


async def test_on_ready_starts_once() -> None:
    backfill = make_backfill()
    entry = backfill._entry
    started = asyncio.Event()
    release = asyncio.Event()

    async def fake_run(_pool: Any) -> None:
        started.set()
        await release.wait()

    def create_task(_hass: Any, coro: Any, _name: str) -> asyncio.Task[None]:
        return asyncio.create_task(coro)

    entry.async_create_background_task.side_effect = create_task
    with patch.object(backfill, "run", fake_run):
        await backfill.async_on_ready(MagicMock())
        await started.wait()
        await backfill.async_on_ready(MagicMock())  # already running
        assert entry.async_create_background_task.call_count == 1
        await backfill.stop()
        assert not backfill.running

        backfill.progress = BackfillProgress(phase="done")
        await backfill.async_on_ready(MagicMock())  # finished
        assert entry.async_create_background_task.call_count == 1


async def test_changed_options_check_a_finished_backfill_again() -> None:
    backfill = make_backfill()
    backfill.progress = BackfillProgress(phase="done")
    create_task = backfill._entry.async_create_background_task
    create_task.side_effect = lambda hass, coro, name: coro.close() or MagicMock()

    await backfill.async_on_ready(MagicMock())
    create_task.assert_not_called()
    await backfill.async_options_changed(None)  # no database: wait for it
    create_task.assert_not_called()
    await backfill.async_on_ready(MagicMock())
    create_task.assert_called_once()


async def test_options_changed_during_a_run_are_checked_before_it_ends() -> None:
    backfill = make_backfill(MagicMock())
    runs = 0

    async def run_once(pool: Any) -> None:
        nonlocal runs
        runs += 1
        if runs == 1:
            await backfill.async_options_changed(None)

    with (
        patch.object(backfill, "run_once", run_once),
        patch("custom_components.timescaledb_exporter.db.backfill.ir"),
    ):
        await backfill.run(MagicMock())
    assert runs == 2


async def test_housekeeping_skips_without_pool() -> None:
    housekeeping = Housekeeping(MagicMock(), MagicMock(), lambda: None)
    await housekeeping.run_once()  # no error, nothing to do


# ── drop_legacy_data service ────────────────────────────────────────────────


@pytest.fixture
async def loaded_entry(
    hass: HomeAssistant, mock_config_data: dict, mock_options: dict, mock_pool: MagicMock
) -> MockConfigEntry:
    """Set up the integration with the database mocked and READY."""
    entry = MockConfigEntry(domain=DOMAIN, data=mock_config_data, options=mock_options)
    entry.add_to_hass(hass)
    connection = "custom_components.timescaledb_exporter.db.connection"
    with (
        patch(f"{connection}.create_pool", AsyncMock(return_value=mock_pool)),
        patch(f"{connection}.MigrationManager") as manager_cls,
        patch(f"{connection}.apply_retention_policies", AsyncMock()),
        patch(f"{connection}.apply_compression_policy", AsyncMock()),
        patch(f"{connection}.apply_events_retention", AsyncMock()),
        patch(f"{connection}.ensure_time_weighted", AsyncMock()),
        patch.object(LegacyBackfill, "async_on_ready", AsyncMock()),
        patch.object(Housekeeping, "async_on_ready", AsyncMock()),
    ):
        manager_cls.return_value.migrate = AsyncMock(return_value=0)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        async with asyncio.timeout(5):
            await entry.runtime_data.supervisor.wait_ready()
    return entry


DROP = "custom_components.timescaledb_exporter.drop_legacy_data"


async def _call(hass: HomeAssistant, **data: Any) -> None:
    await hass.services.async_call(DOMAIN, SERVICE_DROP_LEGACY_DATA, data, blocking=True)


async def test_service_drops_and_clears_issue(
    hass: HomeAssistant, loaded_entry: MockConfigEntry
) -> None:
    ir.async_create_issue(
        hass,
        DOMAIN,
        ISSUE_LEGACY_DATA_READY_TO_DROP,
        is_fixable=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key=ISSUE_LEGACY_DATA_READY_TO_DROP,
    )
    with patch(DROP, AsyncMock(return_value=True)) as drop:
        await _call(hass, include_aggregates=True)
    assert drop.await_args.args[1] is True
    assert ir.async_get(hass).async_get_issue(DOMAIN, ISSUE_LEGACY_DATA_READY_TO_DROP) is None

    with patch(DROP, AsyncMock(return_value=False)) as drop:
        await _call(hass)
    assert drop.await_args.args[1] is False  # default


async def test_service_refusal(hass: HomeAssistant, loaded_entry: MockConfigEntry) -> None:
    refused = LegacyDropRefused("backfill_not_done", {"phase": "copy"})
    with (
        patch(DROP, AsyncMock(side_effect=refused)),
        pytest.raises(ServiceValidationError) as err,
    ):
        await _call(hass)
    assert err.value.translation_key == "backfill_not_done"
    assert err.value.translation_placeholders == {"phase": "copy"}


async def test_service_needs_a_ready_database(
    hass: HomeAssistant, loaded_entry: MockConfigEntry
) -> None:
    loaded_entry.runtime_data.supervisor.state = SupervisorState.CONNECTING
    with pytest.raises(ServiceValidationError) as err:
        await _call(hass)
    assert err.value.translation_key == "database_not_ready"


async def test_service_needs_a_loaded_entry(
    hass: HomeAssistant, loaded_entry: MockConfigEntry
) -> None:
    assert await hass.config_entries.async_unload(loaded_entry.entry_id)
    with pytest.raises(ServiceValidationError) as err:
        await _call(hass)
    assert err.value.translation_key == "not_loaded"
