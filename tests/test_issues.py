"""Tests for the Repairs issues about the connection and the spool (WP8)."""

from __future__ import annotations

from types import SimpleNamespace

from homeassistant.core import HomeAssistant
from homeassistant.helpers import issue_registry as ir
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter.const import (
    DOMAIN,
    ISSUE_DB_UNREACHABLE,
    ISSUE_SPOOL_NEAR_FULL,
    SupervisorState,
    WriterState,
)
from custom_components.timescaledb_exporter.db.connection import ConnectionSupervisor
from custom_components.timescaledb_exporter.db.writer import TimescaleExporter
from custom_components.timescaledb_exporter.issues import IssueMonitor

MIB = 1048576


class Setup:
    """An IssueMonitor on stand-ins whose state the test sets."""

    def __init__(self, hass: HomeAssistant, data: dict) -> None:
        self.hass = hass
        self.exporter = SimpleNamespace(state=WriterState.CONNECTED, disconnected_for=None)
        self.supervisor = SimpleNamespace(state=SupervisorState.READY, unreachable_for=None)
        self.spool = SimpleNamespace(size_bytes=0, max_bytes=100 * MIB)
        self.monitor = IssueMonitor(
            hass,
            MockConfigEntry(domain=DOMAIN, data=data),
            self.exporter,
            self.supervisor,
            self.spool,
        )

    def check(self, issue_id: str) -> ir.IssueEntry | None:
        self.monitor.async_check()
        return ir.async_get(self.hass).async_get_issue(DOMAIN, issue_id)


@pytest.fixture
def setup(hass: HomeAssistant, mock_config_data: dict) -> Setup:
    """Return a monitor with a healthy connection and an empty spool."""
    return Setup(hass, mock_config_data)


async def test_unreachable_after_five_minutes_until_connected(setup: Setup) -> None:
    exporter = setup.exporter
    exporter.state = WriterState.DISCONNECTED
    exporter.disconnected_for = 299
    assert setup.check(ISSUE_DB_UNREACHABLE) is None

    exporter.disconnected_for = 300
    issue = setup.check(ISSUE_DB_UNREACHABLE)
    assert issue is not None
    assert issue.severity is ir.IssueSeverity.ERROR
    assert issue.is_fixable is False
    assert issue.translation_placeholders == {
        "host": "localhost",
        "port": "5432",
        "database": "homeassistant",
    }

    # Migrating again after the outage isn't CONNECTED yet.
    exporter.state = WriterState.STARTING
    setup.supervisor.state = SupervisorState.MIGRATING
    assert setup.check(ISSUE_DB_UNREACHABLE) is not None

    exporter.state = WriterState.CONNECTED
    exporter.disconnected_for = None
    assert setup.check(ISSUE_DB_UNREACHABLE) is None


async def test_unreachable_since_startup(setup: Setup) -> None:
    """Without a first connection the writer is never DISCONNECTED."""
    setup.exporter.state = WriterState.STARTING
    setup.supervisor.state = SupervisorState.CONNECTING
    setup.supervisor.unreachable_for = 299
    assert setup.check(ISSUE_DB_UNREACHABLE) is None
    setup.supervisor.unreachable_for = 300
    assert setup.check(ISSUE_DB_UNREACHABLE) is not None

    # The server answers, but rejects the credentials: the reauth flow covers that.
    setup.supervisor.state = SupervisorState.AUTH_FAILED
    setup.supervisor.unreachable_for = None
    assert setup.check(ISSUE_DB_UNREACHABLE) is None


async def test_spool_near_full_has_hysteresis(setup: Setup) -> None:
    spool = setup.spool
    spool.size_bytes = 80 * MIB - 1
    assert setup.check(ISSUE_SPOOL_NEAR_FULL) is None
    spool.size_bytes = 80 * MIB
    issue = setup.check(ISSUE_SPOOL_NEAR_FULL)
    assert issue is not None
    assert issue.severity is ir.IssueSeverity.WARNING
    assert issue.translation_placeholders == {"max_mb": "100"}
    spool.size_bytes = 50 * MIB
    assert setup.check(ISSUE_SPOOL_NEAR_FULL) is not None
    spool.size_bytes = 50 * MIB - 1
    assert setup.check(ISSUE_SPOOL_NEAR_FULL) is None


async def test_disabling_the_spool_clears_its_issue(setup: Setup) -> None:
    setup.spool.size_bytes = 90 * MIB
    assert setup.check(ISSUE_SPOOL_NEAR_FULL) is not None
    setup.spool.max_bytes = 0
    assert setup.check(ISSUE_SPOOL_NEAR_FULL) is None


async def test_another_entrys_issue_is_kept(
    hass: HomeAssistant, setup: Setup, mock_config_data: dict
) -> None:
    setup.spool.size_bytes = 90 * MIB
    assert setup.check(ISSUE_SPOOL_NEAR_FULL) is not None
    healthy = Setup(hass, mock_config_data)
    assert healthy.check(ISSUE_SPOOL_NEAR_FULL) is not None
    healthy.monitor.async_stop()
    assert setup.check(ISSUE_SPOOL_NEAR_FULL) is not None


async def test_durations_follow_the_states(hass: HomeAssistant, mock_config_data: dict) -> None:
    """The real writer and supervisor report how long they've been cut off."""
    exporter = TimescaleExporter(pool=None)
    assert exporter.disconnected_for is None
    exporter._set_state(WriterState.DISCONNECTED)
    assert exporter.disconnected_for is not None
    exporter._set_state(WriterState.CONNECTED)
    assert exporter.disconnected_for is None

    entry = MockConfigEntry(domain=DOMAIN, data=mock_config_data)
    supervisor = ConnectionSupervisor(hass, entry, exporter)
    supervisor._unreachable_since -= 100
    assert (supervisor.unreachable_for or 0) >= 100
    supervisor._set_state(SupervisorState.MIGRATING)
    assert supervisor.unreachable_for is None
