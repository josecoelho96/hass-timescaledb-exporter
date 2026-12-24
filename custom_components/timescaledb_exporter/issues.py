"""Repairs issues about the database connection and the disk spool (WP8).

The two issues follow conditions that develop over time, so they are checked
periodically. The issues about the legacy data are raised by db/backfill.py.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from homeassistant.const import CONF_HOST, CONF_PORT
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.event import async_track_time_interval

from .const import (
    CONF_DATABASE,
    DOMAIN,
    ISSUE_DB_UNREACHABLE,
    ISSUE_SPOOL_NEAR_FULL,
    SupervisorState,
    WriterState,
)

if TYPE_CHECKING:
    from homeassistant.config_entries import ConfigEntry

    from .db.connection import ConnectionSupervisor
    from .db.writer import TimescaleExporter
    from .spool import DiskSpool

CHECK_INTERVAL = timedelta(seconds=30)
UNREACHABLE_AFTER = 300  # seconds
# Fractions of the spool's size limit at which its issue is raised and cleared.
SPOOL_RAISE_AT = 0.8
SPOOL_CLEAR_BELOW = 0.5


class IssueMonitor:
    """Raise and clear ``db_unreachable`` and ``spool_near_full``."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        exporter: TimescaleExporter,
        supervisor: ConnectionSupervisor,
        spool: DiskSpool,
    ) -> None:
        """Initialize the monitor (async_start() starts it)."""
        self._hass = hass
        self._entry = entry
        self._exporter = exporter
        self._supervisor = supervisor
        self._spool = spool
        # Issues raised here: another config entry's issue must not be cleared.
        self._raised: set[str] = set()
        self._cancel: CALLBACK_TYPE | None = None

    @callback
    def async_start(self) -> None:
        """Start checking periodically."""
        self._cancel = async_track_time_interval(
            self._hass,
            self.async_check,
            CHECK_INTERVAL,
            name="timescaledb_exporter issue check",
            cancel_on_shutdown=True,
        )

    @callback
    def async_stop(self) -> None:
        """Stop checking and clear the issues: nothing would clear them later."""
        if self._cancel is not None:
            self._cancel()
            self._cancel = None
        self._clear(ISSUE_DB_UNREACHABLE)
        self._clear(ISSUE_SPOOL_NEAR_FULL)

    @callback
    def async_check(self, _now: datetime | None = None) -> None:
        """Raise or clear each issue according to the current state."""
        self._check_connection()
        self._check_spool()

    def _check_connection(self) -> None:
        # The writer is only DISCONNECTED while it has a pool. With the database down
        # since startup, or during a migration, only the supervisor notices.
        unreachable_for = max(
            self._exporter.disconnected_for or 0, self._supervisor.unreachable_for or 0
        )
        if (
            self._exporter.state == WriterState.CONNECTED
            # The server answers; the reauth flow tells the user what to do.
            or self._supervisor.state == SupervisorState.AUTH_FAILED
        ):
            self._clear(ISSUE_DB_UNREACHABLE)
        elif unreachable_for >= UNREACHABLE_AFTER:
            data = self._entry.data
            self._raise(
                ISSUE_DB_UNREACHABLE,
                ir.IssueSeverity.ERROR,
                {
                    "host": str(data.get(CONF_HOST)),
                    "port": str(data.get(CONF_PORT)),
                    "database": str(data.get(CONF_DATABASE)),
                },
            )

    def _check_spool(self) -> None:
        size, limit = self._spool.size_bytes, self._spool.max_bytes
        if limit <= 0 or size < limit * SPOOL_CLEAR_BELOW:
            self._clear(ISSUE_SPOOL_NEAR_FULL)
        elif size >= limit * SPOOL_RAISE_AT:
            self._raise(
                ISSUE_SPOOL_NEAR_FULL,
                ir.IssueSeverity.WARNING,
                {"max_mb": str(limit // 1048576)},
            )

    def _raise(
        self, issue_id: str, severity: ir.IssueSeverity, placeholders: dict[str, str]
    ) -> None:
        self._raised.add(issue_id)
        # Does nothing if the same issue exists already.
        ir.async_create_issue(
            self._hass,
            DOMAIN,
            issue_id,
            is_fixable=False,
            severity=severity,
            translation_key=issue_id,
            translation_placeholders=placeholders,
        )

    def _clear(self, issue_id: str) -> None:
        if issue_id in self._raised:
            self._raised.discard(issue_id)
            ir.async_delete_issue(self._hass, DOMAIN, issue_id)
