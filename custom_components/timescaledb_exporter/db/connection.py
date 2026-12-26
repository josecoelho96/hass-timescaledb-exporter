"""Connection supervisor: pool, migrations and policies, in the background.

WP3 in docs/IMPROVEMENT_PLAN.md. Home Assistant setup never waits for the
database: the exporter queues events from the start, and this supervisor
connects, migrates and hands the pool to the writer whenever the database
becomes reachable.

    CONNECTING ──pool created──▶ MIGRATING ──schema up to date──▶ READY
        ▲ │ auth rejected              ▲                            │
        │ ▼                            └──── request_remigrate() ◀──┘
    AUTH_FAILED: reauth flow started, but connecting (or migrating) keeps
    being retried with backoff, so the supervisor recovers by itself if the
    credentials start working again (e.g. a role created after HA started).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
import contextlib
import json
import logging
import time
from typing import TYPE_CHECKING, Any

import asyncpg
from homeassistant.config_entries import SOURCE_REAUTH
from homeassistant.const import CONF_HOST, CONF_PASSWORD, CONF_PORT, CONF_USERNAME

from ..const import (
    CONF_COMPRESSION_AFTER_DAYS,
    CONF_DATABASE,
    CONF_RETENTION_DAILY_DAYS,
    CONF_RETENTION_EVENTS_DAYS,
    CONF_RETENTION_HOURLY_DAYS,
    CONF_RETENTION_RAW_DAYS,
    CONF_SSL,
    DEFAULT_COMPRESSION_AFTER_DAYS,
    DEFAULT_RETENTION_DAILY_DAYS,
    DEFAULT_RETENTION_EVENTS_DAYS,
    DEFAULT_RETENTION_HOURLY_DAYS,
    DEFAULT_RETENTION_RAW_DAYS,
    DOMAIN,
    SupervisorState,
)
from .backfill import CONNECTION_ERRORS
from .migrations.manager import MigrationManager
from .policies import (
    apply_compression_policy,
    apply_events_retention,
    apply_retention_policies,
)
from .serialize import json_dumps
from .time_weighted import ensure_time_weighted
from .writer import backoff_delay

if TYPE_CHECKING:
    from homeassistant.config_entries import ConfigEntry
    from homeassistant.core import HomeAssistant

    from .writer import TimescaleExporter

_LOGGER = logging.getLogger(__name__)

# Credentials rejected by the server: start reauth (and keep retrying, in case
# the cause goes away by itself). A pg_hba.conf rejection is also SQLSTATE 28000,
# but new credentials can't fix it: see _is_auth_error().
AUTH_ERRORS: tuple[type[BaseException], ...] = (
    asyncpg.InvalidPasswordError,
    asyncpg.InvalidAuthorizationSpecificationError,
)

# Expected while the database is unreachable or starting; logged without a traceback.
EXPECTED_CONNECT_ERRORS: tuple[type[BaseException], ...] = (
    OSError,
    TimeoutError,
    asyncio.TimeoutError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
)

POOL_CLOSE_TIMEOUT = 10  # seconds before close() gives up and terminates the pool

type ReadyCallback = Callable[[asyncpg.Pool], Awaitable[None]]


async def create_pool(data: Mapping[str, Any]) -> asyncpg.Pool:
    """Create an asyncpg connection pool with JSONB codec support."""
    ssl_context: bool | str = "require" if data.get(CONF_SSL) else False

    async def init_connection(conn: asyncpg.Connection) -> None:
        await conn.set_type_codec(
            "jsonb",
            encoder=json_dumps,
            decoder=json.loads,
            schema="pg_catalog",
        )
        await conn.execute("SET timezone = 'UTC'")

    return await asyncpg.create_pool(
        host=data[CONF_HOST],
        port=int(data[CONF_PORT]),
        user=data[CONF_USERNAME],
        password=data[CONF_PASSWORD],
        database=data[CONF_DATABASE],
        ssl=ssl_context,
        # Open two connections up front but let the pool drain to zero. Since
        # asyncpg 0.32, min_size is a floor the pool reconnects to in the
        # background; reconnecting is the supervisor's job, not the pool's.
        init_size=2,
        min_size=0,
        max_size=10,
        command_timeout=60,
        init=init_connection,
    )


async def apply_policies(pool: asyncpg.Pool, options: Mapping[str, Any]) -> None:
    """Apply the retention and compression policies from the entry options."""
    await apply_retention_policies(
        pool,
        retention_raw_days=options.get(CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS),
        retention_hourly_days=options.get(
            CONF_RETENTION_HOURLY_DAYS, DEFAULT_RETENTION_HOURLY_DAYS
        ),
        retention_daily_days=options.get(CONF_RETENTION_DAILY_DAYS, DEFAULT_RETENTION_DAILY_DAYS),
    )
    await apply_events_retention(
        pool, options.get(CONF_RETENTION_EVENTS_DAYS, DEFAULT_RETENTION_EVENTS_DAYS)
    )
    await apply_compression_policy(
        pool,
        compression_after_days=options.get(
            CONF_COMPRESSION_AFTER_DAYS, DEFAULT_COMPRESSION_AFTER_DAYS
        ),
    )


def _policy_args(options: Mapping[str, Any]) -> tuple[Any, ...]:
    """Return the option values apply_policies() uses, for change detection."""
    return (
        options.get(CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS),
        options.get(CONF_RETENTION_HOURLY_DAYS, DEFAULT_RETENTION_HOURLY_DAYS),
        options.get(CONF_RETENTION_DAILY_DAYS, DEFAULT_RETENTION_DAILY_DAYS),
        options.get(CONF_COMPRESSION_AFTER_DAYS, DEFAULT_COMPRESSION_AFTER_DAYS),
        options.get(CONF_RETENTION_EVENTS_DAYS, DEFAULT_RETENTION_EVENTS_DAYS),
    )


def _is_auth_error(err: BaseException) -> bool:
    """Return True if ``err`` means the credentials were rejected.

    "no pg_hba.conf entry" (SSL required, host not allowed) shares SQLSTATE
    28000 with "role does not exist", but it's a server or network setting that
    reauth can't fix, so it's retried like any other connection error.
    """
    return isinstance(err, AUTH_ERRORS) and "pg_hba.conf" not in str(err)


class ConnectionSupervisor:
    """Own the connection pool and bring the schema up to date in the background."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        exporter: TimescaleExporter,
    ) -> None:
        """Initialize the supervisor (call run() as a background task)."""
        self._hass = hass
        self._entry = entry
        self._exporter = exporter
        self.state = SupervisorState.CONNECTING
        # Since when the database can't be reached (None: it can, as far as known).
        self._unreachable_since: float | None = time.monotonic()
        self.pool: asyncpg.Pool | None = None
        self._remigrate = asyncio.Event()
        self._ready = asyncio.Event()
        self._ready_callbacks: list[ReadyCallback] = []
        self._task: asyncio.Task[None] | None = None
        self._policy_lock = asyncio.Lock()
        # Policy option values last applied (None: not applied yet).
        self._applied_policy_args: tuple[Any, ...] | None = None

    # ── Public API ──────────────────────────────────────────────────────────

    def start(self) -> None:
        """Start run() as a config entry background task."""
        if self._task is None or self._task.done():
            self._task = self._entry.async_create_background_task(
                self._hass, self.run(), "timescaledb_exporter connection supervisor"
            )

    async def stop(self) -> None:
        """Cancel run(). The pool stays open, so the writer can still drain."""
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def close(self) -> None:
        """Close the pool, if there is one (after stop() and the writer's stop())."""
        pool, self.pool = self.pool, None
        self._ready.clear()
        if pool is None:
            return
        try:
            async with asyncio.timeout(POOL_CLOSE_TIMEOUT):
                await pool.close()
        except Exception:
            _LOGGER.debug("Pool didn't close cleanly; terminating it", exc_info=True)
            pool.terminate()

    def request_remigrate(self, reason: str = "A TimescaleDB table is missing") -> None:
        """Re-run migrations and policies, e.g. after the database was recreated.

        Safe to call repeatedly: requests made outside READY are ignored, since
        a migration cycle is already pending or under way.
        """
        if self.state == SupervisorState.READY and not self._remigrate.is_set():
            _LOGGER.warning("%s; re-running migrations", reason)
            self._remigrate.set()

    @property
    def unreachable_for(self) -> float | None:
        """Return for how many seconds connecting has failed or not finished, or None.

        Covers CONNECTING, and migrations that fail because the database went away.
        """
        if self._unreachable_since is None:
            return None
        return time.monotonic() - self._unreachable_since

    async def wait_ready(self) -> asyncpg.Pool:
        """Wait until the supervisor is READY and return the pool."""
        while True:
            await self._ready.wait()
            if self.pool is not None:
                return self.pool

    def add_ready_callback(self, cb: ReadyCallback) -> Callable[[], None]:
        """Run ``cb(pool)`` on every transition to READY (it must be idempotent).

        If already READY, the callback also runs now. Returns a remover.
        """
        self._ready_callbacks.append(cb)
        if self.state == SupervisorState.READY and self.pool is not None:
            self._entry.async_create_background_task(
                self._hass, self._run_callback(cb, self.pool), "timescaledb_exporter ready callback"
            )

        def _remove() -> None:
            with contextlib.suppress(ValueError):
                self._ready_callbacks.remove(cb)

        return _remove

    async def async_apply_policies(self) -> bool:
        """Apply the current options' policies now, if READY. Returns True if applied."""
        pool = self.pool
        if self.state != SupervisorState.READY or pool is None:
            return False
        await self._apply_policies(pool)
        return True

    async def _apply_policies(self, pool: asyncpg.Pool) -> None:
        """Apply the current options' policies, one caller at a time."""
        async with self._policy_lock:
            args = _policy_args(self._entry.options)
            await apply_policies(pool, self._entry.options)
            self._applied_policy_args = args

    # ── Main loop ───────────────────────────────────────────────────────────

    async def run(self) -> None:
        """Connect, migrate, hand the pool to the writer; re-migrate on request."""
        pool = await self._connect()
        self.pool = pool
        while True:
            self._exporter.set_pool(None)  # never write while the schema is unknown
            self._ready.clear()
            await self._migrate(pool)
            await self._become_ready(pool)
            await self._remigrate.wait()
            self._remigrate.clear()

    async def _connect(self) -> asyncpg.Pool:
        """Create the pool, retrying forever (auth errors included)."""
        if self.state != SupervisorState.AUTH_FAILED:
            self._set_state(SupervisorState.CONNECTING)
        attempt = 0
        while True:
            try:
                pool = await create_pool(self._entry.data)
            except Exception as err:
                attempt += 1
                if _is_auth_error(err):
                    self._on_auth_error(err)
                else:
                    self._log_retry("Can't connect to TimescaleDB", err, attempt)
                await asyncio.sleep(backoff_delay(attempt))
                continue
            if attempt:
                _LOGGER.warning("Connected to TimescaleDB after %d failed attempt(s)", attempt)
            return pool

    async def _migrate(self, pool: asyncpg.Pool) -> None:
        """Run migrations until they succeed, then apply the policies."""
        if self.state != SupervisorState.AUTH_FAILED:
            self._set_state(SupervisorState.MIGRATING)
        attempt = 0
        while True:
            try:
                applied = await MigrationManager(pool).migrate()
            except Exception as err:
                if not isinstance(err, CONNECTION_ERRORS):
                    self._unreachable_since = None
                elif self._unreachable_since is None:
                    self._unreachable_since = time.monotonic()
                attempt += 1
                delay = backoff_delay(attempt)
                if _is_auth_error(err):
                    self._on_auth_error(err)
                else:
                    _LOGGER.error(
                        "TimescaleDB migration failed (attempt %d, %r); retrying in %.0f s",
                        attempt,
                        err,
                        delay,
                        exc_info=attempt == 1 and not isinstance(err, EXPECTED_CONNECT_ERRORS),
                    )
                await asyncio.sleep(delay)
                continue
            if applied:
                _LOGGER.info("Applied %d database migration(s)", applied)
            break
        self._unreachable_since = None
        self._set_state(SupervisorState.MIGRATING)

        # Optional, so a failure only means that it's tried again on the next connection.
        try:
            await ensure_time_weighted(pool)
        except Exception:
            _LOGGER.warning("Failed to set up the time-weighted averages", exc_info=True)

        # Options saved while this runs are skipped by the options listener
        # (not READY yet), so apply again until what's applied is current.
        # There's no await between the last check and READY.
        for _ in range(3):
            try:
                await self._apply_policies(pool)
            except Exception:
                _LOGGER.warning("Failed to apply policies, using migration defaults", exc_info=True)
                break
            if self._applied_policy_args == _policy_args(self._entry.options):
                break

    def _on_auth_error(self, err: BaseException) -> None:
        """Enter AUTH_FAILED and start reauth (once); the caller keeps retrying."""
        if self.state == SupervisorState.AUTH_FAILED:
            _LOGGER.debug("TimescaleDB still rejects the credentials: %r", err)
            return
        self._set_state(SupervisorState.AUTH_FAILED)
        _LOGGER.error(
            "TimescaleDB rejected the credentials for %s (%r); re-authenticate to resume "
            "writing. State changes are queued until then",
            self._entry.title,
            err,
        )
        self._entry.async_start_reauth(self._hass)

    async def _become_ready(self, pool: asyncpg.Pool) -> None:
        self._set_state(SupervisorState.READY)
        self._exporter.set_pool(pool)
        self._ready.set()
        for cb in list(self._ready_callbacks):
            await self._run_callback(cb, pool)

    async def _run_callback(self, cb: ReadyCallback, pool: asyncpg.Pool) -> None:
        try:
            await cb(pool)
        except asyncio.CancelledError:
            raise
        except Exception:
            _LOGGER.exception("TimescaleDB ready callback %r failed", cb)

    # ── Helpers ─────────────────────────────────────────────────────────────

    def _set_state(self, new_state: SupervisorState) -> None:
        if new_state == self.state:
            return
        old, self.state = self.state, new_state
        connecting = new_state == SupervisorState.CONNECTING
        self._unreachable_since = time.monotonic() if connecting else None
        _LOGGER.debug("TimescaleDB supervisor state: %s -> %s", old, new_state)
        if old == SupervisorState.AUTH_FAILED:
            _LOGGER.warning("TimescaleDB accepted the credentials again")
            self._abort_reauth_flows()

    def _abort_reauth_flows(self) -> None:
        """Close reauth flows for this entry that are no longer needed."""
        flow_manager = self._hass.config_entries.flow
        try:
            flows = flow_manager.async_progress_by_handler(
                DOMAIN,
                match_context={"source": SOURCE_REAUTH, "entry_id": self._entry.entry_id},
            )
            for flow in flows:
                flow_manager.async_abort(flow["flow_id"])
        except Exception:
            _LOGGER.debug("Couldn't abort the pending reauth flow", exc_info=True)

    @staticmethod
    def _log_retry(what: str, err: BaseException, attempt: int) -> None:
        expected = isinstance(err, EXPECTED_CONNECT_ERRORS)
        if attempt == 1:
            _LOGGER.warning(
                "%s (%r); retrying in the background. State changes are queued meanwhile",
                what,
                err,
                exc_info=not expected,
            )
        else:
            _LOGGER.debug("%s (attempt %d): %r", what, attempt, err)
