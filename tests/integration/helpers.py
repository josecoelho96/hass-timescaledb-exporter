"""Shared helpers for the TimescaleDB integration tests."""

from __future__ import annotations

import asyncio
import time

import asyncpg

from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager

# Pool settings for tests that cut the connection, matching create_pool() in
# db/connection.py. Since asyncpg 0.32 a pool keeps min_size connections open by
# reconnecting in the background; during a simulated outage those attempts fail
# with errors nobody retrieves, which fails the test at teardown.
# No SSL: if a connection attempt is cancelled while asyncpg asks the server for SSL,
# asyncpg leaves an exception nobody retrieves, which fails the test at teardown.
OUTAGE_POOL = {"init_size": 1, "min_size": 0, "max_size": 2, "ssl": False}

# A TimescaleDB job runs in a background worker whose backend_type is the job's
# application name, e.g. "Refresh Continuous Aggregate Policy [1002]".
_RUNNING_JOBS_SQL = """
SELECT COUNT(*) FROM pg_stat_activity
WHERE backend_type LIKE '% [%]'
  AND backend_type NOT LIKE 'TimescaleDB Background Worker%'
"""


async def wait_for_running_jobs(conn: asyncpg.Connection, max_wait: float = 30.0) -> None:
    """Wait until no TimescaleDB policy job is running (D2 in the plan).

    Unscheduling a job with ``alter_job(..., scheduled => false)`` doesn't stop
    a run that is already in progress. Dropping objects while one runs can
    deadlock or block, so callers unschedule the jobs first and then wait here.
    """
    deadline = time.monotonic() + max_wait
    while await conn.fetchval(_RUNNING_JOBS_SQL):
        if time.monotonic() > deadline:
            rows = await conn.fetch(
                "SELECT pid, backend_type, state, query FROM pg_stat_activity "
                "WHERE backend_type LIKE '% [%]'"
            )
            raise TimeoutError(f"TimescaleDB jobs still running after {max_wait}s: {rows}")
        await asyncio.sleep(0.1)


async def pause_policy_jobs(conn: asyncpg.Connection) -> None:
    """Unschedule every TimescaleDB policy job and wait for running ones to end.

    Policy jobs run as soon as they're created. Tests that compress or drop
    objects themselves call this first so a job can't race them (for example
    compressing the same chunk at the same moment, which fails even with
    ``if_not_compressed => TRUE``). Jobs created afterwards are not affected.
    """
    await conn.execute(
        "SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs "
        "WHERE proc_schema = '_timescaledb_functions'"
    )
    await wait_for_running_jobs(conn)


async def migrate(manager: MigrationManager, attempts: int = 3) -> int:
    """Run ``manager.migrate()``, retrying on deadlock (D1 in the plan).

    On a fresh DB the V005 refresh jobs start as soon as V005 commits and can
    deadlock with V007's ALTER MATERIALIZED VIEW. A failed migration rolls back
    as a whole and earlier ones stay committed, so a retry is safe. Returns the
    number of migrations applied across all attempts, like ``migrate()``.
    """
    await manager.initialize()
    before = len(await manager.get_applied_versions())
    for attempt in range(1, attempts + 1):
        try:
            await manager.migrate()
            break
        except asyncpg.DeadlockDetectedError:
            if attempt == attempts:
                raise
            await asyncio.sleep(0.5)
    return len(await manager.get_applied_versions()) - before


async def clean_db(dsn: str) -> None:
    """Drop all test objects using a raw connection (no custom codecs)."""
    conn = await asyncpg.connect(dsn=dsn)
    try:
        # Disable scheduled background jobs to avoid deadlocks on DROP
        try:
            jobs = await conn.fetch(
                "SELECT job_id FROM timescaledb_information.jobs "
                "WHERE proc_schema = '_timescaledb_functions'"
            )
            for job in jobs:
                await conn.execute("SELECT alter_job($1, scheduled => false)", job["job_id"])
        except (asyncpg.UndefinedTableError, asyncpg.UndefinedFunctionError):
            pass

        # Unscheduling doesn't stop a run already in progress: wait for it
        # to finish before dropping the objects it works on (D2).
        await wait_for_running_jobs(conn)

        await conn.execute("DROP VIEW IF EXISTS ha_states_with_attributes CASCADE")

        await conn.execute("DROP MATERIALIZED VIEW IF EXISTS ha_states_hourly_tw CASCADE")

        # Drop continuous aggregates top-down (CASCADE removes their policies),
        # both the v2 ones and the *_legacy ones renamed by V008.
        for suffix in ("", "_legacy"):
            for view in (
                "ha_state_changes_daily",
                "ha_state_changes_hourly",
                "ha_states_daily",
                "ha_states_hourly",
                "ha_states_5min",
            ):
                await conn.execute(f"DROP MATERIALIZED VIEW IF EXISTS {view}{suffix} CASCADE")
        for table in (
            "ha_states",
            "ha_states_legacy",
            "ha_state_attributes",
            "ha_dead_letter",
            "ha_events",
            "ha_backfill_progress",
            "ha_lifecycle",
            "ha_entity_metadata",
            "ha_entity_renames",
            "schema_migrations",
        ):
            await conn.execute(f"DROP TABLE IF EXISTS {table} CASCADE")
        for function in (
            "ha_time_weighted(text, timestamptz, timestamptz, interval)",
            "ha_entity_id_history(text)",
            "ha_current_entity_id(text)",
        ):
            await conn.execute(f"DROP FUNCTION IF EXISTS {function} CASCADE")
    finally:
        await conn.close()


class OutageProxy:
    """TCP proxy in front of PostgreSQL that can simulate the server going away."""

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self.down = False
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def close(self) -> None:
        self.cut()
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    def cut(self) -> None:
        """Drop every open connection and refuse new ones until restore()."""
        self.down = True
        for writer in list(self._writers):
            writer.transport.abort()
        self._writers.clear()

    def restore(self) -> None:
        self.down = False

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.down:
            writer.transport.abort()
            return
        try:
            up_reader, up_writer = await asyncio.open_connection(*self._target)
        except OSError:
            writer.transport.abort()
            return
        self._writers.update((writer, up_writer))

        async def pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            try:
                while data := await src.read(65536):
                    dst.write(data)
                    await dst.drain()
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                dst.transport.abort()

        await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))
        self._writers.difference_update((writer, up_writer))
