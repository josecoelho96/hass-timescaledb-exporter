"""Shared helpers for the TimescaleDB integration tests."""

from __future__ import annotations

import asyncio
import time

import asyncpg

from custom_components.timescaledb_exporter.db.migrations.manager import MigrationManager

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
