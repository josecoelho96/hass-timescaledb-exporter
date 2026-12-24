"""Diagnostics support for TimescaleDB Exporter."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import asdict
import logging
import re
from typing import Any

import asyncpg
from homeassistant.components.diagnostics import REDACTED, async_redact_data
from homeassistant.const import CONF_PASSWORD, CONF_USERNAME
from homeassistant.core import HomeAssistant

from . import TimescaleDBExporterConfigEntry
from .db.backfill import is_connection_error, read_progress
from .db.sql import (
    DIAG_COMPRESSION_SQL,
    DIAG_DATABASE_SIZE_SQL,
    DIAG_DEAD_LETTERS_SQL,
    DIAG_HYPERTABLES_SQL,
    DIAG_LIFECYCLE_SQL,
    DIAG_RENAMES_SQL,
    DIAG_SCHEMA_VERSION_SQL,
    DIAG_TRACKED_ENTITIES_SQL,
)

_LOGGER = logging.getLogger(__name__)

REDACT_KEYS = {CONF_PASSWORD, CONF_USERNAME}
QUERY_TIMEOUT = 10  # seconds, per query
TOTAL_TIMEOUT = 30  # seconds, for all queries together


def _value(sql: str) -> Callable[[asyncpg.Connection], Awaitable[Any]]:
    async def _fetch(conn: asyncpg.Connection) -> Any:
        return await conn.fetchval(sql, timeout=QUERY_TIMEOUT)

    return _fetch


def _rows(sql: str) -> Callable[[asyncpg.Connection], Awaitable[Any]]:
    async def _fetch(conn: asyncpg.Connection) -> Any:
        return [dict(row) for row in await conn.fetch(sql, timeout=QUERY_TIMEOUT)]

    return _fetch


async def _backfill_row(conn: asyncpg.Connection) -> dict[str, Any] | None:
    progress = await read_progress(conn)
    return asdict(progress) if progress is not None else None


DATABASE_QUERIES: dict[str, Callable[[asyncpg.Connection], Awaitable[Any]]] = {
    "schema_version": _value(DIAG_SCHEMA_VERSION_SQL),
    "database_size_bytes": _value(DIAG_DATABASE_SIZE_SQL),
    "hypertables": _rows(DIAG_HYPERTABLES_SQL),
    "compression_stats": _rows(DIAG_COMPRESSION_SQL),
    "tracked_entities": _value(DIAG_TRACKED_ENTITIES_SQL),
    "dead_letters": _value(DIAG_DEAD_LETTERS_SQL),
    "entity_renames": _value(DIAG_RENAMES_SQL),
    "backfill_progress": _backfill_row,
    "recent_lifecycle": _rows(DIAG_LIFECYCLE_SQL),
}


def _error_text(err: Exception, username: str) -> str:
    """Describe an error without the username, which login errors quote."""
    text = f"{type(err).__name__}: {err}"
    if not username:
        return text
    return re.sub(rf"(?<!\w){re.escape(username)}(?!\w)", lambda _: REDACTED, text)


async def _async_database_info(pool: asyncpg.Pool, username: str) -> dict[str, Any]:
    """Run each query on its own, so one that fails doesn't hide the others."""
    info: dict[str, Any] = {}
    errors: dict[str, str] = {}
    try:
        async with (
            asyncio.timeout(TOTAL_TIMEOUT),
            pool.acquire(timeout=QUERY_TIMEOUT) as conn,
        ):
            for key, query in DATABASE_QUERIES.items():
                try:
                    info[key] = await query(conn)
                except Exception as err:
                    if is_connection_error(err):
                        raise
                    _LOGGER.debug("Diagnostics query %s failed", key, exc_info=True)
                    errors[key] = _error_text(err, username)
    except Exception as err:
        info["error"] = _error_text(err, username)
    if errors:
        info["errors"] = errors
    return info


async def async_get_config_entry_diagnostics(
    hass: HomeAssistant, entry: TimescaleDBExporterConfigEntry
) -> dict[str, Any]:
    """Return diagnostics for a config entry."""
    runtime = entry.runtime_data
    exporter = runtime.exporter
    spool = runtime.spool
    backfill = runtime.backfill
    pool = runtime.pool

    if pool is None:
        database = {"error": f"not connected (supervisor state: {runtime.supervisor.state})"}
    else:
        database = await _async_database_info(pool, entry.data.get(CONF_USERNAME, ""))

    return {
        "config_entry": async_redact_data(dict(entry.data), REDACT_KEYS),
        "options": dict(entry.options),
        "supervisor": {"state": str(runtime.supervisor.state)},
        "exporter": {
            "state": str(exporter.state),
            "queue_size": exporter.queue_size,
            **asdict(exporter.stats),
        },
        "spool": {
            "enabled": spool.enabled,
            "max_bytes": spool.max_bytes,
            "segments": spool.segment_count,
            "bytes": spool.size_bytes,
            "pending": spool.pending_records,
            "corrupt_records": spool.corrupt_records,
            "dropped_records": spool.dropped_records,
            "load_failed": spool.load_failed,
        },
        "backfill": {
            "phase": backfill.backfill_phase,
            "progress": backfill.backfill_progress,
            "running": backfill.running,
            "gave_up": backfill.gave_up,
        },
        "database": database,
        "pool": (
            {
                "size": pool.get_size(),
                "free_size": pool.get_idle_size(),
                "min_size": pool.get_min_size(),
                "max_size": pool.get_max_size(),
            }
            if pool is not None
            else None
        ),
    }
