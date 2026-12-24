"""Tests for the optional time-weighted aggregate (WP9)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest

from custom_components.timescaledb_exporter.db.aggregates import refresh_aggregates
from custom_components.timescaledb_exporter.db.sql import (
    CAGG_REFRESH_ORDER,
    CREATE_TOOLKIT_SQL,
    REFRESH_CAGG_SQL,
    TW_CAGG,
    TW_FILL_TASK,
    TW_FUNCTION_SQL,
    TW_START_FILL_SQL,
)
from custom_components.timescaledb_exporter.db.time_weighted import ensure_time_weighted

END = datetime.now(UTC) - timedelta(days=1)
START = END - timedelta(days=5)


def make_conn(*, tw_error: Exception | None = None, exists: bool = True) -> AsyncMock:
    async def execute(sql: str, *args: Any, **kwargs: Any) -> str:
        if tw_error is not None and args and args[0] == TW_CAGG:
            raise tw_error
        return "OK"

    conn = AsyncMock()
    conn.execute.side_effect = execute
    conn.fetchval.return_value = exists
    transaction = MagicMock()
    transaction.__aenter__ = AsyncMock()
    transaction.__aexit__ = AsyncMock(return_value=False)
    conn.transaction = MagicMock(return_value=transaction)
    return conn


def make_pool(conn: AsyncMock) -> MagicMock:
    pool = MagicMock()
    pool.acquire.return_value.__aenter__ = AsyncMock(return_value=conn)
    pool.acquire.return_value.__aexit__ = AsyncMock(return_value=False)
    return pool


def refreshed(conn: AsyncMock) -> list[str]:
    return [c.args[1] for c in conn.execute.call_args_list if c.args[0] == REFRESH_CAGG_SQL]


async def test_refresh_includes_the_aggregate_first() -> None:
    conn = make_conn()
    await refresh_aggregates(conn, START, END)
    assert refreshed(conn) == [TW_CAGG, *CAGG_REFRESH_ORDER]


async def test_broken_extension_does_not_hold_up_the_other_aggregates(
    caplog: pytest.LogCaptureFixture,
) -> None:
    conn = make_conn(tw_error=asyncpg.UndefinedFileError("could not access file"))
    await refresh_aggregates(conn, START, END)
    assert refreshed(conn) == [TW_CAGG, *CAGG_REFRESH_ORDER]
    conn.execute.assert_any_await(TW_START_FILL_SQL, TW_FILL_TASK)
    assert f"Couldn't refresh {TW_CAGG}" in caplog.text


@pytest.mark.parametrize(
    "error",
    [OSError("reset"), asyncpg.DeadlockDetectedError(), asyncpg.QueryCanceledError()],
)
async def test_transient_errors_fail_the_refresh(error: Exception) -> None:
    """The caller retries the whole refresh."""
    conn = make_conn(tw_error=error)
    with pytest.raises(type(error)):
        await refresh_aggregates(conn, START, END)
    assert refreshed(conn) == [TW_CAGG]


async def test_setup_without_the_right_to_create_the_extension() -> None:
    conn = make_conn()
    conn.fetchrow.return_value = {"installed": False, "available": True}
    conn.execute.side_effect = asyncpg.InsufficientPrivilegeError("permission denied")
    assert not await ensure_time_weighted(make_pool(conn))
    conn.execute.assert_awaited_once_with(CREATE_TOOLKIT_SQL)


async def test_setup_keeps_an_existing_aggregate() -> None:
    conn = make_conn()
    conn.fetchrow.return_value = {"installed": True, "available": True}
    assert await ensure_time_weighted(make_pool(conn))
    conn.execute.assert_awaited_once_with(TW_FUNCTION_SQL)
