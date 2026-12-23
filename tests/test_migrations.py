"""Tests for the SQL migration manager."""

from __future__ import annotations

from pathlib import Path
import re
from unittest.mock import AsyncMock, MagicMock

import pytest

from custom_components.timescaledb_exporter.const import Origin
from custom_components.timescaledb_exporter.db.migrations.manager import (
    Migration,
    MigrationManager,
)


@pytest.fixture
def tmp_versions_dir(tmp_path: Path) -> Path:
    """Create a temporary migrations/versions directory."""
    versions = tmp_path / "versions"
    versions.mkdir()
    return versions


@pytest.fixture
def mock_pool() -> MagicMock:
    """Return a mock asyncpg pool for migration tests."""
    pool = MagicMock()
    mock_conn = AsyncMock()
    mock_conn.execute = AsyncMock()
    mock_conn.fetch = AsyncMock(return_value=[])
    mock_conn.fetchrow = AsyncMock(return_value={"version": 0})

    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=mock_conn)
    ctx.__aexit__ = AsyncMock(return_value=False)
    pool.acquire.return_value = ctx

    # Transaction context manager (must be a plain MagicMock, not AsyncMock,
    # because conn.transaction() is a sync call returning an async CM)
    txn = MagicMock()
    txn.__aenter__ = AsyncMock(return_value=None)
    txn.__aexit__ = AsyncMock(return_value=False)
    mock_conn.transaction = MagicMock(return_value=txn)

    return pool


class TestLoadMigrations:
    """Tests for loading migration files."""

    async def test_load_from_directory(self, tmp_versions_dir: Path) -> None:
        """Test loading SQL files from a directory."""
        (tmp_versions_dir / "V001__create_extensions.sql").write_text("CREATE EXTENSION test;")
        (tmp_versions_dir / "V002__create_tables.sql").write_text("CREATE TABLE test();")

        manager = MigrationManager(MagicMock())
        manager._versions_dir = tmp_versions_dir

        migrations = await manager.load_migrations()
        assert len(migrations) == 2
        assert migrations[0].version == 1
        assert migrations[0].name == "create_extensions"
        assert migrations[1].version == 2
        assert migrations[1].name == "create_tables"

    async def test_load_empty_directory(self, tmp_versions_dir: Path) -> None:
        """Test loading from an empty directory."""
        manager = MigrationManager(MagicMock())
        manager._versions_dir = tmp_versions_dir

        migrations = await manager.load_migrations()
        assert len(migrations) == 0

    async def test_load_sorted_order(self, tmp_versions_dir: Path) -> None:
        """Test migrations are loaded in version order."""
        (tmp_versions_dir / "V003__third.sql").write_text("SELECT 3;")
        (tmp_versions_dir / "V001__first.sql").write_text("SELECT 1;")
        (tmp_versions_dir / "V002__second.sql").write_text("SELECT 2;")

        manager = MigrationManager(MagicMock())
        manager._versions_dir = tmp_versions_dir

        migrations = await manager.load_migrations()
        versions = [m.version for m in migrations]
        assert versions == [1, 2, 3]

    async def test_checksum_computed(self, tmp_versions_dir: Path) -> None:
        """Test that checksums are computed."""
        (tmp_versions_dir / "V001__test.sql").write_text("SELECT 1;")

        manager = MigrationManager(MagicMock())
        manager._versions_dir = tmp_versions_dir

        migrations = await manager.load_migrations()
        assert migrations[0].checksum is not None
        assert len(migrations[0].checksum) == 16

    async def test_nonexistent_directory(self) -> None:
        """Test that a missing directory returns empty list."""
        manager = MigrationManager(MagicMock())
        manager._versions_dir = Path("/nonexistent/path")

        assert await manager.load_migrations() == []


class TestMigrate:
    """Tests for migration execution."""

    async def test_apply_pending_migrations(
        self, tmp_versions_dir: Path, mock_pool: MagicMock
    ) -> None:
        """Test that pending migrations are applied."""
        (tmp_versions_dir / "V001__first.sql").write_text("SELECT 1;")
        (tmp_versions_dir / "V002__second.sql").write_text("SELECT 2;")

        manager = MigrationManager(mock_pool)
        manager._versions_dir = tmp_versions_dir

        count = await manager.migrate()
        assert count == 2

        mock_conn = mock_pool.acquire.return_value.__aenter__.return_value
        # Should have executed: create tracking table + 2 migrations (SQL + INSERT each)
        assert mock_conn.execute.call_count >= 4

    async def test_skip_already_applied(self, tmp_versions_dir: Path, mock_pool: MagicMock) -> None:
        """Test that already-applied migrations are skipped."""
        (tmp_versions_dir / "V001__first.sql").write_text("SELECT 1;")

        manager = MigrationManager(mock_pool)
        manager._versions_dir = tmp_versions_dir

        # Mock that V001 is already applied
        mock_conn = mock_pool.acquire.return_value.__aenter__.return_value
        migrations = await manager.load_migrations()
        mock_conn.fetch.return_value = [{"version": 1, "checksum": migrations[0].checksum}]

        count = await manager.migrate()
        assert count == 0

    async def test_get_current_version(self, mock_pool: MagicMock) -> None:
        """Test getting the current migration version."""
        mock_conn = mock_pool.acquire.return_value.__aenter__.return_value
        mock_conn.fetchrow.return_value = {"version": 5}

        manager = MigrationManager(mock_pool)
        version = await manager.get_current_version()
        assert version == 5


SHIPPED_VERSIONS_DIR = (
    Path(__file__).parent.parent
    / "custom_components"
    / "timescaledb_exporter"
    / "db"
    / "migrations"
    / "versions"
)

# Checksums of migrations already applied in production. These files are
# immutable: editing one breaks the checksum check in existing installs.
RELEASED_CHECKSUMS = {
    1: "ff95a57fa5304e7a",
    2: "f3a6d26ce43bc3e6",
    3: "919ed1bfa4742cc0",
    4: "abe7ab7de98b8679",
    5: "5d851fd3ca124d80",
    6: "fbca8c7c1c328adb",
    7: "af07591c5eca8ef0",
}


class TestShippedMigrations:
    """Tests for the migration files shipped with the integration."""

    @pytest.fixture
    async def shipped(self) -> dict[int, Migration]:
        """Load the real migration files."""
        manager = MigrationManager(MagicMock())
        manager._versions_dir = SHIPPED_VERSIONS_DIR
        return {m.version: m for m in await manager.load_migrations()}

    async def test_versions_are_contiguous(self, shipped: dict[int, Migration]) -> None:
        """Versions start at 1 with no gaps and include V008."""
        assert list(shipped) == list(range(1, len(shipped) + 1))
        assert 8 in shipped
        assert shipped[8].name == "schema_v2"

    async def test_released_migrations_unchanged(self, shipped: dict[int, Migration]) -> None:
        """V001-V007 must never be edited."""
        for version, checksum in RELEASED_CHECKSUMS.items():
            assert shipped[version].checksum == checksum, f"V{version:03d} was modified"

    async def test_v008_is_transaction_safe(self, shipped: dict[int, Migration]) -> None:
        """V008 runs inside the manager's transaction: no statements that forbid it."""
        sql = shipped[8].sql.upper()
        assert "CALL REFRESH_CONTINUOUS_AGGREGATE" not in sql
        assert "CONCURRENTLY" not in sql
        assert "VACUUM" not in sql
        assert "COMMIT" not in sql

    async def test_v008_defines_v2_schema(self, shipped: dict[int, Migration]) -> None:
        """V008 renames legacy objects and creates the v2 objects."""
        sql = shipped[8].sql
        assert "ALTER TABLE ha_states RENAME TO ha_states_legacy;" in sql
        assert "CONSTRAINT ha_states_entity_time_key UNIQUE (entity_id, time)" in sql
        for view in (
            "ha_states_5min",
            "ha_states_hourly",
            "ha_states_daily",
            "ha_state_changes_hourly",
            "ha_state_changes_daily",
        ):
            # D4: a cagg dropped by the user must not make V008 fail forever
            assert re.search(
                rf"ALTER MATERIALIZED VIEW IF EXISTS {view}\s+RENAME TO {view}_legacy;", sql
            )
            assert f"CREATE MATERIALIZED VIEW {view}\n" in sql
            assert f"add_continuous_aggregate_policy('{view}'," in sql
            assert f"IF to_regclass('{view}_legacy') IS NOT NULL THEN" in sql
            assert f"remove_continuous_aggregate_policy('{view}_legacy'," in sql
            assert f"remove_retention_policy('{view}_legacy'," in sql
        assert "remove_retention_policy('ha_states_legacy'," in sql
        assert not re.search(r"ALTER MATERIALIZED VIEW (?!IF EXISTS)\S+\s+RENAME", sql)
        for table in (
            "ha_state_attributes",
            "ha_dead_letter",
            "ha_backfill_progress",
        ):
            assert f"CREATE TABLE {table} (" in sql
        assert "CREATE VIEW ha_states_with_attributes AS" in sql
        # B4: weighted average in the hierarchical aggregates
        assert sql.count("SUM(sum_value) / NULLIF(SUM(sample_count), 0)") == 2
        assert "AVG(avg_value)" not in sql

    async def test_v010_is_transaction_safe(self, shipped: dict[int, Migration]) -> None:
        """V010 creates the rename table and its functions inside a transaction."""
        assert shipped[10].name == "entity_registry"
        sql = shipped[10].sql
        assert "CREATE TABLE ha_entity_renames (" in sql
        assert "FUNCTION ha_entity_id_history(" in sql
        assert "FUNCTION ha_current_entity_id(" in sql
        assert "CONCURRENTLY" not in sql.upper()

    async def test_v008_origin_check_matches_enum(self, shipped: dict[int, Migration]) -> None:
        """The origin CHECK constraint and const.Origin list the same values."""
        match = re.search(r"CHECK \(origin IN \(([^)]*)\)\)", shipped[8].sql)
        assert match
        assert set(re.findall(r"'(\w+)'", match.group(1))) == set(Origin)
