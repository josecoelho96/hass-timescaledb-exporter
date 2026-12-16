# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added

- **Schema v2 migration (`V008__schema_v2.sql`)** — WP1 of the v0.2.0 plan:
  - The existing `ha_states` hypertable and its 5 continuous aggregates are renamed to `ha_states_legacy` and `*_legacy`. Their data is kept as is (no in-place rewrite); their refresh and retention policies are removed, so nothing deletes legacy history before it has been backfilled; their compression policies are kept. Legacy data therefore stays, even past the configured retention, until it is dropped. A background backfill into the new table follows in a later release.
  - New `ha_states` hypertable with a `UNIQUE (entity_id, time)` constraint (idempotent `ON CONFLICT DO NOTHING` writes), `attributes_id` instead of an inline `attributes` JSONB column, and new `is_state_change` and `origin` columns (`origin` is `live`, `snapshot`, `backfill` or `recorder_import`, enforced by a CHECK constraint).
  - New `ha_state_attributes` table: deduplicated attributes keyed by `md5(attributes::jsonb::text)::uuid`.
  - New `ha_states_with_attributes` view for queries that read `attributes`.
  - New `ha_dead_letter` and `ha_backfill_progress` tables (used by upcoming work).
  - Continuous aggregates recreated on the new table with a `sum_value` column, and `ha_state_changes_*` now skip attribute-only updates (`is_state_change = FALSE`).
- `db/sql.py` module holding runtime SQL statements, and the `Origin` enum.

### Fixed

- V008 no longer fails forever when a user has dropped one of the v1 continuous aggregates by hand: the renames use `IF EXISTS` and the policy removals check the view exists (D4).
- The minimum Home Assistant version is now declared as 2024.4.0 instead of 2024.1.0. The integration never worked on older versions: the config flow failed to load because `ConfigFlowResult` doesn't exist there.
- Integration tests: migrations retry on the V005/V007 job deadlock on a fresh DB (D1), and the cleanup fixture waits for running TimescaleDB jobs before dropping objects (D2).
- `ha_states_hourly` and `ha_states_daily` `avg_value` is now weighted by sample count instead of being an unweighted mean of means (B4).

### Changed

- Docker Compose and CI pin TimescaleDB to `timescale/timescaledb-ha:pg18.7-ts2.32.3`, matching production.

> **Not releasable on its own:** the writer still targets the v1 `ha_states` layout. Don't release until the writer rewrite (WP2) is merged.

## [0.1.1] - 2026-03-19

### Fixed

- Integration tests: re-enabled sockets for integration test runs while keeping Home Assistant test plugin compatibility.
- Integration tests: forced IPv4 host (`127.0.0.1`) in CI to avoid IPv6 localhost resolution issues.
- Integration tests: stabilized TimescaleDB cleanup by disabling scheduled background jobs before dropping materialized views/tables.
- Integration tests: fixed cleanup JSON decoding issue by using a raw `asyncpg` connection (without custom JSONB codec) for schema teardown.
- Integration tests: reduced teardown deadlock risk during aggregate/view cleanup.

## [0.1.0] - 2026-03-18

### Added

- **Real-time state export** — listens to `EVENT_STATE_CHANGED` and writes to TimescaleDB
- **Buffered batch writer** — async queue with `executemany` for efficient throughput
- **Connection recovery** — automatic retry with exponential backoff (3 retries, 1s → 2s → 4s)
- **7 SQL migrations** — hypertables, indexes, compression, continuous aggregates, retention policies
- **Continuous aggregates** — hierarchical 5-min → hourly → daily pre-computed statistics, plus hourly/daily state change counts
- **Compression** — 90%+ storage reduction with `segmentby=entity_id, orderby=time DESC`
- **Retention policies** — configurable per tier (raw, hourly, daily)
- **8 diagnostic sensor entities**:
  - Status (ok/error/disconnected)
  - Total writes, errors, retries, dropped (TOTAL_INCREASING counters)
  - Queue size, queue high watermark (MEASUREMENT gauges)
  - Last flush (TIMESTAMP)
- **Config Flow + Options Flow** — full UI-based configuration, no YAML
- **Configurable exclusions** — by entity glob pattern or domain
- **Diagnostics** — connection status, queue depth, write stats, database size, compression ratios
- **Pre-built Grafana dashboard** — 7 panels for monitoring
- **CI pipeline** — lint, unit tests, integration tests, hassfest, HACS validation
- **GitHub release workflow** — auto-creates releases on version tags
