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
- **Writer rewrite for schema v2** — WP2 of the v0.2.0 plan:
  - Each batch is written in one atomic, idempotent statement (`ON CONFLICT (entity_id, time) DO NOTHING`) that also stores deduplicated attributes in `ha_state_attributes`, plus `is_state_change` and `origin`. Duplicates are counted in a new `total_duplicates` stat.
  - Transient errors (connection lost, timeouts, DB restarting, …) are retried forever with capped, jittered exponential backoff (1 s → 60 s). The batch stays queued until it's written, so events are only lost if the queue overflows.
  - Poison isolation: a row that can never be written is found by bisecting the batch and moved to `ha_dead_letter` (new `total_dead_lettered` stat); the rest of the batch is written.
  - Writer states `starting`, `connected`, `retrying` and `disconnected` (after 60 s of failures). Failures are logged once at WARNING plus on each state change, not on every attempt.
  - `drain(timeout)` writes what it can and returns what's left instead of dropping it; `stop()` uses it.
  - The flush loop writes as soon as a full batch is queued instead of waiting for the next interval.
- **Connection supervisor, non-blocking setup and reauth** — WP3 of the v0.2.0 plan:
  - Setup no longer waits for, or fails because of, the database. State changes are captured from the moment the integration loads and queued in memory, while a background supervisor connects, runs migrations and applies policies. It retries forever with capped backoff, then hands the pool to the writer. Starting Home Assistant with the database down no longer ends in a `ConfigEntryNotReady` retry loop that loses every event in between (B8, the DB-down-at-boot part).
  - A failed migration is retried with backoff instead of failing setup. A write that finds a table missing (for example after the database was recreated) re-runs migrations before writing again.
  - When the database rejects the credentials, Home Assistant starts a re-authentication flow. State changes stay queued meanwhile, and connecting keeps being retried, so the exporter also recovers by itself (and closes the flow) if the credentials start working again, for example once a missing role is created. A `pg_hba.conf` rejection is retried as a connection error instead, since new credentials can't fix it.
  - New **Reconfigure** flow to change the host, port, database, username, password or SSL setting without removing the integration. Leaving the password empty keeps the current one.
  - Diagnostics include the supervisor and writer states, and still work while the database isn't connected.

### Fixed

- The config flow now reports a wrong username or password as "Invalid authentication credentials" instead of "Failed to connect".
- A failed write no longer drops the batch after about 3 seconds (B2), and the CHANGELOG's old 1/2/4 s claim is gone with it.
- `stop()` no longer writes at most `batch_size × 10` rows and silently loses the rest (B1, partly: what can't be written within 10 s is still lost until the disk spool lands).
- Entity metadata is upserted in one statement per flush, only after a successful write, and only for entities whose metadata changed (or every 10 minutes). Unavailable/unknown states no longer overwrite it, and a field can now be cleared (B3).
- NaN and ±Infinity states store a NULL `state_numeric`, and NaN/Infinity in attributes become `null` instead of failing the batch (B6).
- `\x00` in states, entity ids, context ids and attributes is removed instead of failing the batch (B7).
- V008 no longer fails forever when a user has dropped one of the v1 continuous aggregates by hand: the renames use `IF EXISTS` and the policy removals check the view exists (D4).
- The minimum Home Assistant version is now declared as 2024.4.0 instead of 2024.1.0. The integration never worked on older versions: the config flow failed to load because `ConfigFlowResult` doesn't exist there.
- Integration tests: migrations retry on the V005/V007 job deadlock on a fresh DB (D1), and the cleanup fixture waits for running TimescaleDB jobs before dropping objects (D2).
- `ha_states_hourly` and `ha_states_daily` `avg_value` is now weighted by sample count instead of being an unweighted mean of means (B4).

### Changed

- `batch_size` is now the number of rows per INSERT statement (B5). The default changes from 50 to 500 and the options flow allows 1–5000. Existing installs keep their configured value.
- The in-memory write queue now holds 50,000 state changes instead of 10,000, so it covers longer database outages (about 40 minutes at 20 events/s) before events are dropped. A typical queued event takes about 0.5 KB.
- Docker Compose and CI pin TimescaleDB to `timescale/timescaledb-ha:pg18.7-ts2.32.3`, matching production.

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
