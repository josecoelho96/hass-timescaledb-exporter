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
- **Disk spool** — WP4 of the v0.2.0 plan:
  - During a long database outage (writer `disconnected`, or not connected yet at startup), once the write queue is half full, the oldest queued state changes are moved to a spool on local disk (`.storage/timescaledb_exporter/spool/<entry id>/`, one per config entry; append-only, fsynced JSON-lines segments of up to 8 MiB, smaller when the size limit is small). Memory use stays bounded however long the outage lasts.
  - When Home Assistant stops (at `EVENT_HOMEASSISTANT_FINAL_WRITE`, since Home Assistant doesn't unload config entries on shutdown) or the integration is unloaded, whichever comes first, the writer tries for up to 10 s and saves whatever it couldn't write to the spool instead of losing it. It is written on the next start, once the database is reachable.
  - Spooled items are replayed once writes succeed again, through the same idempotent write path, so a replay interrupted halfway (a crash, another outage) is simply repeated without duplicates. Live state changes always go first. A segment is deleted only after all its rows are written; corrupt lines are skipped and logged, and a segment that can't be read is renamed to `*.bad` and skipped. The spool is scanned in the background at startup, so setup and event capture don't wait for it. Replayed rows don't update `ha_entity_metadata` (they would overwrite newer values).
  - After replaying rows older than a day, the continuous aggregates are refreshed over the replayed period (their policies only look back a few days); a failed refresh is retried with backoff.
  - New option **Disk spool size limit** (`spool_max_mb`, default 512 MiB, 0–10240; 0 disables spooling). When the spool is full, its oldest segment is deleted (counted in `total_dropped`, with a warning).
  - New stats: `total_spooled`, `total_replayed`, `spool_pending` and `spool_bytes`.
- **Legacy backfill, aggregate refresh and housekeeping** — WP5 of the v0.2.0 plan:
  - Once the database is connected, a background task copies `ha_states_legacy` into the new `ha_states` table, one day at a time and newest first, so recent history is available first. Attributes are deduplicated into `ha_state_attributes` with the same hash as live writes, `is_state_change` is computed from the previous state (looking back a day across window boundaries), rows get `origin = 'backfill'`, and duplicate legacy rows are skipped. Only data inside the raw data retention is copied. Copied chunks older than the compression age are compressed right away.
  - Progress is saved after every window in `ha_backfill_progress`, so the copy resumes where it stopped after a restart, an outage or an error, without duplicates. It runs once at a time (PostgreSQL advisory lock) and pauses while the writer isn't connected or the disk spool still has records to replay: live data comes first. A failed run is retried after 5 minutes; after 5 consecutive failures a **Repairs** issue is raised and the backfill waits for the next restart. Losing the database connection doesn't count as a failure.
  - After the copy, the continuous aggregates are refreshed over the copied period, oldest first, in 30-day steps (also resumable). A **Repairs** issue then says the legacy data can be dropped. On a fresh install the empty legacy objects are dropped automatically.
  - New action **`timescaledb_exporter.drop_legacy_data`** drops `ha_states_legacy` and its `*_legacy` continuous aggregates once the backfill is done. It refuses while the backfill runs, and, unless `include_aggregates: true`, when a legacy aggregate holds history older than the copied data (that history exists nowhere else). Legacy data is kept until then, even past the configured retention.
  - Daily housekeeping, starting 10 minutes after connecting: deletes attribute rows unused for longer than the raw data retention plus 2 days (in batches of 10,000, once the backfill is done; not with unlimited retention), and dead letter rows older than 30 days.
  - **Disk space:** until `drop_legacy_data` is called, the legacy data stays next to its copy. Have free disk space roughly equal to the current size of `ha_states` before upgrading.
- **Home Assistant lifecycle** — WP6 of the v0.2.0 plan:
  - New `ha_lifecycle` table (`V009__lifecycle.sql`) that makes restarts and outages visible next to the data: `exporter_start`, `ha_started`, `ha_stop`, `exporter_stop`, `unclean_shutdown`, `shutdown_unknown` and `db_outage`, with the Home Assistant version and a JSON `detail` that includes the id of the run. The markers go through the write queue and the disk spool, so they survive a database outage.
  - `unclean_shutdown` is recorded at startup for an earlier run that left no stop marker (a crash or a power cut), with that run's last marker and last recorded state. Runs are matched by id, so a wrong clock at boot doesn't matter, and only runs of the same config entry are checked, so another instance writing to the same database isn't reported. If part of the spool can't be read, `shutdown_unknown` is recorded instead. The check waits until the disk spool has been replayed, so a normal shutdown while the database was down isn't reported. Runs with the disk spool disabled aren't checked, since their stop markers can be lost.
  - `db_outage` is recorded when writes succeed again after the writer was `disconnected` (failing for 60 s or more). `from` is when it became `disconnected`; `spooled` is the number of items moved to disk meanwhile. If the integration stops during the outage, the row is recorded with `to` empty.
  - Startup snapshot: once Home Assistant has started, the current state of every entity that isn't excluded is queued with `origin = 'snapshot'` and the state's own timestamp. Entities whose state was set before the integration loaded now get a row; states already captured are skipped as duplicates. The snapshot is written after every live row from before it, and the continuous aggregates are refreshed if they lack states older than a day from it. States from before the raw data still kept are left out. A snapshot that isn't queued yet when the integration stops is discarded; the next run takes its own.
  - New option **Ignore entities that first appear as unavailable or unknown while Home Assistant starts** (`ignore_startup_unavailable`, off by default). Entities still unavailable once Home Assistant has started are recorded by the snapshot.
- **Entity registry: renames and metadata** — WP7 of the v0.2.0 plan (`V010__entity_registry.sql`):
  - Every entity rename is recorded in the new `ha_entity_renames` table, whatever the exclusion filters say. Renames go through the write queue and the disk spool, so they survive a database outage, and they are kept when either is full. `ha_entity_metadata.renamed_to` is set on the old entity id.
  - Renames made while the exporter wasn't running are detected when it next connects, by comparing the entity registry with the stored unique ids (`source = 'registry_diff'`). They get the time the exporter last stopped, which is approximate. Renames made before this upgrade aren't known (the README says how to add one).
  - New SQL functions `ha_entity_id_history(entity_id)`, to query an entity's history across renames (see the README), and `ha_current_entity_id(entity_id)`.
  - `ha_entity_metadata` has new columns from the entity registry: `unique_id`, `platform`, `device_id`, `area_id`, `area_name` (the entity's area, or else its device's), `labels`, `renamed_to` and `removed_at`. They are synced for all registry entries on every connection, and within seconds of a change to an entity, a device's area or an area's name. Entities removed while the exporter wasn't running are marked on the next connection. The table therefore now also has rows for registry entities that never had a state exported, including disabled and excluded ones: the exclusion options apply to state changes only. Their `first_seen` and `last_seen` are empty, and the dashboard and diagnostics don't count or list them.
- **Observability** — WP8 of the v0.2.0 plan:
  - The status sensor is now an enum sensor with the states `starting`, `migrating`, `ok`, `retrying`, `disconnected`, `auth_failed` and `error`, and the attributes `backfill_phase` and `spool_pending`. `error` now means that rows were moved to `ha_dead_letter` since the last poll; errors that are being retried show as `retrying`. If the database can't be reached at startup, the status changes from `starting` to `disconnected` after 60 s.
  - New sensors: total duplicates, total dead-lettered, total spooled, total replayed, spool pending, spool size (MiB) and backfill progress (%).
  - New **Repairs** issues: `db_unreachable`, when the database has been unreachable for 5 minutes (also if it has been since startup), and `spool_near_full`, when the disk spool reaches 80 % of its size limit (cleared below 50 %).
  - Diagnostics include all writer stats, the disk spool, the backfill progress, the number of dead letters and entity renames, and the latest 5 lifecycle events. A query that fails is reported without hiding the others. The spool's corrupt record count moved from `exporter` to the new `spool` section.
  - Grafana dashboard: lifecycle events show as annotations (a database outage as a region). The entity panels follow renames, and the entity list no longer offers old ids of renamed entities. The state change panels no longer count attribute-only updates.
- **Time-weighted averages** — WP9 of the v0.2.0 plan:
  - New SQL function `ha_time_weighted(entity_id, from, to, bucket)`: averages weighted by how long each value lasted, and the share of time that on/off entities, covers, locks and people were on, open, locked or home. It fills hours without events, leaves out unavailable time (reported as `known_fraction`) and follows renames. See the README.
  - It reads the new continuous aggregate `ha_states_hourly_tw`, which covers existing raw data too and follows the hourly retention option.
  - Needs the `timescaledb_toolkit` extension, which the exporter creates if it's available and the database user may do so. Without it, everything else works as before.
- **Bus event export** — WP9 of the v0.2.0 plan (`V011__events.sql`):
  - New option **Event types to export** (`exported_event_types`, empty by default) stores the chosen Home Assistant events, such as `automation_triggered` or `call_service`, in the new `ha_events` table, with their data and context. Joined with `ha_states` on the context id, they show what caused a state change (see the README).
  - Values under keys that look like secrets (`password`, `token`, `code`, …) are redacted before they are queued. Other data, such as the text of notifications, is stored as is.
  - Events go through the write queue and the disk spool, so they survive a database outage. New option **Keep exported events** (`retention_events_days`, default 365 days, 0 = forever).
- **Include and label filters** — WP9 of the v0.2.0 plan:
  - New options **Only export these entity patterns** (`included_entity_globs`) and **Only export these domains** (`included_domains`). An entity that matches either is exported, unless an exclusion matches too. The form refuses filters that no current entity matches.
  - New option **Excluded labels** (`excluded_labels`): excludes entities that have one of the labels themselves, or whose device or area has it. Label changes apply at once.
- **What caused a state change** (`V013__state_context.sql`): `ha_states` stores the Home Assistant user who made a change (`context_user_id`) and the context that caused it (`context_parent_id`), such as an automation's trigger. `ha_states_with_attributes` has both too. Rows from before the upgrade have neither.

### Fixed

- Changes to the batch size and flush interval options apply when they're saved. They used to need a reload or a restart.
- The excluded entity patterns and domains can be cleared in the options again: an emptied field got its old value back.
- Stopping Home Assistant during the legacy backfill no longer logs "Resetting connection with an active transaction" (D8), nor an error if the database goes away at that moment.
- Raising the raw data retention after the legacy backfill has finished now copies the older data too, for as long as the legacy table exists (D9). Data that a lower setting removed from `ha_states` meanwhile comes back as well, if it dates from before the upgrade.
- The backfill's start log shows the range it will copy, not the whole legacy range (D10).
- With a raw data retention, the backfill copies the whole day the retention starts in. The aggregates of that day were based on part of it.
- The status sensor never showed `error` in Home Assistant: each poll cleared it before the state was read.
- The Grafana "Compression Ratio" panel and the compression stats in the diagnostics work again on current TimescaleDB versions, which no longer have the view they used.
- Refreshing the continuous aggregates after replaying the disk spool no longer reaches back past the raw data retention, which would have emptied older aggregate rows.
- Refreshing the continuous aggregates no longer fails and retries when the period to refresh ends with less than a whole day ("refresh window too small").
- The disk spool keeps lifecycle markers when its size limit makes it delete the oldest segment.
- The config flow now reports a wrong username or password as "Invalid authentication credentials" instead of "Failed to connect".
- A failed write no longer drops the batch after about 3 seconds (B2), and the CHANGELOG's old 1/2/4 s claim is gone with it.
- States set before the integration loaded are no longer missing: the startup snapshot records them (B8, the rest).
- `stop()` no longer writes at most `batch_size × 10` rows and silently loses the rest (B1, partly). What can't be written within 10 s now goes to the disk spool.
- Entity metadata is upserted in one statement per flush, only after a successful write, and only for entities whose metadata changed (or every 10 minutes). Unavailable/unknown states no longer overwrite it, and a field can now be cleared (B3).
- NaN and ±Infinity states store a NULL `state_numeric`, and NaN/Infinity in attributes become `null` instead of failing the batch (B6).
- `\x00` in states, entity ids, context ids and attributes is removed instead of failing the batch (B7).
- V008 no longer fails forever when a user has dropped one of the v1 continuous aggregates by hand: the renames use `IF EXISTS` and the policy removals check the view exists (D4).
- Stopping the exporter while it was moving queued state changes to the disk spool no longer spools them a second time. The write to disk finished, but the items stayed queued and were spooled again as leftovers (the database stayed correct, since replay skips duplicates).
- The spool stats (`spool_pending`, `spool_bytes`) are brought up to date when the exporter stops. Stopping during a spool operation could leave them stale, for example still counting a replayed segment that had already been deleted.
- Integration tests: migrations retry on the V005/V007 job deadlock on a fresh DB (D1), and the cleanup fixture waits for running TimescaleDB jobs before dropping objects (D2).
- `ha_states_hourly` and `ha_states_daily` `avg_value` is now weighted by sample count instead of being an unweighted mean of means (B4).

### Changed

- **`ha_states` uses 7-day chunks instead of 1-day** (V012). Reading an entity over weeks or months opens fewer chunks: on a production copy, 8 weeks of a typical entity took 3 ms instead of 11. The last 7–14 days stay uncompressed by default instead of 7–8, and raw data is dropped a week at a time. Chunks that already exist keep their size.
- Unused attributes are deleted 9 days after the raw retention instead of 2, since raw data can now stay up to 7 days longer.
- The minimum Home Assistant version is now 2025.2.0, the first release on Python 3.13 (0.1.1 declared 2024.1.0, but never worked before 2024.4: the config flow failed to load because `ConfigFlowResult` doesn't exist there). CI tests the minimum, the newest release for Python 3.13 and the newest release overall.
- asyncpg 0.32.0 (was 0.31.0).
- `batch_size` is now the number of rows per INSERT statement (B5). The default changes from 50 to 500 and the options flow allows 1–5000. Existing installs keep their configured value.
- The default flush interval is now 5 seconds instead of 1, for fewer write transactions. New rows show up a little later, and a crash or power cut can lose up to 5 seconds of state changes while the database is reachable. Installs whose options were saved keep their configured value.
- The in-memory write queue now holds 50,000 state changes instead of 10,000. A typical queued event takes about 0.5 KB. With the disk spool, the queue only needs to absorb bursts; long outages spill to disk.
- When the in-memory queue is full, the **oldest** queued state change is dropped to make room, instead of the newest.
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
