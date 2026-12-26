# TimescaleDB Exporter — Improvement Plan (v0.2.0)

This document is the implementation spec for the next round of work. It's written so a session or model with no earlier context can pick up **one work package (WP)**, implement it, and open a PR.

Each WP lists its goal, the files it touches, a precise design, tests and acceptance criteria. Where a design choice was already made, it's stated as a **decision**. Don't reopen decisions. If something in the code contradicts this plan, stop and ask rather than improvise.

---

## 0. How to use this document

### 0.1 Work package order and dependencies

```
WP1  Schema v2 migration (V008)            ── no deps
WP2  Writer rewrite (retries, dedup, bisect) ── needs WP1
WP3  Connection supervisor + non-blocking setup + reauth ── needs WP2
WP4  Disk spool                             ── needs WP2, WP3
WP5  Legacy backfill + aggregate refresh + housekeeping ── needs WP1, WP3
WP6  HA lifecycle (shutdown, restarts, snapshot) ── needs WP2, WP4
WP7  Entity registry: renames + metadata enrichment ── needs WP2
WP8  Observability: sensors, repairs, diagnostics, Grafana ── needs WP2–WP7
WP9  Optional extras                         ── after WP8, each item independent
WP10 Docs, CHANGELOG, version bump to 0.2.0 ── last
```

You can run WP5 and WP7 in parallel once their dependencies are merged. WP6 and WP7 can also run in parallel, because the piece they share (the queue item types of 6.2, with their spool records and insert statements) was built first, on its own branch. Everything else is sequential.

Parallel sessions must not share a test database: the integration tests wipe it. Give each its own container and set `TIMESCALEDB_PORT`.

### 0.2 Reserved migration numbers

Migration files are immutable once released, because the checksum is stored in `schema_migrations`. To avoid collisions between parallel sessions, the numbers are reserved up front:

| Version | File | Owner |
|---|---|---|
| V008 | `V008__schema_v2.sql` | WP1 |
| V009 | `V009__lifecycle.sql` | WP6 |
| V010 | `V010__entity_registry.sql` | WP7 |
| V011 | `V011__events.sql` | WP9 |
| V012 | `V012__chunk_interval.sql` | 7-day chunks for `ha_states` |
| V013 | `V013__state_context.sql` | User and parent context ids on `ha_states` |
| V014+ | free | |

**Never edit V001–V007.** They are already applied in production, on a database with about 85M rows.

### 0.3 Conventions for every WP

- One WP = one branch = one PR. Branch name: `wp<N>-<short-name>`.
- Before opening the PR, run `make check` (ruff lint and format), `make test-unit`, and `make test-integration` (needs Docker; uses `timescale/timescaledb-ha:pg18`).
- Add an entry under `## [Unreleased]` in `CHANGELOG.md`.
- Keep all SQL strings in `db/sql.py` (created in WP1), not inline in Python logic.
- All file I/O must run in the executor (`hass.async_add_executor_job`). Never block the event loop.
- Background tasks must use `entry.async_create_background_task(hass, coro, name)` so HA cancels them on unload.
- Add new user-facing strings to **both** `strings.json` and `translations/en.json`.
- The integration-test cleanup (`tests/integration/helpers.py::clean_db`, called by the `db_pool` fixture in `conftest.py`) has to drop every new table, view, function and cagg a WP introduces, including the `*_legacy` objects.

### 0.4 Decisions already made (do not revisit)

1. **Disk spool: yes.** Events that can't be written are persisted to local disk and replayed later.
2. **Unique `(entity_id, time)` constraint: yes.** Every insert uses `ON CONFLICT (entity_id, time) DO NOTHING`. That makes retries, spool replay and backfill idempotent.
3. **Attribute deduplication: yes, now.** Attributes move to a separate `ha_state_attributes` table keyed by a content hash. `ha_states` stores only `attributes_id`.
4. **No in-place rewrite of the existing 85M rows.** The existing hypertable is renamed to `ha_states_legacy`, a new `ha_states` is created with the v2 schema, live writes go to the new table immediately, and a resumable background task copies the legacy data across.
5. **Renames are resolved at query time.** Historic `entity_id` values in `ha_states` are never rewritten (`entity_id` is the compression `segmentby` key, so rewriting is very expensive). Renames are recorded in `ha_entity_renames`, and SQL functions resolve them.
6. **The attribute hash is computed in PostgreSQL**, as `md5(attributes::jsonb::text)::uuid`. This guarantees that live writes, spool replays and the legacy backfill produce identical ids. `jsonb::text` is canonical: keys are sorted and deduplicated.

### 0.5 Target environment (production)

- **TimescaleDB 2.32.3** on **PostgreSQL 18.7**. About 85M rows in `ha_states`, growing (88,020,233 in the 2026-12-17 dump, from 2025-05-26).
- Production options (December 2026): raw data retention 3650 days (may be raised further), hourly and daily retention 0 (keep forever). The backfill therefore copies all legacy data on upgrade.
- **Disk space on the DB host isn't a constraint.** Measured on the production copy: the database grows from 5.9 GB to about 17 GB while legacy and v2 data coexist, before the v2 caggs are compressed (D14). Keeping the legacy data alongside the new table during the backfill is fine. The per-window compression in WP5 is kept to keep the copy fast and the new table in its steady-state shape, not to save space.
- Every feature this plan uses is available on 2.32:
  - `ON CONFLICT` into compressed chunks
  - unique constraints on compressed hypertables
  - continuous aggregates built on other continuous aggregates
  - `by_range` in `create_hypertable`
- **Naming note:** since 2.18, TimescaleDB calls compression "columnstore", and functions such as `add_columnstore_policy` and `convert_to_columnstore` exist. The older `add_compression_policy`, `compress_chunk` and `timescaledb.compress` names still work. **Keep using the older names** for consistency with V004, V007 and `policies.py`. If the tests show deprecation warnings, note them in the PR but don't switch APIs in the same WP.
- **CI** uses the floating `timescale/timescaledb-ha:pg18` image (in `docker-compose.yml` and `.github/workflows/ci.yml`). WP1 should pin both to a tag that matches the production TimescaleDB 2.32.x and PostgreSQL 18, if such a tag exists, so the tests run against what production runs.

---

## 1. Current architecture (as of v0.1.1)

| File | Role |
|---|---|
| `__init__.py` | `async_setup_entry`: creates the asyncpg pool (`min_size=2`, `max_size=10`, `command_timeout=60`, JSONB codec), runs migrations, applies policies, starts `TimescaleExporter`, registers the listener, forwards the sensor platform. Raises `ConfigEntryNotReady` if the DB is unreachable. |
| `listener.py` | `@callback` on `EVENT_STATE_CHANGED`. Ignores removals (`new_state is None`), applies exclusion filters, builds a `StateChange` and calls `exporter.enqueue()`. |
| `db/writer.py` | `TimescaleExporter`: `asyncio.Queue(maxsize=10000)`, and a flush loop every `flush_interval` seconds that drains up to `batch_size*10` items and runs `executemany` INSERT. It makes 3 attempts with 1s and 2s sleeps, then **drops the batch**. Then it upserts `ha_entity_metadata`, one statement per entity. |
| `db/migrations/manager.py` | Runs `V*.sql` files in order. **Each migration runs inside a transaction** (`conn.transaction()`), and checksums are stored. |
| `db/policies.py` | Runtime retention and compression policy management, by object name (`ha_states`, `ha_states_5min`, `ha_states_hourly`, `ha_state_changes_hourly`, `ha_states_daily`, `ha_state_changes_daily`). |
| `sensor.py` | Status sensor (`ok`/`error`/`disconnected`) plus 7 stats sensors, polled every 30s. |
| `diagnostics.py` | Config entry diagnostics: exporter stats, DB size, hypertables, compression stats. |
| `config_flow.py` | User step plus options flow. No reauth or reconfigure. |

Current schema: `ha_states(time, entity_id, state, state_numeric, attributes JSONB, context_id)` is a 1-day-chunk hypertable, compressed with `segmentby entity_id, orderby time DESC`. Indexes: `ix_ha_states_entity_time (entity_id, time DESC)` and `ix_ha_states_numeric` (partial). It has 5 continuous aggregates (`ha_states_5min` → `_hourly` → `_daily`, and `ha_state_changes_hourly` → `_daily`) and the `ha_entity_metadata` table.

### 1.1 Known bugs that the WPs below fix

| # | Bug | Fixed in |
|---|---|---|
| B1 | `stop()` flushes only once, at most `batch_size*10` items. Anything left in the queue is lost. | WP2, WP6 |
| B2 | Retry window is about 3s (sleeps of 1s and 2s), then the batch is dropped. The CHANGELOG claims 1/2/4s. | WP2 |
| B3 | Metadata upsert runs even when the state write failed. It makes N round-trips per batch, and `COALESCE` means a field can never be cleared. | WP2 |
| B4 | `ha_states_hourly`/`_daily` compute `AVG(avg_value)`, an unweighted mean of means, which is wrong when sample counts differ. | WP1 |
| B5 | The `batch_size` option doesn't control the statement size (the loop drains 10× that in one `executemany`). | WP2 |
| B6 | `parse_state_numeric("nan")` and `("inf")` return non-finite floats, which poison `AVG`. Attributes containing NaN or Infinity serialize to invalid JSON and fail with `DataError`, dropping the whole batch. | WP2 |
| B7 | Strings containing `\x00` can't be stored in TEXT or JSONB (`CharacterNotInRepertoireError`, or an invalid-escape error), which drops the whole batch. | WP2 |
| B8 | Events that arrive before the listener is registered at startup, or while the DB is down at boot (`ConfigEntryNotReady` loop), are lost. | WP3, WP6 |

### 1.2 Deferred issues (found in the WP1 code review)

The WP1 review found these issues. **All four were fixed in the WP1 PR** (see the Status column).

| # | Issue | Where | Status |
|---|---|---|---|
| D1 | **Integration-test flake: V005 refresh jobs deadlock with V007** (already on `main`). On a fresh DB, V005's cagg refresh jobs are scheduled to run as soon as V005 commits. They race V007's `ALTER MATERIALIZED VIEW … SET (timescaledb.compress)` and cause `DeadlockDetectedError` in about 1 in 7 `make test-integration` runs. The usual victims are `test_schema_version_tracking`, `test_retention_policy_exists` and `test_migrations_idempotent`. WP1 runs the full migration in more tests (18, up from 12), so this now happens more often. V007 is immutable, so the fix belongs in the tests. Options: retry `migrate()` on `DeadlockDetectedError` in a test helper, or pause the TimescaleDB job scheduler during migration in the fixture. Also check whether a production first install can hit the same deadlock. If it can, `MigrationManager` should retry a migration that fails with a deadlock. | `V007__enable_aggregate_compression.sql`, `tests/integration/` | **Fixed in WP1 (tests only).** Every integration test now migrates through a `migrate()` helper that retries on `DeadlockDetectedError` and counts migrations across attempts. Still open: in production, a first install that deadlocks rolls back that migration and recovers on the next setup retry; WP3's supervisor should retry migrations with backoff. |
| D2 | **Test cleanup doesn't wait for running jobs** (already on `main`). `tests/integration/conftest.py::_clean_db` disables policy jobs and then sleeps for a fixed `pg_sleep(0.2)`, but disabling a job doesn't stop a run that's already in progress. After V008 there are about 23 policy jobs (up from 11), so a `DROP … CASCADE` is more likely to collide with a running refresh or compression job. That collision can deadlock, block, or leave a dirty DB for the next test. Fix: after disabling, poll `timescaledb_information.job_stats` and `pg_stat_activity` until no policy job is running, or retry the drops on `DeadlockDetectedError`. | `tests/integration/conftest.py` | **Fixed in WP1.** `tests/integration/helpers.py::wait_for_running_jobs` waits (up to 30 s) until no TimescaleDB job worker shows in `pg_stat_activity`, and `_clean_db` calls it in place of the fixed sleep. Tests that compress chunks themselves first call `pause_policy_jobs()`, since a policy job compressing the same chunk concurrently fails even with `if_not_compressed => TRUE`. |
| D3 | **Legacy retention jobs no longer follow the options.** V008 renames `ha_states`, `ha_states_5min` and `ha_states_hourly` to `*_legacy`. Their V006 retention jobs follow the renamed objects (by OID) and keep the interval they had at upgrade time. `policies.py` manages policies by object name, so changing the retention options afterwards only affects the new tables. Example: a user changes `retention_raw_days` from 365 to 0 (keep forever) after upgrading. The legacy job still drops 365-day-old chunks of `ha_states_legacy` that the backfill hasn't copied yet, and that history is lost for good. Fix: when the backfill starts, have WP5 apply the current retention options to the `*_legacy` objects (or remove their retention jobs). Alternatively, `policies.py` could also manage the `*_legacy` names while they exist. Either way, the backfill's `effective_lower` and the legacy retention must agree. | `db/policies.py`, `db/backfill.py` | **Fixed in WP1, before release.** V008 removes the retention policies from `ha_states_legacy` and all five `*_legacy` caggs, so the legacy data stays frozen and the backfill decides what to copy from the options in force when it runs. The cost is that legacy data outlives the configured retention until it's dropped (see §5.5). |
| D4 | **V008 fails forever if a V005 cagg is missing.** The five `ALTER MATERIALIZED VIEW … RENAME TO …_legacy` statements in V008 step A have no `IF EXISTS`. If a user dropped one of the caggs by hand (to save space, say), V008 raises `relation "…" does not exist`. The whole migration rolls back, and setup ends in an endless `ConfigEntryNotReady` loop. Fix: use `ALTER MATERIALIZED VIEW IF EXISTS`, and guard the matching `remove_continuous_aggregate_policy` calls (`if_exists => TRUE` doesn't help when the view itself is missing). **V008 can only be edited until it's released**, so decide this before WP2 merges and `main` ships. If it ships unfixed, the fix needs a new migration and a manual-recovery note. | `V008__schema_v2.sql` | **Fixed in WP1, before release.** The renames use `IF EXISTS`, and the policy removals are wrapped in a `DO` block guarded by `to_regclass`. Covered by `test_v008_applies_when_a_legacy_cagg_was_dropped`. |

### 1.3 Issues found in testing after WP5 (December 2026)

Found while updating dependencies (#9, #10, #12) and while running the full suite on `main` after WP5 (#11). That run included `make prod-check` on the 2026-12-17 production dump and a real Home Assistant 2026.12.2 running the backfill against the migrated copy (see `docs/PROD_CHECK.md`, "Running a real Home Assistant against the migrated copy").

| # | Issue | Where | Status |
|---|---|---|---|
| D5 | **Double spooling on stop.** `stop()` cancelled the flush loop while `_maybe_spool()` was awaiting `spool.append()` in the executor. The write to disk finished, but the items were never removed from the queue, so `stop()` returned them as leftovers and they were spooled again (seen as 1101 spooled records for 1001 events). The database stayed correct, since replay skips duplicates, but the spool used up to twice the space and `total_spooled` was wrong. | `db/writer.py` | **Fixed in #10.** The append is shielded; on cancellation the writer waits for it and removes the persisted items before re-raising. Covered by `test_stop_during_a_spool_write_spools_nothing_twice`. |
| D6 | **Stale spool stats after stop.** Same cancellation pattern as D5 during a replay: the executor deleted the replayed segment, but the `_sync_spool_stats()` call after it never ran, so `spool_pending` and `spool_bytes` still counted deleted records. Showed up as a failure of `test_replay_after_reconnect_writes_everything_once` under disk load. | `db/writer.py` | **Fixed in #12.** `stop()` syncs the spool stats after draining. Covered by `test_stop_during_a_segment_delete_leaves_stats_in_step`. |
| D7 | **asyncpg 0.32 pools reconnect in the background.** Since 0.32, `min_size` is a floor the pool keeps by reconnecting dropped connections. With `min_size=2` the pool would have reconnected during outages alongside the supervisor; in tests with `min_size=1`, those attempts failed during simulated outages with an unretrieved `ConnectionError`, failing `test_outage_and_restart_lose_nothing` at teardown on `main`. | `db/connection.py`, `tests/integration/` | **Fixed in #9 and #10.** Production creates the pool with `init_size=2, min_size=0`, leaving reconnects to the supervisor. Outage tests use `OUTAGE_POOL` (`init_size=1, min_size=0`) from `tests/integration/helpers.py`. **Keep `min_size=0`** in any new pool. |
| D8 | **ERROR logged when Home Assistant stops during the backfill.** Stopping mid-copy logs `Error doing job: Resetting connection with an active transaction`. The shutdown order is right (the backfill stops first), but the cancellation lands while a window's copy query runs inside its transaction, and asyncpg hands the connection back to the pool with the transaction still open. The window rolls back cleanly (no data affected; the backfill resumed from the same day after a restart), but users would see an ERROR in their log on every restart during a backfill. Likely fix: on cancellation, `terminate()` the backfill's dedicated connection instead of releasing it with an open transaction, and add a test that cancels mid-window. | `db/backfill.py` | **Fixed.** It takes two cancellations: Home Assistant cancels background tasks when it stops, and the integration then stops the backfill, which interrupts the rollback. The backfill now closes its connection, shielded, instead of releasing it. Not `terminate()`: that also drops the cancel request, so the server would finish the copy and hold the lock meanwhile. The same change fixes an unretrieved `ConnectionDoesNotExistError` when the database goes away while the backfill stops, which made `test_reload_with_db_down_keeps_the_live_rows` flaky in CI. |
| D9 | **The backfill's copy range depends on when the options were set.** The copy stops at `now() - retention_raw_days`, read at every window from the entry's options (365 days by default; the config flow doesn't ask for retention, only the options flow does). Two gaps: (1) a **new** config entry on an existing v1 database starts the backfill within seconds with the default 365 days, before the user can enter a longer retention in the options; (2) raising the retention **after** the copy phase has finished doesn't reopen it, so older rows stay only in `ha_states_legacy` (and are lost if the user then runs `drop_legacy_data`). An upgraded entry is not affected, since it keeps its 0.1.x options. Possible fixes: resume the copy when the effective lower bound moves back; for a new entry on a v1 database, start from the retention of the old v1 retention job. | `db/backfill.py`, `config_flow.py` | **Fixed.** When the options change, and at each start, a finished backfill goes back to copying if the retention asks for legacy rows that `ha_states` doesn't have. That includes rows the retention policy dropped after the copy, while the option was lower. |
| D10 | **Misleading backfill start log.** "Starting the legacy backfill: copying X to Y" prints `lower_bound`, the oldest legacy row, not the effective lower bound after the retention cut. On the production copy it said 2025-05-26 while only the last 365 days were copied. | `db/backfill.py` | **Fixed.** It logs the effective range, and the retention if that limits it. |
| D11 | **Grafana "Compression Ratio" panel is broken.** It queries `timescaledb_information.compressed_chunk_stats`, which current TimescaleDB no longer has (replaced by `hypertable_compression_stats()` and `chunk_compression_stats()`). The other 9 dashboard queries ran against the v2 schema on the production copy. Not caused by v2; it predates it. | `grafana/dashboard.json`, `diagnostics.py` | **Fixed in WP8.** Rewritten on `hypertable_compression_stats()`, as was the same query in `diagnostics.py`. Every dashboard query now runs in `tests/integration/test_observability_integration.py`. |
| D12 | **mypy is configured but not run.** `[tool.mypy]` is in `pyproject.toml` and mypy is a dev dependency, but neither CI nor pre-commit runs it. It currently reports 8 errors in 5 files, mostly Home Assistant typing mismatches (for example the state-changed listener's event type in `listener.py` and a service schema type in `__init__.py`). | `pyproject.toml`, `.github/workflows/ci.yml` | **Open.** Fix the errors, then add a mypy step to the lint job. |
| D13 | **Unexplained one-off failure of `TestRetry::test_unexpected_error_logs_traceback_once`.** Failed once in a full unit run under heavy disk load (a prod-check clone in progress); didn't come back in 33 further runs, alone or in the full suite. Possibly a log record from an earlier test's background task landing in this test's `caplog`. | `tests/test_writer.py` | **Open (watch).** If it recurs in CI, capture the failing assertion before changing anything. |
| D14 | **The v2 continuous aggregates stay uncompressed after the backfill's refresh.** WP5 compresses copied raw chunks right away, but the refreshed cagg chunks wait for their compression policy job. On the production copy (with background jobs off, so nothing compressed them) the five v2 caggs took 8.1 GB for 365 days, against 2.1 GB for the mostly compressed legacy caggs covering about 570 days, and the database grew from 5.9 GB to 17 GB. In production the policy compresses them on its schedule, so this is a temporary peak, not a leak. Consider compressing refreshed cagg chunks older than the compression age at the end of the refresh phase, as the copy does for raw chunks. | `db/backfill.py` | **Open (consider).** |

---

## WP1 — Schema v2 migration (V008)

**Goal:** introduce the v2 schema (unique constraint, deduplicated attributes, `is_state_change`, `origin`, weighted aggregates) without rewriting the existing data in place.

**Files:** `db/migrations/versions/V008__schema_v2.sql` (new), `db/sql.py` (new), `tests/integration/conftest.py`, `tests/integration/test_db_integration.py`, `tests/test_migrations.py`.

### 1.1 What V008 does, in order

The migration runs inside a single transaction, because the manager wraps it. Every statement below is allowed in a transaction. `CREATE MATERIALIZED VIEW … WITH NO DATA` is fine; `CALL refresh_continuous_aggregate` is **not**, which is why refreshing is WP5's job.

**Step A — Rename legacy objects.** Caggs keep working because they reference the hypertable by OID.

```sql
ALTER TABLE ha_states RENAME TO ha_states_legacy;
ALTER INDEX IF EXISTS ix_ha_states_entity_time RENAME TO ix_ha_states_legacy_entity_time;
ALTER INDEX IF EXISTS ix_ha_states_numeric     RENAME TO ix_ha_states_legacy_numeric;

ALTER MATERIALIZED VIEW ha_states_daily         RENAME TO ha_states_daily_legacy;
ALTER MATERIALIZED VIEW ha_states_hourly        RENAME TO ha_states_hourly_legacy;
ALTER MATERIALIZED VIEW ha_states_5min          RENAME TO ha_states_5min_legacy;
ALTER MATERIALIZED VIEW ha_state_changes_daily  RENAME TO ha_state_changes_daily_legacy;
ALTER MATERIALIZED VIEW ha_state_changes_hourly RENAME TO ha_state_changes_hourly_legacy;

-- Legacy caggs no longer need refreshing (legacy table receives no new rows).
SELECT remove_continuous_aggregate_policy('ha_states_5min_legacy',          if_exists => TRUE);
SELECT remove_continuous_aggregate_policy('ha_states_hourly_legacy',        if_exists => TRUE);
SELECT remove_continuous_aggregate_policy('ha_states_daily_legacy',         if_exists => TRUE);
SELECT remove_continuous_aggregate_policy('ha_state_changes_hourly_legacy', if_exists => TRUE);
SELECT remove_continuous_aggregate_policy('ha_state_changes_daily_legacy',  if_exists => TRUE);
```

Also remove the retention policies from `ha_states_legacy` and all five `*_legacy` caggs, so nothing deletes legacy history before the backfill has copied it (D3 in §1.2). Keep the compression jobs. The shipped V008 also uses `IF EXISTS` and `to_regclass` guards for caggs a user has dropped (D4).

**Step B — Attributes table.**

```sql
CREATE TABLE ha_state_attributes (
    attributes_id  UUID        PRIMARY KEY,          -- md5(attributes::text)::uuid
    attributes     JSONB       NOT NULL,
    first_seen     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used      DATE        NOT NULL DEFAULT CURRENT_DATE  -- for garbage collection (WP5)
);
```

**Step C — New `ha_states` hypertable.**

```sql
CREATE TABLE ha_states (
    time             TIMESTAMPTZ      NOT NULL,
    entity_id        TEXT             NOT NULL,
    state            TEXT,
    state_numeric    DOUBLE PRECISION,
    attributes_id    UUID,             -- NULL only if attributes were NULL
    context_id       TEXT,
    is_state_change  BOOLEAN,          -- TRUE if state differs from previous state; NULL = unknown
    origin           TEXT             NOT NULL DEFAULT 'live',
    CONSTRAINT ha_states_entity_time_key UNIQUE (entity_id, time),
    CONSTRAINT ha_states_origin_check
        CHECK (origin IN ('live', 'snapshot', 'backfill', 'recorder_import'))
);
SELECT create_hypertable('ha_states', by_range('time', INTERVAL '1 day'));

CREATE INDEX ix_ha_states_numeric ON ha_states (entity_id, time DESC)
    WHERE state_numeric IS NOT NULL;

ALTER TABLE ha_states SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'entity_id',
    timescaledb.compress_orderby   = 'time DESC'
);
SELECT add_compression_policy('ha_states', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_retention_policy('ha_states', INTERVAL '365 days', if_not_exists => TRUE);
```

- The unique constraint's index `(entity_id, time)` replaces the old `ix_ha_states_entity_time`, so don't create both. A b-tree scans backwards, so `ORDER BY time DESC` stays efficient.
- `origin` values: `'live'` = live event (including spool replay), `'snapshot'` = startup snapshot (WP6), `'backfill'` = legacy backfill (WP5), `'recorder_import'` = reserved for the recorder import (WP9). They're defined by the `Origin` `StrEnum` in `const.py`. To add one, a migration drops and re-adds `ha_states_origin_check`. That works with compressed chunks on 2.32.3, and `NOT VALID` skips scanning existing rows.
- Runtime policies (`db/policies.py`) re-apply the user's configured intervals after the migration. They address objects by name, and the names are unchanged, so **`policies.py` needs no change**.

**Step D — Continuous aggregates, with the B4 fix.** Keep the existing column names so Grafana and user queries keep working, and add `sum_value`.

```sql
CREATE MATERIALIZED VIEW ha_states_5min
WITH (timescaledb.continuous) AS
SELECT time_bucket('5 minutes', time) AS bucket,
       entity_id,
       AVG(state_numeric)        AS avg_value,
       SUM(state_numeric)        AS sum_value,
       MIN(state_numeric)        AS min_value,
       MAX(state_numeric)        AS max_value,
       COUNT(*)                  AS sample_count,
       LAST(state_numeric, time) AS last_value,
       FIRST(state_numeric, time) AS first_value
FROM ha_states
WHERE state_numeric IS NOT NULL
GROUP BY bucket, entity_id
WITH NO DATA;

CREATE MATERIALIZED VIEW ha_states_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', bucket)        AS bucket,
       entity_id,
       SUM(sum_value) / NULLIF(SUM(sample_count), 0) AS avg_value,   -- weighted (B4)
       SUM(sum_value)                       AS sum_value,
       MIN(min_value)                       AS min_value,
       MAX(max_value)                       AS max_value,
       SUM(sample_count)                    AS sample_count,
       LAST(last_value, bucket)             AS last_value,
       FIRST(first_value, bucket)           AS first_value
FROM ha_states_5min
GROUP BY time_bucket('1 hour', bucket), entity_id
WITH NO DATA;

-- ha_states_daily: same shape as hourly, built on ha_states_hourly with time_bucket('1 day', bucket).

CREATE MATERIALIZED VIEW ha_state_changes_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket,
       entity_id,
       state,
       COUNT(*) AS state_change_count
FROM ha_states
WHERE is_state_change IS NOT FALSE      -- excludes attribute-only updates; NULL (unknown) still counts
GROUP BY bucket, entity_id, state
WITH NO DATA;

-- ha_state_changes_daily: same as V005 but on the new hourly view.
```

Then re-add the refresh policies (same offsets as V005), the cagg compression settings and policies (same as V007), and the default retention policies (same as V006). Copy them from those files and adjust the names if needed.

**Step E — Dead letter table** (used by WP2).

```sql
CREATE TABLE ha_dead_letter (
    id          BIGSERIAL   PRIMARY KEY,
    logged_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    entity_id   TEXT,
    event_time  TIMESTAMPTZ,
    payload     TEXT        NOT NULL,   -- JSON text with NULs replaced; TEXT not JSONB so it can never fail
    error       TEXT        NOT NULL
);
```

**Step F — Backfill progress table** (used by WP5).

```sql
CREATE TABLE ha_backfill_progress (
    task                TEXT        PRIMARY KEY,   -- 'legacy_states_v2'
    phase               TEXT        NOT NULL,      -- 'copy' | 'refresh' | 'done'
    lower_bound         TIMESTAMPTZ,               -- min(time) in legacy, set by WP5 on first run
    upper_bound         TIMESTAMPTZ,               -- max(time) in legacy + 1 microsecond, set by WP5
    copy_done_from      TIMESTAMPTZ,               -- copy runs newest -> oldest; [copy_done_from, upper_bound) is done
    refresh_done_until  TIMESTAMPTZ,               -- aggregate refresh runs oldest -> newest
    rows_copied         BIGINT      NOT NULL DEFAULT 0,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ
);
INSERT INTO ha_backfill_progress (task, phase) VALUES ('legacy_states_v2', 'copy');
```

Don't compute `min(time)` or `max(time)` in the migration. That would scan 85M compressed rows inside the setup transaction. WP5 does it in the background.

**Step G — Compatibility view** for users whose own queries read `attributes`:

```sql
CREATE VIEW ha_states_with_attributes AS
SELECT s.time, s.entity_id, s.state, s.state_numeric, a.attributes, s.context_id,
       s.is_state_change, s.origin
FROM ha_states s
LEFT JOIN ha_state_attributes a USING (attributes_id);
```

### 1.2 `db/sql.py`

Create this module and move `_INSERT_SQL` and the metadata upsert from `writer.py` into it. WP2 replaces their contents. Name the constants clearly, for example `WRITE_STATES_SQL`, `UPSERT_METADATA_SQL` and `INSERT_DEAD_LETTER_SQL`.

### 1.3 Things to verify in integration tests

These are **mandatory**, because the design depends on them.

1. On a DB that already has V001–V007 applied **and holds data**, V008 applies cleanly. Legacy row count is unchanged, and the legacy caggs are still queryable under their new names.
2. On a fresh DB, V001–V008 apply cleanly.
3. A duplicate `(entity_id, time)` insert with `ON CONFLICT DO NOTHING` is a no-op, **including when the target chunk is compressed** (call `compress_chunk` in the test first). This is expected to pass on 2.32 (see §0.5). If it fails, the CI image is probably not the version you think: check `SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'`, and stop and report it. Don't work around it.
4. `md5('{"b":1,"a":2}'::jsonb::text) = md5('{"a":2,"b":1}'::jsonb::text)`, which proves key order doesn't matter.
5. Weighted average: insert 1 sample of 0 in one 5-minute bucket and 3 samples of 4 in another bucket of the same hour, refresh, and assert hourly `avg_value = 3.0` (the old formula would give 2.0).

**Acceptance:** all migration tests pass, and `make test-integration` is green.

---

## WP2 — Writer rewrite: unbounded retry, deduplicated writes, poison isolation

**Goal:** no data loss on transient errors. One bad row never drops a batch. Writes target the v2 schema.

**Files:** `db/writer.py` (major rewrite), `db/sql.py`, `listener.py`, `const.py`, `__init__.py` (JSON serializer), `config_flow.py` (batch size limits), `tests/test_writer.py`, `tests/test_listener.py`, integration tests.

### 2.1 Data model changes

```python
@dataclass(frozen=True, slots=True)
class StateChange:
    time: datetime  # new_state.last_updated
    entity_id: str
    state: str | None
    state_numeric: float | None
    attributes: dict[str, Any] | None
    context_id: str | None
    is_state_change: bool | None  # NEW: old_state is None or old_state.state != new_state.state
    origin: Origin = Origin.LIVE  # NEW
```

In `listener.py`, compute `is_state_change` from `event.data.get("old_state")`.

### 2.2 Sanitization (fixes B6, B7)

- `parse_state_numeric` returns `None` for non-finite values (`math.isfinite`).
- Add `sanitize_text(s) -> s.replace("\x00", "")`, applied to `state`, `entity_id` and `context_id`.
- JSON serialization uses a dedicated `serialize_attributes(attrs) -> str | None`. It replaces NaN, +Inf and −Inf floats with `None`, removes `\x00` from every string (keys and values), and keeps the current `_json_serial` handling of `datetime`, `date` and `set`. Use `orjson` if it's importable (HA ships it), with `OPT_NON_STR_KEYS`, and fall back to `json.dumps(allow_nan=False)` after the replacement. Move this helper into `db/serialize.py` and import it from `__init__.py` too.

### 2.3 Write statement (`WRITE_STATES_SQL`)

One round-trip per batch, atomic, idempotent. Attributes are sent as **pre-serialized JSON text** in a `text[]`, then cast in SQL. That way the jsonb codec never sees arrays, and the hash is computed on the canonical `jsonb::text`.

```sql
WITH input AS (
    SELECT t.time, t.entity_id, t.state, t.state_numeric,
           t.attributes_json::jsonb AS attributes,
           t.context_id, t.is_state_change, t.origin
    FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::float8[],
                $5::text[], $6::text[], $7::bool[], $8::text[])
         AS t(time, entity_id, state, state_numeric, attributes_json,
              context_id, is_state_change, origin)
),
hashed AS (
    SELECT *, CASE WHEN attributes IS NULL THEN NULL
                   ELSE md5(attributes::text)::uuid END AS attributes_id
    FROM input
),
ins_attrs AS (
    INSERT INTO ha_state_attributes (attributes_id, attributes, last_used)
    SELECT DISTINCT ON (attributes_id) attributes_id, attributes, CURRENT_DATE
    FROM hashed WHERE attributes_id IS NOT NULL
    ON CONFLICT (attributes_id) DO UPDATE
        SET last_used = EXCLUDED.last_used
        WHERE ha_state_attributes.last_used < EXCLUDED.last_used   -- at most one write per id per day
)
INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes_id,
                       context_id, is_state_change, origin)
SELECT time, entity_id, state, state_numeric, attributes_id,
       context_id, is_state_change, origin
FROM hashed
ON CONFLICT (entity_id, time) DO NOTHING;
```

- `conn.execute(...)` returns a status string `"INSERT 0 <n>"`. Parse `n`: rows inserted = `n`, duplicates = `len(batch) - n`. Add a stat `total_duplicates`.
- Use `execute(..., timeout=30)`.

### 2.4 Queue, batching and flush (fixes B1, B5)

- Replace `asyncio.Queue` with a `collections.deque`, plus a manual capacity check (`max_queue_size`, default 50000; raised from the original 10000 during WP2: about 0.5 KB per typical queued event, so roughly 25 MB worst case. WP4 should revisit it once the spool exists).
- `batch_size` = **rows per statement**. Change the default from 50 to 500; the options flow allows 1–5000.
- Flush loop:
  - Wake every `flush_interval` seconds, **or** early when the queue reaches `batch_size` (use an `asyncio.Event` that `enqueue` sets).
  - Write repeatedly, `batch_size` rows at a time, until the queue is empty.
  - Only proceed when `self.state` allows writing (see 2.5).
- `async def drain(timeout: float) -> list[QueueItem]`: write everything possible within `timeout` and **return what's left**, without dropping it. WP4 and WP6 use the return value for spooling. `stop()` calls `drain`.

### 2.5 Retry policy and writer state (fixes B2)

Writer states (`enum WriterState`): `STARTING`, `CONNECTED`, `RETRYING`, `DISCONNECTED`. WP3 drives `STARTING → CONNECTED` and supplies the pool.

- The batch being written is held in `self._pending` and is **not** removed from the head of the queue until it's written or dead-lettered.
- **Transient errors** (retry forever): `OSError`, `TimeoutError`, `asyncio.TimeoutError`, `asyncpg.PostgresConnectionError`, `asyncpg.InterfaceError`, `asyncpg.CannotConnectNowError`, `asyncpg.TooManyConnectionsError`, `asyncpg.QueryCanceledError`, `asyncpg.UndefinedTableError` (this one also calls `supervisor.request_remigrate()` from WP3), plus any other unexpected `Exception`, which is logged with a traceback the first time.
  - Backoff: `delay = min(60, 2 ** (attempt - 1)) * random.uniform(0.8, 1.2)`.
  - After the first failure, move to `RETRYING`. After 60s of continuous failure, move to `DISCONNECTED`. On the first success, move back to `CONNECTED` and reset `attempt`.
  - Log at WARNING on the first failure and on each state change, then at DEBUG. Don't spam the log.
- **Permanent errors**: `asyncpg.DataError` (and subclasses), `asyncpg.IntegrityConstraintViolationError`, `asyncpg.CharacterNotInRepertoireError`, `asyncpg.UntranslatableCharacterError`. Handle them with **poison isolation**:
  - `async def _write_isolating(rows)`: try the write. On a permanent error, if `len(rows) > 1`, split into halves and recurse on each. If `len(rows) == 1`, insert into `ha_dead_letter` (payload = JSON of the row with `\x00` removed; error = `repr(exc)`), increment `total_dead_lettered`, and log at ERROR with the entity id.
  - A transient error during isolation propagates up to the normal retry path.
- `is_healthy` becomes `state == CONNECTED`.

### 2.6 Metadata upsert (fixes B3)

- Runs only after a **successful** write, in the same flush cycle, as **one statement** with `unnest`:

```sql
INSERT INTO ha_entity_metadata AS m
    (entity_id, domain, friendly_name, unit_of_measurement, device_class, is_numeric, first_seen, last_seen)
SELECT * , NOW(), NOW() FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::bool[])
ON CONFLICT (entity_id) DO UPDATE SET
    friendly_name       = EXCLUDED.friendly_name,
    unit_of_measurement = EXCLUDED.unit_of_measurement,
    device_class        = EXCLUDED.device_class,
    is_numeric          = EXCLUDED.is_numeric OR m.is_numeric,
    last_seen           = NOW();
```

- Only include entities whose state is **not** in `IGNORED_STATES`. Unavailable or unknown states often lack the unit, which is why the old code needed `COALESCE`.
- Keep an in-memory cache `dict[entity_id, tuple(friendly_name, unit, device_class, is_numeric)]` plus the last time each entity was written. Include an entity only if its tuple changed **or** its `last_seen` is older than 10 minutes. This cuts metadata writes by orders of magnitude.
- Metadata failures are logged at DEBUG and never affect the states path.

### 2.7 Tests

Unit tests with a mocked pool and connection:
- transient error → retried with backoff; batch not lost; state transitions `CONNECTED → RETRYING → DISCONNECTED → CONNECTED`
- a permanent error in a 500-row batch with exactly one bad row → 499 written, 1 dead-lettered, about 9 extra round-trips
- `drain()` returns the leftovers on timeout
- `batch_size` respected per statement
- NaN, Inf and `\x00` sanitization
- metadata cache throttling

Integration tests: real write path, duplicate batch is a no-op, attributes deduplicated (100 rows with identical attributes → 1 row in `ha_state_attributes`).

**Acceptance:** stopping the DB container for 2 minutes during an integration test loses no events, provided the queue doesn't overflow.

---

## WP3 — Connection supervisor, non-blocking setup, reauth

**Goal:** HA setup never blocks on, or fails because of, the database. Events are captured from the moment the integration loads. Migrations and policies run whenever the DB becomes reachable. Auth failures start the reauth flow. Fixes B8 (the DB-down-at-boot part).

**Files:** `db/connection.py` (new), `__init__.py`, `config_flow.py`, `strings.json`, `translations/en.json`, `tests/test_init.py`, `tests/test_config_flow.py`.

### 3.1 `ConnectionSupervisor`

```python
class ConnectionSupervisor:
    state: SupervisorState  # CONNECTING | MIGRATING | READY | AUTH_FAILED
    pool: asyncpg.Pool | None
    async def run(self) -> None  # background task
    def request_remigrate(self) -> None
    async def wait_ready(self) -> asyncpg.Pool
    def add_ready_callback(self, cb: Callable[[asyncpg.Pool], Awaitable[None]]) -> None
```

`run()` loop:
1. Create the pool, using `_create_pool` from `__init__.py` moved into this module. On `asyncpg.InvalidPasswordError` or `asyncpg.InvalidAuthorizationSpecificationError`: set `AUTH_FAILED`, call `entry.async_start_reauth(hass)`, and stop looping. On transient errors, back off (same formula as WP2, capped at 60s) and retry forever.
2. `MIGRATING`: run `MigrationManager.migrate()`, then `apply_retention_policies` and `apply_compression_policy`. A migration failure is logged at ERROR and retried with backoff. Never write states while the schema is unknown.
3. `READY`: call `exporter.set_pool(pool)` and switch the writer from `STARTING` to `CONNECTED`, then invoke the ready callbacks. WP4 replay, WP5 backfill, WP6 lifecycle and snapshot, and WP7 registry sync all register here.
4. Then wait on an `asyncio.Event`. `request_remigrate()` sets it and the loop goes back to step 2, for example after an `UndefinedTableError` because the DB was recreated.

Ready callbacks must be idempotent: they run on every (re)connection that re-migrates.

### 3.2 `async_setup_entry` changes

- Don't create the pool and don't raise `ConfigEntryNotReady`. Instead:
  1. Build the exporter in `STARTING` state, with no pool yet. The queue (and the WP4 spool) absorbs events.
  2. Register the state listener **immediately**.
  3. Start `supervisor.run()` as a background task.
  4. Forward the sensor platform.
- The options update listener applies policies only if `supervisor.state == READY`. Otherwise the next migration cycle picks them up.
- Unload: stop the supervisor, then `exporter.stop()` (WP6 refines this), then close the pool if one exists.

### 3.3 Config flow

- `async_step_reauth` / `async_step_reauth_confirm`: ask for username and password, validate with the existing `validate_connection`, then `async_update_reload_and_abort`.
- `async_step_reconfigure`: same fields as the user step, prefilled, validated, `async_update_reload_and_abort`.
- Add strings for both.

### 3.4 Tests

- Setup succeeds with the DB unreachable, and the listener enqueues events.
- The supervisor reaches READY once a mocked `create_pool` starts succeeding.
- An auth error triggers reauth.
- The reauth and reconfigure flows update `entry.data`.

**Acceptance:** start HA with the DB container stopped, then start the DB. The integration becomes READY without a reload, and events from the downtime are written (from memory if within the queue capacity, otherwise via WP4).

---

## WP4 — Disk spool

**Goal:** survive long DB outages and HA restarts while the DB is down, without unbounded memory use.

**Files:** `spool.py` (new), `db/writer.py`, `const.py`, `config_flow.py` (new option), `strings.json`, `translations/en.json`, `tests/test_spool.py` (new), integration tests.

### 4.1 Storage layout

- Directory: `hass.config.path(".storage", "timescaledb_exporter", "spool")`.
- Segment files: `seg-<20-digit zero-padded time_ns>.jsonl`. Sorting the names lexicographically gives write order.
- One JSON object per line. Each record has a type field `"k"`:
  - `"k": "s"` → `StateChange`: `{"k":"s","t":iso8601,"e":entity_id,"s":state,"n":state_numeric,"a":attributes_json_string_or_null,"c":context_id,"sc":is_state_change,"o":origin}`
  - `"k": "l"` → lifecycle event (WP6), `"k": "r"` → entity rename (WP7). The writer queue carries all three item types (see 4.4).
- Store attributes as the already-sanitized JSON string from `serialize_attributes`, so replay doesn't re-serialize.
- Maximum segment size is 8 MiB; then rotate to a new segment.

### 4.2 `DiskSpool` API

All methods are `async` and do their file work in the executor.

```python
class DiskSpool:
    def __init__(self, hass, directory: str, max_bytes: int) -> None
    async def load(self) -> None                         # scan existing segments, count records (on startup)
    async def append(self, items: list[QueueItem]) -> int  # returns number of items persisted
    async def oldest_segment(self) -> SpoolSegment | None
    async def read_segment(self, seg) -> list[QueueItem]   # skips + counts corrupt lines
    async def delete_segment(self, seg) -> None
    pending_records: int
    size_bytes: int
```

- `append` opens the segment in append mode, writes the lines, then `flush()` and `os.fsync()`.
- When appending would exceed `max_bytes`, delete the **oldest** segment first, add its record count to `stats.total_dropped`, and log a WARNING.
- If `spool_max_mb == 0`, the spool is disabled and overflow drops the oldest items in memory (counted in `total_dropped`).

### 4.3 When to spool (in the writer's flush loop)

- When writer state is `DISCONNECTED` or `STARTING`, **and** `len(queue) >= spool_threshold` (default 50% of `max_queue_size`): move queue items to the spool, keeping the newest `batch_size` items in memory.
- On shutdown or unload: whatever `drain(timeout)` returns gets appended to the spool (WP6).
- `enqueue` when the queue is full: synchronously drop the **oldest** item and count it. The threshold-based spooling should make this rare.

### 4.4 Replay

- Runs as part of the flush loop when the state is `CONNECTED` and the spool isn't empty. **Live items have priority**: each loop iteration first flushes the live queue, then replays **one** batch from the spool.
- Read the oldest segment and write it in `batch_size` chunks through the same `_write_isolating` path. Because inserts are idempotent (`ON CONFLICT DO NOTHING`), a crash mid-segment just re-replays it. Delete the segment only after all its rows are written.
- Lifecycle and rename items go through their own insert statements (WP6, WP7).
- **Aggregate refresh after replay:** track the minimum `time` replayed per segment. If it's older than `now() - 1 day` (outside the 5-minute cagg's refresh window), call `refresh_aggregates(conn, start=min_time, end=now())` from `db/aggregates.py` (created in WP5; if WP5 isn't merged yet, create the helper here and WP5 reuses it).
- New stats: `total_spooled`, `total_replayed`, `spool_pending` (gauge), `spool_bytes` (gauge).

### 4.5 Options

- `spool_max_mb`: default 512, range 0–10240, where 0 disables the spool.

### 4.6 Tests

- Append, read and delete round trip, including attributes with unicode.
- A corrupt line is skipped and counted.
- Cap enforcement deletes the oldest segment.
- The writer spools when disconnected and the threshold is hit.
- Replay after reconnect writes everything with no duplicates.
- Replay is interrupted mid-segment and resumed → no duplicates, no loss.

**Acceptance:** with the DB stopped, generate more events than `max_queue_size`, then restart HA (spool persisted), then start the DB. Every event ends up in `ha_states` exactly once.

---

## WP5 — Legacy backfill, aggregate refresh, housekeeping

**Goal:** copy the roughly 85M legacy rows into the v2 table in the background, resumably and without exhausting disk; rebuild the aggregates over history; provide a way to drop legacy data; and garbage-collect orphan attribute rows.

**Files:** `db/backfill.py` (new), `db/aggregates.py` (new, or extend it if WP4 created it), `db/housekeeping.py` (new), `services.yaml` (new), `__init__.py` (service registration), `strings.json`, `translations/en.json`, tests.

### 5.1 `refresh_aggregates(conn, start, end)` in `db/aggregates.py`

- `CALL refresh_continuous_aggregate(...)` **can't run inside a transaction**. Use a plain `conn.execute` on a connection with no open transaction.
- Align the window: `start` floored to the day (UTC), `end = min(end ceiled to the day, now() - 1 hour)`. TimescaleDB only refreshes whole buckets inside the window.
- Refresh in order: `ha_states_5min` → `ha_states_hourly` → `ha_states_daily`, then `ha_state_changes_hourly` → `ha_state_changes_daily`.
- Split windows longer than 30 days into 30-day pieces, so a single call doesn't hold resources too long. Use `timeout=1800`.

### 5.2 `LegacyBackfill` task

Registered as a supervisor ready callback (WP3). It runs one instance at a time, guarded by `pg_try_advisory_lock(hashtext('ha_backfill'))` on a **dedicated** connection acquired for the task's lifetime.

1. Read the `ha_backfill_progress` row for `legacy_states_v2`. If `phase = 'done'`, return.
2. If the `ha_states_legacy` table doesn't exist, set `phase = 'done'` and return.
3. If `lower_bound` is NULL: compute `SELECT min(time), max(time) FROM ha_states_legacy`.
   - If the legacy table is **empty** (a fresh install): drop all legacy objects right away (see 5.4, without the confirmation guard), set `phase = 'done'` and return.
   - Otherwise store `lower_bound`, set `upper_bound = max + interval '1 microsecond'` and `copy_done_from = upper_bound`.
4. **Copy phase**, newest to oldest, so recent history becomes available first. Repeat while `copy_done_from > effective_lower` (where `effective_lower = greatest(lower_bound, now() - retention_raw_days)`, or `lower_bound` if retention is 0):
   - `win_end = copy_done_from`, `win_start = greatest(win_end - interval '1 day', effective_lower)`.
   - In **one transaction**: run the copy statement below with `timeout=900`, then `UPDATE ha_backfill_progress SET copy_done_from = win_start, rows_copied = rows_copied + <n>`.
   - After the commit, if `win_end < now() - compression_after_days`, compress the chunks of that window: `SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks('ha_states', newer_than => win_start, older_than => win_end) c`. This keeps disk use bounded during backfill.
   - `await asyncio.sleep(0.5)` between windows. Pause (poll every 5s) while the writer state isn't `CONNECTED` or the spool has pending records. Live data comes first.
   - Log progress at INFO every 10 windows, as % of the time range and rows copied.
5. Copy statement. It computes `is_state_change` with `LAG` and a 1-day lookback, so the first row of each window has a predecessor:

```sql
WITH src AS (
    SELECT time, entity_id, state, state_numeric, attributes, context_id,
           state IS DISTINCT FROM LAG(state) OVER (PARTITION BY entity_id ORDER BY time) AS is_change
    FROM ha_states_legacy
    WHERE time >= $1::timestamptz - INTERVAL '1 day' AND time < $2::timestamptz
),
win AS (
    SELECT *, CASE WHEN attributes IS NULL THEN NULL ELSE md5(attributes::text)::uuid END AS attributes_id
    FROM src WHERE time >= $1::timestamptz
),
ins_attrs AS (
    INSERT INTO ha_state_attributes (attributes_id, attributes, first_seen, last_used)
    SELECT DISTINCT ON (attributes_id) attributes_id, attributes, min(time) OVER (PARTITION BY attributes_id),
           (max(time) OVER (PARTITION BY attributes_id))::date
    FROM win WHERE attributes_id IS NOT NULL
    ON CONFLICT (attributes_id) DO UPDATE
        SET last_used = GREATEST(ha_state_attributes.last_used, EXCLUDED.last_used)
        WHERE ha_state_attributes.last_used < EXCLUDED.last_used
)
INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes_id, context_id, is_state_change, origin)
SELECT time, entity_id, state, state_numeric, attributes_id, context_id, is_change, 'backfill'
FROM win
ON CONFLICT (entity_id, time) DO NOTHING;
```

   Legacy duplicate `(entity_id, time)` rows are dropped automatically by `ON CONFLICT`.

6. When the copy finishes: set `phase = 'refresh'` and `refresh_done_until = effective_lower`.
7. **Refresh phase**, oldest to newest, in 30-day steps: `refresh_aggregates(conn, refresh_done_until, step_end)`, then update `refresh_done_until`. Continue until `upper_bound`.
8. Set `phase = 'done'` and `completed_at = now()`. Log INFO. Raise a Repairs issue of severity WARNING, `legacy_data_ready_to_drop` (non-fixable, informational), that tells the user they can call the `drop_legacy_data` service.
9. If the task errors: log the exception, back off for 5 minutes, and retry from the saved progress. If it fails 5 times in a row, raise a Repairs issue `backfill_failed` with the error text, and stop until the next HA restart.

**Expected cost on the production DB:** about 270 day-windows of around 300k rows each. Expect tens of minutes to a few hours depending on hardware. Peak extra disk is roughly the compressed size of the new data plus one uncompressed day. The legacy data stays until it's dropped, so the README must tell users to have free disk space roughly equal to the current `ha_states` size.

### 5.3 Sensor / progress exposure

Expose `backfill_progress` as a 0–100 % value: `(upper_bound - copy_done_from) / (upper_bound - effective_lower)` during copy, 100 once `phase` is `'refresh'` or `'done'`. Add `backfill_phase` as a string. WP8 turns these into sensors; this WP just exposes them as properties on the backfill object.

### 5.4 Service `timescaledb_exporter.drop_legacy_data`

- Fields: `include_aggregates` (bool, default `false`).
- Refuses, with `ServiceValidationError`, unless `phase = 'done'`.
- Drops `ha_states_legacy` plus its indexes (via `DROP TABLE ... CASCADE`, which also drops the legacy caggs that depend on it). **Because of that cascade**, when `include_aggregates` is false the service must refuse with a clear message if any legacy cagg contains buckets older than `effective_lower`. That aggregated history exists only in the legacy caggs. Tell the user to call again with `include_aggregates: true` to accept losing it.
- Deletes the `legacy_data_ready_to_drop` repair issue.
- Document in `services.yaml`.

### 5.5 Housekeeping task (daily)

A background loop that runs once every 24h, starting 10 minutes after READY:
- **Attribute GC** (only when `retention_raw_days > 0` and backfill `phase = 'done'`): `DELETE FROM ha_state_attributes WHERE last_used < CURRENT_DATE - (<retention_raw_days> + 2)`. Do it in batches of 10k with `ctid IN (SELECT ctid ... LIMIT 10000)` until 0 rows.
- **Legacy retention:** V008 removed the legacy retention policies, so legacy data stays until `drop_legacy_data` is called, even past the configured retention. Decide in this WP whether to re-apply the current retention options to the `*_legacy` objects once the backfill `phase = 'done'`.
- **Dead letter pruning:** `DELETE FROM ha_dead_letter WHERE logged_at < NOW() - INTERVAL '30 days'`.

### 5.6 Tests (integration)

- Seed legacy with 3 days of data, including duplicates and attribute-only updates. Run the backfill to completion and assert: row counts (minus duplicates), attribute dedup, the `is_state_change` values, the aggregates populated over the whole range, and `phase = 'done'`.
- Interrupt after the first window, restart the task → it resumes without duplicates.
- An empty legacy table → legacy objects dropped, `phase = 'done'`.
- `drop_legacy_data` refusal and success paths.
- Attribute GC deletes only rows whose `last_used` is old enough.

---

## WP6 — Home Assistant lifecycle: shutdown, restarts, startup snapshot

**Goal:** no events lost at shutdown; restarts are visible in the data; entities whose state was set before the listener registered still get a baseline row.

**Files:** `lifecycle.py` (new), `db/migrations/versions/V009__lifecycle.sql`, `db/sql.py`, `db/writer.py` (queue item type), `listener.py`, `__init__.py`, `const.py`, `config_flow.py` (one option), strings, tests.

### 6.1 V009

```sql
CREATE TABLE ha_lifecycle (
    time        TIMESTAMPTZ NOT NULL,
    event       TEXT        NOT NULL,  -- see list below
    ha_version  TEXT,
    detail      JSONB,
    CONSTRAINT ha_lifecycle_time_event_key UNIQUE (time, event)
);
CREATE INDEX ix_ha_lifecycle_time ON ha_lifecycle (time DESC);
```

This is a plain table, not a hypertable. It's tiny.

Event values:
- `exporter_start`: the integration was set up (written when the entry is set up).
- `ha_started`: `EVENT_HOMEASSISTANT_STARTED` fired, or HA was already running at setup.
- `ha_stop`: `EVENT_HOMEASSISTANT_STOP`.
- `exporter_stop`: the entry was unloaded, or the final write finished.
- `unclean_shutdown`: detected at startup (6.4).
- `db_outage`: written on reconnect, with `detail = {"from": iso, "to": iso, "spooled": n}`.

### 6.2 Queue item types

Generalize the writer queue to carry `StateChange | LifecycleEvent | EntityRename` (the last one is used by WP7). In each flush, group items by type. Write states with `WRITE_STATES_SQL`, and lifecycle events with `INSERT ... ON CONFLICT DO NOTHING`. All types go through the spool (WP4 record kinds `"l"` and `"r"`).

### 6.3 Shutdown handling (fixes B1 completely)

- On `EVENT_HOMEASSISTANT_STOP`: enqueue `ha_stop`.
- On `EVENT_HOMEASSISTANT_FINAL_WRITE`: enqueue `exporter_stop`, then `leftover = await exporter.drain(timeout=10)`, then `await spool.append(leftover)`, then close the pool. This mirrors how the recorder does its final commit.
- `async_unload_entry` runs the same sequence. Guard it with a `_stopped` flag so it runs exactly once, whether HA unloads entries during shutdown or not.
- Register the listeners with `hass.bus.async_listen_once` and unsubscribe them on unload via `entry.async_on_unload`.

### 6.4 Startup handling

- At setup, enqueue `exporter_start` with `detail = {"version": <manifest version>}`.
- Use `homeassistant.helpers.start.async_at_started(hass, cb)`. The callback fires immediately if HA is already running, for example on an integration reload. In the callback:
  1. Enqueue `ha_started`.
  2. **Snapshot:** for every state in `hass.states.async_all()` that isn't excluded, enqueue a `StateChange` with `time = state.last_updated`, `origin = Origin.SNAPSHOT` and `is_state_change = None`. Since the time is the state's own `last_updated`, this is a no-op for rows already captured (via `ON CONFLICT`), and it fills in only entities whose state was set before the listener registered. Spread the enqueueing in chunks of 1000 with `await asyncio.sleep(0)` between chunks.
- **Unclean shutdown detection** (a supervisor ready callback, run once per HA start): read the latest `ha_lifecycle` row from **before** this run's `exporter_start`. If its event isn't `ha_stop` or `exporter_stop`, insert `unclean_shutdown` with `detail = {"last_event": <event>, "last_event_time": <time>, "last_state_time": (SELECT max(time) FROM ha_states WHERE time > <last_event_time>)}`.
- **DB outage marker:** the writer records when it entered `DISCONNECTED` and how many items it spooled. On returning to `CONNECTED`, it enqueues `db_outage`.

### 6.5 Startup noise option

- New option `ignore_startup_unavailable` (bool, default **false**, so the current behaviour is kept).
- When true: until `ha_started` has fired, the listener drops events where `old_state is None` and `new_state.state in ("unavailable", "unknown")`.

### 6.6 Tests

- FINAL_WRITE with the DB down → items end up in the spool, nothing lost.
- FINAL_WRITE followed by unload → the sequence runs once.
- Snapshot enqueues one row per non-excluded entity, and rows that already exist aren't duplicated (integration).
- Unclean shutdown detection.
- The `db_outage` row is written after reconnecting.
- The startup noise filter.

---

## WP7 — Entity registry: renames and metadata enrichment

**Goal:** record every entity rename in a TimescaleDB table, catch renames made while the exporter wasn't running, enrich metadata with registry data, and provide SQL helpers to query history across renames.

**Files:** `registry.py` (new), `db/migrations/versions/V010__entity_registry.sql`, `db/sql.py`, `db/writer.py` (EntityRename item), `__init__.py`, tests.

### 7.1 V010

```sql
CREATE TABLE ha_entity_renames (
    id             BIGSERIAL   PRIMARY KEY,
    time           TIMESTAMPTZ NOT NULL,
    old_entity_id  TEXT        NOT NULL,
    new_entity_id  TEXT        NOT NULL,
    unique_id      TEXT,
    platform       TEXT,
    source         TEXT        NOT NULL,    -- 'event' | 'registry_diff'
    CONSTRAINT ha_entity_renames_key UNIQUE (time, old_entity_id, new_entity_id)
);
CREATE INDEX ix_ha_entity_renames_new ON ha_entity_renames (new_entity_id, time DESC);
CREATE INDEX ix_ha_entity_renames_old ON ha_entity_renames (old_entity_id, time DESC);

ALTER TABLE ha_entity_metadata
    ADD COLUMN unique_id   TEXT,
    ADD COLUMN platform    TEXT,
    ADD COLUMN device_id   TEXT,
    ADD COLUMN area_id     TEXT,
    ADD COLUMN area_name   TEXT,
    ADD COLUMN labels      TEXT[],
    ADD COLUMN renamed_to  TEXT,          -- set when this entity_id was renamed away
    ADD COLUMN removed_at  TIMESTAMPTZ;   -- set when removed from the registry
ALTER TABLE ha_entity_metadata            -- NULL until a state is exported
    ALTER COLUMN first_seen DROP DEFAULT,
    ALTER COLUMN last_seen DROP DEFAULT;
```

**Query-time resolution functions** (also in V010):

```sql
-- All entity_ids that make up the history of the CURRENT entity p_entity_id,
-- each with the time range in which that id belonged to it.
-- An id changes hands when an entity is renamed to it, but also when one is
-- renamed away from it: a new entity may have taken it since.
CREATE OR REPLACE FUNCTION ha_entity_id_history(p_entity_id TEXT)
RETURNS TABLE (entity_id TEXT, valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ)
LANGUAGE sql STABLE PARALLEL SAFE AS $$
WITH RECURSIVE hist(entity_id, valid_from, valid_to, depth) AS (
    SELECT p_entity_id,
           COALESCE(GREATEST(
               (SELECT max(r.time) FROM ha_entity_renames r WHERE r.new_entity_id = p_entity_id),
               (SELECT max(r.time) FROM ha_entity_renames r WHERE r.old_entity_id = p_entity_id)),
               '-infinity'::timestamptz),
           'infinity'::timestamptz,
           0
    UNION ALL
    SELECT r.old_entity_id,
           COALESCE(GREATEST(
               (SELECT max(r2.time) FROM ha_entity_renames r2
                WHERE r2.new_entity_id = r.old_entity_id AND r2.time < r.time),
               -- Not a rename of this same entity: that one was recorded twice.
               (SELECT max(r2.time) FROM ha_entity_renames r2
                WHERE r2.old_entity_id = r.old_entity_id AND r2.time < r.time
                  AND ((r2.platform, r2.unique_id) = (r.platform, r.unique_id)) IS NOT TRUE)),
               '-infinity'::timestamptz),
           r.time,
           h.depth + 1
    FROM hist h
    JOIN ha_entity_renames r
      ON r.new_entity_id = h.entity_id AND r.time = h.valid_from
    WHERE h.depth < 50
)
SELECT entity_id, valid_from, valid_to FROM hist;
$$;

-- The current entity_id for a (possibly old) entity_id, following renames forward in time.
CREATE OR REPLACE FUNCTION ha_current_entity_id(p_entity_id TEXT)
RETURNS TEXT LANGUAGE sql STABLE PARALLEL SAFE AS $$
WITH RECURSIVE fwd(entity_id, at, depth) AS (
    SELECT p_entity_id, '-infinity'::timestamptz, 0
    UNION ALL
    SELECT r.new_entity_id, r.time, f.depth + 1
    FROM fwd f
    JOIN LATERAL (
        SELECT new_entity_id, time FROM ha_entity_renames
        WHERE old_entity_id = f.entity_id AND time > f.at
        ORDER BY time ASC LIMIT 1
    ) r ON TRUE
    WHERE f.depth < 50
)
SELECT entity_id FROM fwd ORDER BY depth DESC LIMIT 1;
$$;
```

Example query to document in the README:

```sql
SELECT s.time, s.state_numeric
FROM ha_entity_id_history('sensor.living_room_temperature') h
JOIN ha_states s
  ON s.entity_id = h.entity_id AND s.time >= h.valid_from AND s.time < h.valid_to
WHERE s.time > NOW() - INTERVAL '30 days'
ORDER BY s.time;
```

Against the aggregates, a bucket is stamped with its start, so the one containing the rename starts before `valid_from`. Match the buckets that overlap the range instead, and combine the rows of both ids:

```sql
-- Hourly averages of an entity across renames
SELECT bucket, SUM(sum_value) / SUM(sample_count) AS avg_value,
       MIN(min_value) AS min_value, MAX(max_value) AS max_value
FROM (
    SELECT DISTINCT s.*
    FROM ha_entity_id_history('sensor.living_room_temperature') h
    JOIN ha_states_hourly s
      ON s.entity_id = h.entity_id
     AND s.bucket > h.valid_from - INTERVAL '1 hour' AND s.bucket < h.valid_to
    WHERE s.bucket > NOW() - INTERVAL '30 days'
) b
GROUP BY bucket
ORDER BY bucket;
```

### 7.2 Live rename capture

- Listen to `er.EVENT_ENTITY_REGISTRY_UPDATED` (`from homeassistant.helpers import entity_registry as er`).
  - `action == "update"` with `"old_entity_id"` in `event.data`: enqueue `EntityRename(time=event.time_fired, old=event.data["old_entity_id"], new=event.data["entity_id"], unique_id, platform, source="event")`. (Not the current time: Home Assistant's own listener may already have written the new id's first state.) Get `unique_id` and `platform` from `er.async_get(hass).async_get(new_entity_id)`. When written, also run `UPDATE ha_entity_metadata SET renamed_to = $new WHERE entity_id = $old`.
  - `action == "update"` without a rename, or `action == "create"`: schedule a metadata refresh for that entity (7.4).
  - `action == "remove"`: `UPDATE ha_entity_metadata SET removed_at = NOW() WHERE entity_id = $1`. Best effort, only when connected; the full sync marks the ones this missed (7.4).
- Renames are queue items, so they're spooled and durable (WP4 kind `"r"`). Insert with `ON CONFLICT DO NOTHING`. When the queue or the spool is full, they are kept and state changes are dropped.
- Renames apply regardless of the exclusion filters. They're cheap, and a rename can move an entity into or out of an excluded pattern.

### 7.3 Offline rename detection (registry diff)

A supervisor ready callback. The diff runs on the first READY of a run; later on, the listeners see every rename.
1. When the listeners are registered, remember the `entity_id` of each registry entry, by `(domain, platform, unique_id)`. Entries that share a key (unique ids `123` and `"123"`) are left out.
2. At READY, once the renames of earlier runs are written, load from the DB the `entity_id` each entry had when the previous run ended. That's its row in `ha_entity_metadata`, unless `ha_entity_renames` shows it was renamed away from there: then it's the `new_entity_id` of its last rename. Ignore the renames of this run.
3. Where the two differ, and the entry still at `db_entity_id` doesn't have the stored unique id as its `previous_unique_id` (then its integration changed the unique id), record an `EntityRename(old=db_entity_id, new=entity_id_at_start, source="registry_diff")`. All get the same time: just after the last thing earlier runs recorded (the last `ha_lifecycle` event, state or rename). The time is approximate, because the real rename happened while the exporter wasn't running, but the startup snapshot can have rows of the new id from before this run started. Document that.
4. Then run the full metadata sync (7.4) for all registry entries.

### 7.4 Metadata enrichment

- `async_sync_registry_metadata(entity_ids | None)`: for each registry entry, derive `unique_id`, `platform`, `device_id`, `area_id` (the entity's area, or else the device's effective area, which a child device can inherit from its parent), `area_name` (via `ar.async_get(hass)`) and `labels` (sorted list). Upsert with one `unnest` statement: `INSERT ... ON CONFLICT (entity_id) DO UPDATE SET` only these columns, leaving the state-derived columns alone. Clear the registry columns of ids now used by an entity without a registry entry. New rows need `domain`: derive it from the entity_id.
- Also listen to `dr.EVENT_DEVICE_REGISTRY_UPDATED` (when the area changes) and `ar.EVENT_AREA_REGISTRY_UPDATED` (when an area is renamed), and refresh the affected entities. Debounce: coalesce triggers within 5 seconds into one sync.
- These are best-effort direct writes when READY, not queue items. The full sync on every READY covers anything missed: it also sets `removed_at` on stored rows whose `(domain, platform, unique_id)` is no longer in the registry. This assumes one database per Home Assistant instance.

### 7.5 Tests

- Unit: a rename event enqueues an `EntityRename`; the registry diff detects an offline rename; a device area change triggers a sync.
- Integration:
  - `ha_entity_id_history` for the chain `a → b → c`.
  - The chain `a → b`, then a new entity reusing `a` → history of `b` doesn't include the new `a`'s rows after the rename.
  - The cycle `a → b → a` resolves correctly.
  - `ha_current_entity_id` follows chains.

---

## WP8 — Observability: sensors, repairs, diagnostics, Grafana

**Files:** `sensor.py`, `strings.json`, `translations/en.json`, `diagnostics.py`, `repairs`-related code in `__init__.py` or a new `issues.py`, `grafana/dashboard.json`, tests.

### 8.1 Status sensor

- States: `starting`, `migrating`, `ok`, `retrying`, `disconnected`, `auth_failed`, `error`. `error` means permanent errors or dead-letters happened since the last poll; keep the existing "since last poll" logic but base it on `total_dead_lettered`. The state is derived from the supervisor state plus the writer state.
- Make it an `ENUM` device class sensor with `options` listed, and update the translations.
- Attributes: `backfill_phase`, `spool_pending`.

### 8.2 New stats sensors

Same pattern as the existing `SENSOR_DESCRIPTIONS`:

| key | state_class | unit |
|---|---|---|
| `total_duplicates` | TOTAL_INCREASING | — |
| `total_dead_lettered` | TOTAL_INCREASING | — |
| `total_spooled` | TOTAL_INCREASING | — |
| `total_replayed` | TOTAL_INCREASING | — |
| `spool_pending` | MEASUREMENT | — |
| `spool_size` | MEASUREMENT | MiB (`device_class=DATA_SIZE`) |
| `backfill_progress` | MEASUREMENT | % |

### 8.3 Repairs issues

Use `homeassistant.helpers.issue_registry`:

| issue_id | severity | when created | when deleted |
|---|---|---|---|
| `db_unreachable` | ERROR | writer `DISCONNECTED` for ≥ 5 min | on `CONNECTED` |
| `spool_near_full` | WARNING | spool ≥ 80 % of `spool_max_mb` | below 50 % |
| `backfill_failed` | ERROR | WP5 step 9 | when the backfill succeeds |
| `legacy_data_ready_to_drop` | WARNING | WP5 step 8 | after `drop_legacy_data` |

All are `is_fixable=False` and use `translation_key` and `translation_placeholders`. Add an `issues` section to the strings.

### 8.4 Diagnostics

Add: supervisor state, writer state, all new stats, spool info (segments, bytes, pending), the backfill progress row, the dead-letter count, the latest 5 `ha_lifecycle` rows, and the `ha_entity_renames` count.

### 8.5 Grafana

- Add a "Lifecycle" annotation query on `ha_lifecycle`, so restarts and outages show on time-series panels.
- Update the "Entity State History" panel to use `ha_entity_id_history` so it follows renames.
- Make the "Total State Changes" and "Top 20" panels count `is_state_change IS NOT FALSE` only.
- Make the compression-ratio panel include `ha_states` only (the new table). Optionally add a second panel for legacy. The panel is currently broken (D11): rewrite it on `hypertable_compression_stats()`.

---

## WP9 — Optional extras

Each item is independent. Do one per PR, and take migration numbers from V011 onwards in merge order.

1. **Binary states as numbers (opt-in): dropped**, replaced by item 2. The idea was to map `on/off` and the like to `1.0`/`0.0` in `state_numeric`. The existing aggregates average over events, not time, so that doesn't give duty cycles: a switch that is on for 10 minutes of an hour, with one `on` event in it, averages to 1.
2. **Time-weighted averages: designed and built, see 9.2.** The original idea, `average(tws)` per hour, ignores the time before the first and after the last event of each hour, and is NULL for an hour with one event.
3. **Bus event export: designed and built, see 9.3.** Option `exported_event_types`; typical values: `automation_triggered`, `script_started`, `call_service`, `logbook_entry`.
4. **Include filters and label filters: designed and built, see 9.4.** Options `included_entity_globs`, `included_domains` and `excluded_labels`.
5. **Recorder import:** service `timescaledb_exporter.import_recorder_history(start, end)`. It reads `states` and `state_attributes` from HA's recorder DB through `homeassistant.components.recorder.get_instance(hass)` (in the recorder executor) and writes with `origin = 'recorder_import'`. It's idempotent thanks to the unique constraint.
6. **Attribute cache:** keep an LRU (10k) of attribute JSON strings known to be in the DB, and send `NULL` JSON plus a precomputed id for those. This only matters if profiling shows the attribute insert is a bottleneck. **Don't do it without measurements.**

### 9.2 Time-weighted averages (design)

**Goal:** the average of a value weighted by how long it lasted. This gives duty cycles ("the heating was on 23% of yesterday") and fair averages for sensors that report irregularly.

**Files:** `db/time_weighted.py` (new), `db/sql.py`, `db/aggregates.py`, `db/policies.py`, `db/connection.py`, `db/housekeeping.py`, tests.

- **Aggregate** `ha_states_hourly_tw(bucket, entity_id, value_tw, known_tw)`, built directly on `ha_states` with the toolkit's `time_weight('LOCF', …)`. `known_tw` weighs 1 while the entity has a value and 0 while it doesn't, so unavailable time is left out of the average (`integral(value_tw) / integral(known_tw)`) and can be reported.
- **Values:** `state_numeric`, or 1/0 for two-state entities, by domain. Only domains whose states are known are converted: `off` as 0 for a climate entity would mean nothing when `heat` has no value. `person` and `device_tracker`: `home` is 1, any other place 0. `lock`: `locked` is 1. `cover` and `valve`: `closed` is 0. Any other state is "no value". `state_numeric` in `ha_states` doesn't change, so the other aggregates aren't affected. **Changing this mapping means rebuilding the aggregate.**
- **Real-time** (`materialized_only = false`): hours that aren't refreshed yet are computed when queried. Otherwise the last refreshed value would be carried over real changes.
- **Function** `ha_time_weighted(entity_id, from, to, bucket)` returns `bucket, avg_value, known_fraction`. It is a function, not a view, because filling hours without events needs the requested range. It takes the starting value from the last summary before the range, follows renames, stops at now or when the entity was removed, and only accepts whole-hour buckets. Buckets start at `from`, so the caller picks the time zone.
- **Created at runtime, not in a migration**, on every connection, if the `timescaledb_toolkit` extension is installed or can be created. A migration runs once, so installing the extension later would never add the aggregate. Without the extension everything else works as before. No V011 is needed.
- **History:** `refresh_aggregates` includes the aggregate, so the backfill and spool replays cover it. When it is created on a database that already has v2 data, housekeeping refreshes it over the raw data once the backfill is done, resumably (task `time_weighted_hourly` in `ha_backfill_progress`).
- **A broken extension** (for example after moving to an image without it) must not hold up the backfill or the other aggregates: the error is logged and housekeeping tries again daily.
- **Policies:** same refresh and compression as `ha_states_hourly`. Retention follows the hourly option.
- **Known limitation:** while the exporter isn't running, the last value is carried over the gap. `ha_lifecycle` has those periods.
- **Changing the definition:** existing installs keep the aggregate they have, since only its existence is checked. Ship a migration that only drops it (`DROP MATERIALIZED VIEW IF EXISTS ha_states_hourly_tw`): the exporter then recreates it and refills it from the raw data. History older than the raw data is lost.
- **Cost, on the production copy** (2026-12-24; the latest 14 days, 4,430,667 rows, 1,676 entities): 6.2 s to refresh, against 73 s for the other five aggregates together; 24 MB, or 4.9 MB compressed, against 63 MB compressed for the other five. Scaled by row count to all 88M rows: about 2 minutes, 490 MB before compression and 100 MB after. Reading 14 days of hourly values for the busiest entity (142,174 rows) took 0.69 s cold and 0.02 s warm. For 40 real entities the average over the 14 days matched a direct calculation from the raw rows. The production database already has the toolkit (1.30.0).

### 9.3 Bus event export (design)

**Goal:** store chosen Home Assistant events, mainly to answer "what caused this state change?". Events that aren't captured can't be recovered later.

**Files:** `V011__events.sql`, `events.py` (new), `db/writer.py`, `spool.py`, `db/policies.py`, `db/connection.py`, `config_flow.py`, `__init__.py`, strings, tests.

- **Table** `ha_events(time, event_type, event_id, data, context_id, context_user_id, context_parent_id, origin)`, a hypertable with 7-day chunks, compressed after 7 days by `event_type`. The user and parent of the context are kept because a state row only has the context id, and they can't be recovered later.
- **Idempotent:** events have no id, and two can share a type and a time. The exporter gives each a random `event_id` when it captures it. It travels with the event through the queue and the spool, and is part of the unique key, so retries and replays change nothing.
- **Capture:** one listener per chosen type, changed at runtime when the options change. `state_changed`, `state_reported` and `*` are refused. The data is serialized at once, since others can change it after the event.
- **Secrets:** values under keys that look like secrets (`password`, `token`, `code`, …) are replaced by `**REDACTED**` before the event is queued, so they reach neither the spool nor the database. Secrets in free text, such as a notification with a one-time code, can't be recognised; the option says so.
- **The exclusion filters don't apply**, as they are for state changes. Someone who excludes the `automation` domain for its noisy states would otherwise lose the `automation_triggered` events they chose.
- **Queue and spool:** a fourth item type, on the same write path. Under pressure, events are dropped like state changes; renames and lifecycle markers still come first.
- **Retention:** option `retention_events_days` (default 365, 0 = forever).
- **Stats:** `total_events` in the diagnostics. No sensor.

### 9.4 Include and label filters (design)

**Goal:** export only chosen entities, and exclude entities by label instead of by name.

**Files:** `filters.py` (new), `config_flow.py`, `__init__.py`, `listener.py`, `lifecycle.py`, `registry.py`, strings, tests.

- **Order:** without include filters every entity is included; with them, one matching domain or pattern is enough. Exclusions are applied after that and always win, so an entity can't be included back out of an excluded domain.
- **Labels** count on the entity, its device or its area (its own area, or else its device's), like Home Assistant's label targets. The option stores label ids, so renaming a label changes nothing. Deleting a label makes its entities export again.
- **Cache:** the answer is kept per entity, since it's asked for every state change, and forgotten when the options or the entity, device or area registry change.
- **Moved out of the writer:** the filter needs the registries, and the writer never used it. The state listener and the startup snapshot ask it directly.
- **State changes only**, like the exclusions: events, renames and registry metadata are stored for every entity. The legacy backfill copies everything too.
- **Changing a filter** affects later state changes only. Stored data stays, and an entity that is exported again gets its next row when it changes.
- **Typos:** the options form refuses include filters if no current entity would be exported. A typo in an exclusion only exports too much.

---

## WP10 — Documentation and release

- README:
  - Schema v2 tables and views: `ha_states`, `ha_state_attributes`, `ha_states_with_attributes`, `ha_lifecycle`, `ha_entity_renames`, `ha_dead_letter`, `ha_backfill_progress`.
  - The rename-aware query example.
  - The upgrade notes (next bullet).
  - The new options and sensors, and the `drop_legacy_data` service.
- Upgrade notes, under a section "Upgrading from 0.1.x":
  - The upgrade renames existing data to `*_legacy` and copies it in the background. Progress is shown on the `backfill_progress` sensor.
  - **Free disk space roughly equal to the current `ha_states` size is needed** until `drop_legacy_data` is called.
  - Aggregates for older periods appear progressively as the backfill and refresh complete.
  - Custom queries that read `ha_states.attributes` must switch to `ha_states_with_attributes` or join `ha_state_attributes`.
  - The minimum TimescaleDB version: bump the README's "TimescaleDB 2.13+" to the oldest version the WP1 tests actually passed on. If only 2.32 was tested, say "tested on TimescaleDB 2.32 / PostgreSQL 18".
- `CHANGELOG.md`: move `Unreleased` to `[0.2.0] - <date>`.
- Bump the version in `manifest.json` and `pyproject.toml` to `0.2.0`.

---

## Appendix A — HA APIs referenced

| Need | API |
|---|---|
| Lifecycle events | `homeassistant.const`: `EVENT_HOMEASSISTANT_STARTED`, `EVENT_HOMEASSISTANT_STOP`, `EVENT_HOMEASSISTANT_FINAL_WRITE`, `__version__` |
| Run when started (or now if already running) | `homeassistant.helpers.start.async_at_started(hass, callback)` |
| Entity registry | `homeassistant.helpers.entity_registry` as `er`: `er.async_get(hass)`, `er.EVENT_ENTITY_REGISTRY_UPDATED`. Event data: `action` (`create`/`update`/`remove`), `entity_id`, `changes`, and `old_entity_id` (only on rename) |
| Device registry | `homeassistant.helpers.device_registry` as `dr`: `dr.async_get(hass)`, `dr.EVENT_DEVICE_REGISTRY_UPDATED` |
| Area registry | `homeassistant.helpers.area_registry` as `ar`: `ar.async_get(hass)`, `ar.EVENT_AREA_REGISTRY_UPDATED` |
| Repairs | `homeassistant.helpers.issue_registry` as `ir`: `ir.async_create_issue(...)`, `ir.async_delete_issue(...)`, `ir.IssueSeverity` |
| Background tasks | `entry.async_create_background_task(hass, coro, name)` |
| Executor I/O | `await hass.async_add_executor_job(fn, *args)` |
| Reauth | `entry.async_start_reauth(hass)`; config flow `async_step_reauth`, `async_step_reauth_confirm`, `async_step_reconfigure`, `self.async_update_reload_and_abort(...)` |
| Service errors | `homeassistant.exceptions.ServiceValidationError` |

Verify each API against the HA version pinned by `pytest-homeassistant-custom-component` before relying on it. If one has moved, use the current equivalent and note it in the PR.

## Appendix B — TimescaleDB constraints to keep in mind

- `CALL refresh_continuous_aggregate` can't run inside a transaction block. Migrations run inside a transaction, so never refresh in a migration.
- Unique indexes on hypertables must include the partitioning column (`time`). `(entity_id, time)` satisfies that, and `entity_id` is the `segmentby` column, as compressed hypertables require.
- Inserting into compressed chunks works but is slower. That's why the backfill compresses each window right after copying it.
- Policies only refresh within their `start_offset`. Data inserted further in the past (backfill, spool replay) needs an explicit `refresh_aggregates` call.
- `ALTER TABLE … RENAME` and `ALTER MATERIALIZED VIEW … RENAME` on hypertables and caggs are safe: dependent objects and jobs follow by OID.
