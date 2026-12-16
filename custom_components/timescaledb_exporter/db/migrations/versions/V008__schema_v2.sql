-- Schema v2 (see docs/IMPROVEMENT_PLAN.md, WP1).
--
-- The existing hypertable and its continuous aggregates are renamed to *_legacy
-- and left untouched (no in-place rewrite of existing rows). A new ha_states
-- hypertable is created with a UNIQUE (entity_id, time) constraint, deduplicated
-- attributes (ha_state_attributes), is_state_change and origin columns, and the
-- aggregates are recreated with a sample-weighted hourly/daily average.
--
-- The migration manager runs this file inside a single transaction, so nothing
-- here may require running outside a transaction block (no CALL
-- refresh_continuous_aggregate; the legacy backfill and aggregate refresh are
-- done in the background by WP5).

-- ── Step A: rename legacy objects ───────────────────────────────────────────
-- Continuous aggregates reference the hypertable by OID, so they keep working.

ALTER TABLE ha_states RENAME TO ha_states_legacy;
ALTER INDEX IF EXISTS ix_ha_states_entity_time RENAME TO ix_ha_states_legacy_entity_time;
ALTER INDEX IF EXISTS ix_ha_states_numeric     RENAME TO ix_ha_states_legacy_numeric;
-- Default time index created by create_hypertable in V002; renamed so the new
-- hypertable's default index gets the same, predictable name.
ALTER INDEX IF EXISTS ha_states_time_idx       RENAME TO ha_states_legacy_time_idx;

-- IF EXISTS / to_regclass guards: a user may have dropped a V005 aggregate by
-- hand. Without them V008 would fail on every setup and never apply.
ALTER MATERIALIZED VIEW IF EXISTS ha_states_daily         RENAME TO ha_states_daily_legacy;
ALTER MATERIALIZED VIEW IF EXISTS ha_states_hourly        RENAME TO ha_states_hourly_legacy;
ALTER MATERIALIZED VIEW IF EXISTS ha_states_5min          RENAME TO ha_states_5min_legacy;
ALTER MATERIALIZED VIEW IF EXISTS ha_state_changes_daily  RENAME TO ha_state_changes_daily_legacy;
ALTER MATERIALIZED VIEW IF EXISTS ha_state_changes_hourly RENAME TO ha_state_changes_hourly_legacy;

-- The legacy objects are frozen until the user drops them (WP5):
--   * no refresh: the legacy table receives no new rows;
--   * no retention: it would delete history the backfill hasn't copied yet, and
--     the retention options only manage the new objects. All five caggs are
--     covered because the options can add retention to any of them.
-- Their compression jobs are kept (they delete nothing).
-- if_exists only covers a missing policy, not a missing view, hence to_regclass.
SELECT remove_retention_policy('ha_states_legacy', if_exists => TRUE);
DO $$
BEGIN
    IF to_regclass('ha_states_5min_legacy') IS NOT NULL THEN
        PERFORM remove_continuous_aggregate_policy('ha_states_5min_legacy', if_exists => TRUE);
        PERFORM remove_retention_policy('ha_states_5min_legacy', if_exists => TRUE);
    END IF;
    IF to_regclass('ha_states_hourly_legacy') IS NOT NULL THEN
        PERFORM remove_continuous_aggregate_policy('ha_states_hourly_legacy', if_exists => TRUE);
        PERFORM remove_retention_policy('ha_states_hourly_legacy', if_exists => TRUE);
    END IF;
    IF to_regclass('ha_states_daily_legacy') IS NOT NULL THEN
        PERFORM remove_continuous_aggregate_policy('ha_states_daily_legacy', if_exists => TRUE);
        PERFORM remove_retention_policy('ha_states_daily_legacy', if_exists => TRUE);
    END IF;
    IF to_regclass('ha_state_changes_hourly_legacy') IS NOT NULL THEN
        PERFORM remove_continuous_aggregate_policy('ha_state_changes_hourly_legacy', if_exists => TRUE);
        PERFORM remove_retention_policy('ha_state_changes_hourly_legacy', if_exists => TRUE);
    END IF;
    IF to_regclass('ha_state_changes_daily_legacy') IS NOT NULL THEN
        PERFORM remove_continuous_aggregate_policy('ha_state_changes_daily_legacy', if_exists => TRUE);
        PERFORM remove_retention_policy('ha_state_changes_daily_legacy', if_exists => TRUE);
    END IF;
END
$$;

-- ── Step B: deduplicated attributes ─────────────────────────────────────────

CREATE TABLE ha_state_attributes (
    attributes_id  UUID        PRIMARY KEY,          -- md5(attributes::jsonb::text)::uuid
    attributes     JSONB       NOT NULL,
    first_seen     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used      DATE        NOT NULL DEFAULT CURRENT_DATE  -- for garbage collection (WP5)
);

-- ── Step C: new ha_states hypertable ────────────────────────────────────────

CREATE TABLE ha_states (
    time             TIMESTAMPTZ      NOT NULL,
    entity_id        TEXT             NOT NULL,
    state            TEXT,
    state_numeric    DOUBLE PRECISION,
    attributes_id    UUID,             -- NULL only if attributes were NULL
    context_id       TEXT,
    is_state_change  BOOLEAN,          -- TRUE if state differs from previous state; NULL = unknown
    origin           TEXT             NOT NULL DEFAULT 'live',  -- const.py: Origin
    CONSTRAINT ha_states_entity_time_key UNIQUE (entity_id, time),
    -- To add a value later: DROP and re-ADD this constraint in one migration. Use
    -- NOT VALID to skip scanning existing rows (works with compressed chunks).
    CONSTRAINT ha_states_origin_check
        CHECK (origin IN ('live', 'snapshot', 'backfill', 'recorder_import'))
);
SELECT create_hypertable('ha_states', by_range('time', INTERVAL '1 day'));

-- The unique constraint's (entity_id, time) index replaces ix_ha_states_entity_time.
CREATE INDEX ix_ha_states_numeric ON ha_states (entity_id, time DESC)
    WHERE state_numeric IS NOT NULL;

ALTER TABLE ha_states SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'entity_id',
    timescaledb.compress_orderby   = 'time DESC'
);
SELECT add_compression_policy('ha_states', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_retention_policy('ha_states', INTERVAL '365 days', if_not_exists => TRUE);

-- ── Step D: continuous aggregates (weighted average, fixes B4) ──────────────

CREATE MATERIALIZED VIEW ha_states_5min
WITH (timescaledb.continuous) AS
SELECT time_bucket('5 minutes', time)  AS bucket,
       entity_id,
       AVG(state_numeric)              AS avg_value,
       SUM(state_numeric)              AS sum_value,
       MIN(state_numeric)              AS min_value,
       MAX(state_numeric)              AS max_value,
       COUNT(*)                        AS sample_count,
       LAST(state_numeric, time)       AS last_value,
       FIRST(state_numeric, time)      AS first_value
FROM ha_states
WHERE state_numeric IS NOT NULL
GROUP BY bucket, entity_id
WITH NO DATA;

CREATE MATERIALIZED VIEW ha_states_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', bucket)                    AS bucket,
       entity_id,
       SUM(sum_value) / NULLIF(SUM(sample_count), 0)    AS avg_value,   -- weighted (B4)
       SUM(sum_value)                                   AS sum_value,
       MIN(min_value)                                   AS min_value,
       MAX(max_value)                                   AS max_value,
       SUM(sample_count)                                AS sample_count,
       LAST(last_value, bucket)                         AS last_value,
       FIRST(first_value, bucket)                       AS first_value
FROM ha_states_5min
GROUP BY time_bucket('1 hour', bucket), entity_id
WITH NO DATA;

CREATE MATERIALIZED VIEW ha_states_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', bucket)                     AS bucket,
       entity_id,
       SUM(sum_value) / NULLIF(SUM(sample_count), 0)    AS avg_value,   -- weighted (B4)
       SUM(sum_value)                                   AS sum_value,
       MIN(min_value)                                   AS min_value,
       MAX(max_value)                                   AS max_value,
       SUM(sample_count)                                AS sample_count,
       LAST(last_value, bucket)                         AS last_value,
       FIRST(first_value, bucket)                       AS first_value
FROM ha_states_hourly
GROUP BY time_bucket('1 day', bucket), entity_id
WITH NO DATA;

CREATE MATERIALIZED VIEW ha_state_changes_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time)     AS bucket,
       entity_id,
       state,
       COUNT(*)                        AS state_change_count
FROM ha_states
WHERE is_state_change IS NOT FALSE      -- excludes attribute-only updates; NULL (unknown) still counts
GROUP BY bucket, entity_id, state
WITH NO DATA;

CREATE MATERIALIZED VIEW ha_state_changes_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', bucket)    AS bucket,
       entity_id,
       state,
       SUM(state_change_count)         AS state_change_count
FROM ha_state_changes_hourly
GROUP BY time_bucket('1 day', bucket), entity_id, state
WITH NO DATA;

-- Refresh policies (same offsets as V005)
SELECT add_continuous_aggregate_policy('ha_states_5min',
    start_offset      => INTERVAL '1 day',
    end_offset        => INTERVAL '5 minutes',
    schedule_interval => INTERVAL '5 minutes',
    if_not_exists     => TRUE
);
SELECT add_continuous_aggregate_policy('ha_states_hourly',
    start_offset      => INTERVAL '3 days',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour',
    if_not_exists     => TRUE
);
SELECT add_continuous_aggregate_policy('ha_states_daily',
    start_offset      => INTERVAL '7 days',
    end_offset        => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 day',
    if_not_exists     => TRUE
);
SELECT add_continuous_aggregate_policy('ha_state_changes_hourly',
    start_offset      => INTERVAL '3 days',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour',
    if_not_exists     => TRUE
);
SELECT add_continuous_aggregate_policy('ha_state_changes_daily',
    start_offset      => INTERVAL '7 days',
    end_offset        => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 day',
    if_not_exists     => TRUE
);

-- Aggregate compression (same as V007)
ALTER MATERIALIZED VIEW ha_states_5min SET (timescaledb.compress);
SELECT add_compression_policy('ha_states_5min', INTERVAL '7 days', if_not_exists => TRUE);

ALTER MATERIALIZED VIEW ha_states_hourly SET (timescaledb.compress);
SELECT add_compression_policy('ha_states_hourly', INTERVAL '30 days', if_not_exists => TRUE);

ALTER MATERIALIZED VIEW ha_states_daily SET (timescaledb.compress);
SELECT add_compression_policy('ha_states_daily', INTERVAL '90 days', if_not_exists => TRUE);

ALTER MATERIALIZED VIEW ha_state_changes_hourly SET (timescaledb.compress);
SELECT add_compression_policy('ha_state_changes_hourly', INTERVAL '30 days', if_not_exists => TRUE);

ALTER MATERIALIZED VIEW ha_state_changes_daily SET (timescaledb.compress);
SELECT add_compression_policy('ha_state_changes_daily', INTERVAL '90 days', if_not_exists => TRUE);

-- Default aggregate retention (same as V006; ha_states retention is set in step C).
-- No retention on daily aggregates by default: keep forever.
SELECT add_retention_policy('ha_states_5min', INTERVAL '365 days', if_not_exists => TRUE);
SELECT add_retention_policy('ha_states_hourly', INTERVAL '730 days', if_not_exists => TRUE);

-- ── Step E: dead letter table (used by WP2) ─────────────────────────────────

CREATE TABLE ha_dead_letter (
    id          BIGSERIAL   PRIMARY KEY,
    logged_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    entity_id   TEXT,
    event_time  TIMESTAMPTZ,
    payload     TEXT        NOT NULL,   -- JSON text with NULs replaced; TEXT not JSONB so it can never fail
    error       TEXT        NOT NULL
);

-- ── Step F: backfill progress (used by WP5) ─────────────────────────────────
-- min(time)/max(time) of the legacy table are deliberately NOT computed here:
-- that would scan the whole (compressed) legacy table inside this transaction.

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

-- ── Step G: compatibility view for queries that read attributes ─────────────

CREATE VIEW ha_states_with_attributes AS
SELECT s.time, s.entity_id, s.state, s.state_numeric, a.attributes, s.context_id,
       s.is_state_change, s.origin
FROM ha_states s
LEFT JOIN ha_state_attributes a USING (attributes_id);
