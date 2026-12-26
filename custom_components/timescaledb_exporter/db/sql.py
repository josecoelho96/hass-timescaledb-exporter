"""SQL statements used by the exporter at runtime.

All runtime SQL lives here, not inline in Python logic. Schema changes belong in
``db/migrations/versions/``. The exception is the optional time-weighted aggregate
(``TW_CREATE_SQL``), which a migration would create only if its extension is there on
the day it runs. To change its definition, add a migration that drops it: the exporter
recreates it on the same connection.
"""

from __future__ import annotations

from datetime import timedelta

# One round-trip per batch: atomic and idempotent. Attributes arrive as JSON
# text (so the jsonb codec never sees arrays) and are hashed on the canonical
# ``jsonb::text``, which matches what spool replay and the legacy backfill
# compute (decision 6 in docs/IMPROVEMENT_PLAN.md). The command tag of the
# outer INSERT ("INSERT 0 <n>") counts the ha_states rows actually inserted;
# the rest of the batch were duplicates.
WRITE_STATES_SQL = """
WITH input AS (
    SELECT t.time, t.entity_id, t.state, t.state_numeric,
           t.attributes_json::jsonb AS attributes,
           t.context_id, t.is_state_change, t.origin,
           t.context_user_id, t.context_parent_id
    FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::float8[],
                $5::text[], $6::text[], $7::bool[], $8::text[], $9::text[], $10::text[])
         AS t(time, entity_id, state, state_numeric, attributes_json,
              context_id, is_state_change, origin, context_user_id, context_parent_id)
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
        WHERE ha_state_attributes.last_used < EXCLUDED.last_used
)
INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes_id,
                       context_id, is_state_change, origin,
                       context_user_id, context_parent_id)
SELECT time, entity_id, state, state_numeric, attributes_id,
       context_id, is_state_change, origin, context_user_id, context_parent_id
FROM hashed
ON CONFLICT (entity_id, time) DO NOTHING
"""

# One statement per flush. Only entities in a known state are sent, so a field
# can be cleared by sending NULL (no COALESCE).
UPSERT_METADATA_SQL = """
INSERT INTO ha_entity_metadata AS m
    (entity_id, domain, friendly_name, unit_of_measurement, device_class,
     is_numeric, first_seen, last_seen)
SELECT *, NOW(), NOW()
FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::bool[])
ON CONFLICT (entity_id) DO UPDATE SET
    friendly_name       = EXCLUDED.friendly_name,
    unit_of_measurement = EXCLUDED.unit_of_measurement,
    device_class        = EXCLUDED.device_class,
    is_numeric          = EXCLUDED.is_numeric OR m.is_numeric,
    first_seen          = COALESCE(m.first_seen, EXCLUDED.first_seen),
    last_seen           = NOW()
"""

# Poison-row sink (table created by V008).
INSERT_DEAD_LETTER_SQL = (
    "INSERT INTO ha_dead_letter (entity_id, event_time, payload, error) VALUES ($1, $2, $3, $4)"
)

# Refresh one continuous aggregate over [start, end). CALL can't run inside a
# transaction, so it's executed on its own (db/aggregates.py).
REFRESH_CAGG_SQL = (
    "CALL refresh_continuous_aggregate($1::regclass, $2::timestamptz, $3::timestamptz)"
)

# Continuous aggregates in refresh order: each one before those built on it.
CAGG_REFRESH_ORDER = (
    "ha_states_5min",
    "ha_states_hourly",
    "ha_states_daily",
    "ha_state_changes_hourly",
    "ha_state_changes_daily",
)

# ── Time-weighted averages (WP9, db/time_weighted.py) ───────────────────────

TW_CAGG = "ha_states_hourly_tw"
TW_FILL_TASK = "time_weighted_hourly"  # its row in ha_backfill_progress

TOOLKIT_STATUS_SQL = """
SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb_toolkit') AS installed,
       EXISTS (SELECT 1 FROM pg_available_extensions
               WHERE name = 'timescaledb_toolkit') AS available
"""
CREATE_TOOLKIT_SQL = "CREATE EXTENSION IF NOT EXISTS timescaledb_toolkit"
TW_EXISTS_SQL = "SELECT to_regclass('ha_states_hourly_tw') IS NOT NULL"

# The value of a state as a number, or NULL if it has none. Two-state entities are
# 1 or 0. Only domains whose states are known are converted: a climate entity's
# "off" as 0 would mean nothing when "heat" has no value. Where a domain has more
# states than two, every known one counts (a person at "work" isn't home).
_TW_VALUE = """
CASE
    WHEN state_numeric IN ('NaN', 'Infinity', '-Infinity') THEN NULL
    WHEN state_numeric IS NOT NULL THEN state_numeric
    WHEN state IS NULL OR state IN ('unavailable', 'unknown', 'none', '') THEN NULL
    WHEN split_part(entity_id, '.', 1) IN ('person', 'device_tracker')
        THEN CASE WHEN state = 'home' THEN 1 ELSE 0 END
    WHEN split_part(entity_id, '.', 1) = 'lock'
        THEN CASE WHEN state = 'locked' THEN 1 ELSE 0 END
    WHEN split_part(entity_id, '.', 1) IN ('cover', 'valve')
        THEN CASE WHEN state = 'closed' THEN 0 ELSE 1 END
    WHEN split_part(entity_id, '.', 1) IN (
            'automation', 'binary_sensor', 'calendar', 'fan', 'group', 'humidifier',
            'input_boolean', 'light', 'remote', 'schedule', 'script', 'siren', 'switch',
            'update')
        THEN CASE WHEN state IN ('on', 'home', 'open', 'locked') THEN 1
                  WHEN state IN ('off', 'not_home', 'closed', 'unlocked') THEN 0 END
END
"""

# known_tw weighs 1 while the entity has a value and 0 while it doesn't, so that
# integral(value_tw) / integral(known_tw) averages over the known time only.
# Rows without a value are needed for that: they end the previous value.
# materialized_only = false: the hours not refreshed yet are computed when queried.
# Without them, the last refreshed value would be carried over real changes.
TW_CREATE_SQL = (
    f"""
CREATE MATERIALIZED VIEW ha_states_hourly_tw
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket('1 hour', time) AS bucket,
       entity_id,
       time_weight('LOCF', time, COALESCE(({_TW_VALUE})::float8, 0)) AS value_tw,
       time_weight('LOCF', time,
                   CASE WHEN ({_TW_VALUE}) IS NULL THEN 0 ELSE 1 END::float8) AS known_tw
FROM ha_states
GROUP BY 1, 2
WITH NO DATA
""",
    # Same chunks as ha_states_hourly. The default is 10 raw chunks: 70 days.
    "SELECT set_chunk_time_interval('ha_states_hourly_tw', INTERVAL '10 days')",
    # Same policies as ha_states_hourly. Retention follows the option (policies.py).
    """
SELECT add_continuous_aggregate_policy('ha_states_hourly_tw',
    start_offset      => INTERVAL '3 days',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour')
""",
    "ALTER MATERIALIZED VIEW ha_states_hourly_tw SET (timescaledb.compress)",
    "SELECT add_compression_policy('ha_states_hourly_tw', INTERVAL '30 days')",
)

# Time-weighted average per bucket of the CURRENT entity p_entity_id, across renames.
#
# total(t) is the integral of the value from the first event to t. Each hourly
# summary holds the integral between its first and last event; between summaries the
# last value holds. A bucket's average is the difference of total() at its ends.
# Buckets start on a whole hour, so no boundary falls inside a summary.
TW_FUNCTION_SQL = """
CREATE OR REPLACE FUNCTION ha_time_weighted(
    p_entity_id TEXT,
    p_from      TIMESTAMPTZ,
    p_to        TIMESTAMPTZ DEFAULT NOW(),
    p_bucket    INTERVAL    DEFAULT INTERVAL '1 hour'
)
RETURNS TABLE (bucket TIMESTAMPTZ, avg_value DOUBLE PRECISION, known_fraction DOUBLE PRECISION)
LANGUAGE plpgsql STABLE AS $$
#variable_conflict use_column
DECLARE
    v_from    TIMESTAMPTZ := time_bucket(INTERVAL '1 hour', p_from);
    v_until   TIMESTAMPTZ;
    v_removed TIMESTAMPTZ;
BEGIN
    IF p_bucket < INTERVAL '1 hour' OR EXTRACT(EPOCH FROM p_bucket) % 3600 <> 0 THEN
        RAISE EXCEPTION 'p_bucket must be a whole number of hours, not %', p_bucket
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_until := LEAST(
        time_bucket(INTERVAL '1 hour', p_to + INTERVAL '1 hour' - INTERVAL '1 microsecond'),
        NOW());
    -- The last value of a removed entity ends there, unless it has states since.
    SELECT m.removed_at INTO v_removed FROM ha_entity_metadata m WHERE m.entity_id = p_entity_id;
    IF v_removed < v_until AND NOT EXISTS (
        SELECT 1 FROM ha_states_hourly_tw t
        WHERE t.entity_id = p_entity_id AND t.bucket > v_removed
    ) THEN
        v_until := v_removed;
    END IF;
    IF v_until <= v_from THEN
        RETURN;
    END IF;

    RETURN QUERY
    WITH hist AS MATERIALIZED (
        SELECT h.entity_id, h.valid_from - INTERVAL '1 hour' AS after_bucket, h.valid_to
        FROM ha_entity_id_history(p_entity_id) h
    ),
    summaries AS (
        SELECT t.value_tw, t.known_tw
        FROM hist h
        JOIN ha_states_hourly_tw t
          ON t.entity_id = h.entity_id AND t.bucket > h.after_bucket AND t.bucket < h.valid_to
        WHERE t.bucket >= v_from AND t.bucket < v_until
        UNION ALL
        -- The value at v_from: the last one set before it.
        (SELECT p.value_tw, p.known_tw
         FROM hist h
         CROSS JOIN LATERAL (
             SELECT t.value_tw, t.known_tw
             FROM ha_states_hourly_tw t
             WHERE t.entity_id = h.entity_id AND t.bucket < v_from
               AND t.bucket > h.after_bucket AND t.bucket < h.valid_to
             ORDER BY t.bucket DESC LIMIT 1
         ) p
         ORDER BY last_time(p.value_tw) DESC LIMIT 1)
    ),
    parts AS (
        SELECT first_time(value_tw) AS t0, last_time(value_tw) AS t1,
               last_val(value_tw) AS value, last_val(known_tw) AS known,
               COALESCE(integral(value_tw, 'second'), 0) AS value_int,
               COALESCE(integral(known_tw, 'second'), 0) AS known_int
        FROM summaries
    ),
    gaps AS (
        SELECT p.*,
               LAG(value) OVER w AS prev_value, LAG(known) OVER w AS prev_known,
               GREATEST(EXTRACT(EPOCH FROM t0 - LAG(t1) OVER w), 0)::float8 AS gap
        FROM parts p WINDOW w AS (ORDER BY t1)
    ),
    totals AS (
        SELECT t1, value, known,
               SUM(value_int + COALESCE(prev_value * gap, 0)) OVER (ORDER BY t1) AS value_total,
               SUM(known_int + COALESCE(prev_known * gap, 0)) OVER (ORDER BY t1) AS known_total
        FROM gaps
    ),
    bounds AS (
        SELECT b AS ts FROM generate_series(v_from, v_until, p_bucket) b WHERE b < v_until
        UNION ALL SELECT v_until
    ),
    -- Give every bound the summary before it: they share the same grp.
    marked AS (
        SELECT u.*, COUNT(t1) OVER (ORDER BY ts, is_bound) AS grp
        FROM (
            SELECT t1 AS ts, FALSE AS is_bound, t1, value, known, value_total, known_total
            FROM totals
            UNION ALL
            SELECT ts, TRUE, NULL, NULL, NULL, NULL, NULL FROM bounds
        ) u
    ),
    carried AS (
        SELECT ts, is_bound,
               EXTRACT(EPOCH FROM ts - MAX(t1) OVER g)::float8 AS since,
               MAX(value) OVER g AS value, MAX(known) OVER g AS known,
               MAX(value_total) OVER g AS value_total, MAX(known_total) OVER g AS known_total
        FROM marked WINDOW g AS (PARTITION BY grp)
    ),
    at_bounds AS (
        SELECT ts, LEAD(ts) OVER w AS next_ts,
               LEAD(total_v) OVER w - total_v AS value_sum,
               LEAD(total_k) OVER w - total_k AS known_sum
        FROM (
            SELECT ts, COALESCE(value_total + value * since, 0) AS total_v,
                   COALESCE(known_total + known * since, 0) AS total_k
            FROM carried WHERE is_bound
        ) c WINDOW w AS (ORDER BY ts)
    )
    SELECT ts,
           -- Under a millisecond is rounding, not data.
           CASE WHEN known_sum >= 0.001 THEN value_sum / known_sum END,
           LEAST(GREATEST(known_sum / EXTRACT(EPOCH FROM next_ts - ts)::float8, 0), 1)
    FROM at_bounds
    WHERE next_ts IS NOT NULL
    ORDER BY ts;
END;
$$
"""

# (Re)start adding the raw data already there to the aggregate (housekeeping.py).
TW_START_FILL_SQL = """
INSERT INTO ha_backfill_progress (task, phase) VALUES ($1, 'refresh')
ON CONFLICT (task) DO UPDATE
SET phase = 'refresh', refresh_done_until = NULL, started_at = NOW(), completed_at = NULL
"""

RAW_START_SQL = """
SELECT min(range_start) FROM timescaledb_information.chunks
WHERE hypertable_schema = current_schema() AND hypertable_name = 'ha_states'
"""

# ── Legacy backfill (WP5, db/backfill.py) ───────────────────────────────────

BACKFILL_TASK = "legacy_states_v2"

# Session-level advisory lock: one backfill at a time, even across HA instances.
# It is freed when the backfill closes its connection.
BACKFILL_TRY_LOCK_SQL = "SELECT pg_try_advisory_lock(hashtext('ha_backfill'))"

BACKFILL_UNLOCK_SQL = "SELECT pg_advisory_unlock(hashtext('ha_backfill'))"

BACKFILL_READ_PROGRESS_SQL = """
SELECT phase, lower_bound, upper_bound, copy_done_from, refresh_done_until,
       rows_copied, completed_at
FROM ha_backfill_progress WHERE task = $1
"""

LEGACY_TABLE_EXISTS_SQL = "SELECT to_regclass('ha_states_legacy') IS NOT NULL"

LEGACY_BOUNDS_SQL = "SELECT min(time) AS lo, max(time) AS hi FROM ha_states_legacy"

BACKFILL_SET_BOUNDS_SQL = """
UPDATE ha_backfill_progress
SET lower_bound = $2,
    upper_bound = $3::timestamptz + INTERVAL '1 microsecond',
    copy_done_from = $3::timestamptz + INTERVAL '1 microsecond'
WHERE task = $1
"""

BACKFILL_SET_COPIED_SQL = """
UPDATE ha_backfill_progress
SET copy_done_from = $2, rows_copied = rows_copied + $3
WHERE task = $1
"""

BACKFILL_START_REFRESH_SQL = """
UPDATE ha_backfill_progress
SET phase = 'refresh', refresh_done_until = $2
WHERE task = $1
"""

BACKFILL_SET_REFRESHED_SQL = (
    "UPDATE ha_backfill_progress SET refresh_done_until = $2 WHERE task = $1"
)

# Whether the legacy table has rows in [$1, $2).
LEGACY_HAS_ROWS_SQL = """
SELECT EXISTS (SELECT 1 FROM ha_states_legacy
               WHERE time >= $1::timestamptz AND time < $2::timestamptz)
"""

# ha_states chunks that overlap [$1, $2), newest first.
RAW_CHUNK_RANGES_SQL = """
SELECT range_start, range_end FROM timescaledb_information.chunks
WHERE hypertable_schema = current_schema() AND hypertable_name = 'ha_states'
  AND range_end > $1::timestamptz AND range_start < $2::timestamptz
ORDER BY range_start DESC
"""

# Go back to copying, from $2 down.
BACKFILL_REOPEN_SQL = """
UPDATE ha_backfill_progress
SET phase = 'copy', copy_done_from = $2, completed_at = NULL
WHERE task = $1
"""

# Whether refreshing the day $1 would lose data: the aggregates count more rows than
# ha_states still has, since the retention policy has dropped some of them.
DAY_HAS_DROPPED_ROWS_SQL = """
WITH raw AS (
    SELECT time_bucket('1 hour', time) AS bucket, entity_id,
           COUNT(*) FILTER (WHERE state_numeric IS NOT NULL) AS samples,
           COUNT(*) FILTER (WHERE is_state_change IS NOT FALSE) AS changes
    FROM ha_states
    WHERE time >= $1::timestamptz AND time < $1::timestamptz + INTERVAL '24 hours'
    GROUP BY 1, 2
),
raw_day AS (
    SELECT entity_id, SUM(samples) AS samples, SUM(changes) AS changes FROM raw GROUP BY 1
)
SELECT EXISTS (
    SELECT 1 FROM ha_states_hourly a LEFT JOIN raw r USING (bucket, entity_id)
    WHERE a.bucket >= $1::timestamptz AND a.bucket < $1::timestamptz + INTERVAL '24 hours'
      AND a.sample_count > COALESCE(r.samples, 0)
) OR EXISTS (
    SELECT 1
    FROM (SELECT bucket, entity_id, SUM(state_change_count) AS changes
          FROM ha_state_changes_hourly
          WHERE bucket >= $1::timestamptz AND bucket < $1::timestamptz + INTERVAL '24 hours'
          GROUP BY 1, 2) a
    LEFT JOIN raw r USING (bucket, entity_id)
    WHERE a.changes > COALESCE(r.changes, 0)
) OR EXISTS (
    SELECT 1 FROM ha_states_daily a LEFT JOIN raw_day r USING (entity_id)
    WHERE a.bucket = $1::timestamptz AND a.sample_count > COALESCE(r.samples, 0)
) OR EXISTS (
    SELECT 1
    FROM (SELECT entity_id, SUM(state_change_count) AS changes
          FROM ha_state_changes_daily WHERE bucket = $1::timestamptz GROUP BY 1) a
    LEFT JOIN raw_day r USING (entity_id)
    WHERE a.changes > COALESCE(r.changes, 0)
)
"""

BACKFILL_SET_DONE_SQL = """
UPDATE ha_backfill_progress
SET phase = 'done', completed_at = NOW()
WHERE task = $1
"""

# Copy one window [$1, $2) of legacy rows. The 1-day lookback gives the first
# row of each entity in the window a predecessor for is_state_change. The
# attribute hash matches WRITE_STATES_SQL (legacy attributes are JSONB already,
# so attributes::text is the canonical jsonb text). The command tag of the outer
# INSERT counts the rows copied; legacy duplicates of (entity_id, time) and rows
# already written live are skipped by ON CONFLICT.
BACKFILL_COPY_WINDOW_SQL = """
WITH src AS (
    SELECT time, entity_id, state, state_numeric, attributes, context_id,
           state IS DISTINCT FROM LAG(state) OVER (PARTITION BY entity_id ORDER BY time)
               AS is_change
    FROM ha_states_legacy
    WHERE time >= $1::timestamptz - INTERVAL '1 day' AND time < $2::timestamptz
),
win AS (
    SELECT *, CASE WHEN attributes IS NULL THEN NULL ELSE md5(attributes::text)::uuid END
              AS attributes_id
    FROM src WHERE time >= $1::timestamptz
),
ins_attrs AS (
    INSERT INTO ha_state_attributes (attributes_id, attributes, first_seen, last_used)
    SELECT DISTINCT ON (attributes_id) attributes_id, attributes,
           min(time) OVER (PARTITION BY attributes_id),
           (max(time) OVER (PARTITION BY attributes_id))::date
    FROM win WHERE attributes_id IS NOT NULL
    ON CONFLICT (attributes_id) DO UPDATE
        SET last_used = GREATEST(ha_state_attributes.last_used, EXCLUDED.last_used)
        WHERE ha_state_attributes.last_used < EXCLUDED.last_used
)
INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes_id, context_id,
                       is_state_change, origin)
SELECT time, entity_id, state, state_numeric, attributes_id, context_id, is_change, 'backfill'
FROM win
-- Of legacy duplicates, the row inserted first wins: make it the one that
-- carries the state change (LAG marks the second one of a pair unchanged).
ORDER BY entity_id, time, is_change DESC
ON CONFLICT (entity_id, time) DO NOTHING
"""

# Uncompressed ha_states chunks that are completely copied (they start at or
# after the copied window's start; the copy runs newest to oldest) and old
# enough for the compression policy ($2 = now - compression_after_days).
# Selected by range rather than show_chunks(newer_than, older_than) so a chunk
# that straddles a window boundary is still compressed, once both sides are in.
BACKFILL_CHUNKS_TO_COMPRESS_SQL = """
SELECT format('%I.%I', chunk_schema, chunk_name) AS chunk
FROM timescaledb_information.chunks
WHERE hypertable_schema = current_schema() AND hypertable_name = 'ha_states'
  AND NOT is_compressed
  AND range_start >= $1::timestamptz AND range_end <= $2::timestamptz
ORDER BY range_start
"""

COMPRESS_CHUNK_SQL = "SELECT compress_chunk($1::regclass, if_not_compressed => TRUE)"

# ── Lifecycle events (WP6, V009) and entity renames (WP7, V010) ─────────────

INSERT_LIFECYCLE_SQL = """
INSERT INTO ha_lifecycle (time, event, ha_version, detail)
SELECT t, e, v, d::jsonb
FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[]) AS u(t, e, v, d)
ON CONFLICT (time, event) DO NOTHING
"""

# Bus events (WP9, V011). The id was set when the event was captured.
INSERT_EVENTS_SQL = """
INSERT INTO ha_events (time, event_type, event_id, data, context_id, context_user_id,
                       context_parent_id, origin)
SELECT t, e, i::uuid, d::jsonb, c, u, p, o
FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[],
            $7::text[], $8::text[]) AS x(t, e, i, d, c, u, p, o)
ON CONFLICT (event_type, time, event_id) DO NOTHING
"""

# Runs of this config entry ($2), other than this one ($1), that recorded no stop
# marker and haven't been reported yet, oldest first, with their last marker. Runs
# are matched by id, not by time: the clock can be behind at boot. A run without a
# disk spool is skipped, since its stop markers are lost if the database is down
# when it stops.
UNCLEAN_RUNS_SQL = """
SELECT s.detail->>'run' AS run, l.time AS last_time, l.event AS last_event,
       (SELECT min(n.time) FROM ha_lifecycle n
        WHERE n.event = 'exporter_start' AND n.time > l.time
          AND n.detail->>'instance' = $2) AS next_start
FROM ha_lifecycle s
CROSS JOIN LATERAL (
    SELECT time, event FROM ha_lifecycle m
    WHERE m.detail->>'run' = s.detail->>'run'
    ORDER BY time DESC LIMIT 1
) l
WHERE s.event = 'exporter_start'
  AND s.detail->>'run' <> $1
  AND s.detail->>'instance' = $2
  AND s.detail->>'spool' = 'true'
  AND NOT EXISTS (
      SELECT 1 FROM ha_lifecycle e
      WHERE e.event IN ('ha_stop', 'exporter_stop') AND e.detail->>'run' = s.detail->>'run')
  AND NOT EXISTS (
      SELECT 1 FROM ha_lifecycle u
      WHERE u.event IN ('unclean_shutdown', 'shutdown_unknown')
        AND u.detail->>'crashed_run' = s.detail->>'run')
ORDER BY s.time
"""

# Last state a crashed run captured, between its last marker and the next start.
# Snapshot rows are skipped: the next run's snapshot can hold states set shortly
# before its exporter_start.
LAST_STATE_BETWEEN_SQL = (
    "SELECT max(time) FROM ha_states WHERE time > $1 AND time < $2 AND origin <> 'snapshot'"
)

# Start of the raw data, if the aggregates go back further than it does: what's
# before it was dropped by the retention policy, so those buckets must not be
# refreshed. Rounded up to a whole day. NULL if nothing was dropped.
RAW_DROPPED_BEFORE_SQL = """
SELECT CASE WHEN a.first_bucket < COALESCE(r.first_chunk, NOW())
            THEN time_bucket('1 day', COALESCE(r.first_chunk, NOW())
                             + INTERVAL '1 day' - INTERVAL '1 microsecond') END
FROM (SELECT min(range_start) AS first_chunk
      FROM timescaledb_information.chunks
      WHERE hypertable_schema = current_schema() AND hypertable_name = 'ha_states') r,
     (SELECT LEAST((SELECT min(bucket) FROM ha_states_5min),
                   (SELECT min(bucket) FROM ha_states_hourly),
                   (SELECT min(bucket) FROM ha_states_daily),
                   (SELECT min(bucket) FROM ha_state_changes_hourly),
                   (SELECT min(bucket) FROM ha_state_changes_daily)) AS first_bucket) a
"""

# Oldest of these snapshot rows ($1 entity_ids, $2 times) that isn't in the
# aggregates yet. The state change aggregates are refreshed last and count every
# snapshot row, so they tell whether the whole refresh was done.
SNAPSHOT_NOT_AGGREGATED_SQL = """
SELECT min(s.time)
FROM unnest($1::text[], $2::timestamptz[]) AS i(entity_id, time)
JOIN ha_states s ON s.entity_id = i.entity_id AND s.time = i.time
WHERE s.origin = 'snapshot'
  AND (NOT EXISTS (
          SELECT 1 FROM ha_state_changes_hourly h
          WHERE h.entity_id = s.entity_id AND h.bucket = time_bucket('1 hour', s.time)
            AND h.state IS NOT DISTINCT FROM s.state)
       OR NOT EXISTS (
          SELECT 1 FROM ha_state_changes_daily d
          WHERE d.entity_id = s.entity_id AND d.bucket = time_bucket('1 day', s.time)
            AND d.state IS NOT DISTINCT FROM s.state))
"""

# Insert the renames and bring ha_entity_metadata.renamed_to in line with them, in
# one atomic statement. Only rows actually inserted update the metadata, so a
# batch or spool segment written twice changes nothing the second time. For each
# entity_id the latest rename wins: away from it sets renamed_to, onto it clears
# it (a -> b -> a). An id that already belongs to another registry entry (reused
# while the rename was waiting to be written) is left alone.
INSERT_RENAMES_SQL = """
WITH ins AS (
    INSERT INTO ha_entity_renames
        (time, old_entity_id, new_entity_id, unique_id, platform, source)
    SELECT * FROM unnest($1::timestamptz[], $2::text[], $3::text[],
                         $4::text[], $5::text[], $6::text[])
    ON CONFLICT (time, old_entity_id, new_entity_id) DO NOTHING
    RETURNING time, old_entity_id, new_entity_id, unique_id, platform
),
latest AS (
    SELECT DISTINCT ON (entity_id) entity_id, time, renamed_to, unique_id, platform
    FROM (
        SELECT old_entity_id AS entity_id, time, new_entity_id AS renamed_to, unique_id, platform
        FROM ins
        UNION ALL
        SELECT new_entity_id, time, NULL, unique_id, platform FROM ins
    ) AS touched
    ORDER BY entity_id, time DESC, renamed_to NULLS FIRST
)
UPDATE ha_entity_metadata AS m
SET renamed_to = l.renamed_to
FROM latest AS l
WHERE m.entity_id = l.entity_id
  AND m.renamed_to IS DISTINCT FROM l.renamed_to
  AND (l.renamed_to IS NULL OR m.unique_id IS NULL OR l.unique_id IS NULL
       OR (m.platform, m.unique_id) IS NOT DISTINCT FROM (l.platform, l.unique_id))
  AND NOT EXISTS (
      SELECT 1 FROM ha_entity_renames AS r
      WHERE (r.old_entity_id = m.entity_id OR r.new_entity_id = m.entity_id)
        AND r.time > l.time
  )
"""

# The offline rename diff can record a rename that was still in a spool nobody could
# read. If that one is written after all, it replaces the diff's, whose time is only
# approximate. $1-$5: time, old id, new id, unique id and platform of the event renames.
DELETE_DUPLICATE_DIFF_RENAMES_SQL = """
DELETE FROM ha_entity_renames AS d
USING unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[], $5::text[])
      AS e(time, old, new, unique_id, platform)
WHERE d.source = 'registry_diff' AND d.time > e.time
  AND (d.old_entity_id, d.new_entity_id, d.unique_id, d.platform)
      = (e.old, e.new, e.unique_id, e.platform)
  AND NOT EXISTS (
      SELECT 1 FROM ha_entity_renames AS r
      WHERE (r.unique_id, r.platform) = (e.unique_id, e.platform)
        AND r.time > e.time AND r.time < d.time
  )
"""

# ── Entity registry sync (WP7, registry.py) ─────────────────────────────────

# The entity_id each registry entry had when the previous run ended. The renames of
# this run ($1-$3: time, old id, new id) don't count, even if already written.
#
# The stored row of an entity says where it was, unless the rename log says it was
# renamed away from there: after a rename, the new id's row gets its unique_id only
# with the next sync, and may hold that of the id's previous owner until then. In
# that case the entity's last rename counts: the one to an id it wasn't renamed away
# from again, or else the latest. The times alone can mislead if the clock was wrong.
SELECT_REGISTRY_IDS_SQL = """
WITH earlier AS (
    SELECT r.id, r.time, r.old_entity_id, r.new_entity_id, r.platform, r.unique_id,
           split_part(r.new_entity_id, '.', 1) AS domain
    FROM ha_entity_renames AS r
    WHERE NOT EXISTS (
        SELECT 1 FROM unnest($1::timestamptz[], $2::text[], $3::text[]) AS own(time, old, new)
        WHERE own.time = r.time AND own.old = r.old_entity_id AND own.new = r.new_entity_id
    )
),
latest AS (
    SELECT DISTINCT ON (r.domain, r.platform, r.unique_id)
           r.new_entity_id AS entity_id, r.domain, r.platform, r.unique_id
    FROM earlier AS r
    LEFT JOIN (
        SELECT platform, unique_id, old_entity_id, count(*) AS n
        FROM earlier GROUP BY platform, unique_id, old_entity_id
    ) AS away ON (away.platform, away.unique_id, away.old_entity_id)
                 = (r.platform, r.unique_id, r.new_entity_id)
    WHERE r.unique_id IS NOT NULL
    ORDER BY r.domain, r.platform, r.unique_id,
             count(*) OVER (PARTITION BY r.platform, r.unique_id, r.new_entity_id)
                 > COALESCE(away.n, 0) DESC,
             r.time DESC, r.id DESC
),
stored AS (
    SELECT m.entity_id, m.domain, m.platform, m.unique_id
    FROM ha_entity_metadata AS m
    WHERE m.unique_id IS NOT NULL AND m.removed_at IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM earlier AS r
          JOIN latest AS l USING (domain, platform, unique_id)
          WHERE r.old_entity_id = m.entity_id AND l.entity_id <> m.entity_id
            AND (r.platform, r.unique_id) = (m.platform, m.unique_id)
      )
      AND NOT EXISTS (
          SELECT 1 FROM earlier AS r
          WHERE r.old_entity_id = m.entity_id AND r.new_entity_id = m.renamed_to
            AND r.unique_id IS NULL
      )
)
SELECT entity_id, platform, unique_id FROM stored
UNION ALL
SELECT l.entity_id, l.platform, l.unique_id
FROM latest AS l
WHERE NOT EXISTS (
        SELECT 1 FROM stored AS s
        WHERE (s.domain, s.platform, s.unique_id) = (l.domain, l.platform, l.unique_id)
    )
  AND NOT EXISTS (
        SELECT 1 FROM ha_entity_metadata AS m
        WHERE m.entity_id = l.entity_id AND m.unique_id = l.unique_id
          AND m.removed_at IS NOT NULL
    )
"""

# The last marker of the runs before $1, and the last rename not in $2-$4 (the
# renames of this run, as above).
LAST_RUN_END_SQL = """
SELECT (SELECT max(time) FROM ha_lifecycle WHERE time < $1) AS last_event,
       (SELECT max(r.time) FROM ha_entity_renames AS r
        WHERE NOT EXISTS (
            SELECT 1 FROM unnest($2::timestamptz[], $3::text[], $4::text[]) AS own(time, old, new)
            WHERE own.time = r.time AND own.old = r.old_entity_id AND own.new = r.new_entity_id
        )) AS last_rename
"""

# Only the registry columns: the state-derived ones belong to UPSERT_METADATA_SQL.
# Every row sent is in the registry now, so renamed_to and removed_at are cleared
# (EXCLUDED has them NULL). Labels arrive as JSON text because unnest() flattens
# nested arrays. Unchanged rows aren't rewritten.
UPSERT_REGISTRY_METADATA_SQL = """
INSERT INTO ha_entity_metadata AS m
    (entity_id, domain, unique_id, platform, device_id, area_id, area_name, labels)
SELECT t.entity_id, t.domain, t.unique_id, t.platform, t.device_id, t.area_id, t.area_name,
       ARRAY(SELECT jsonb_array_elements_text(t.labels_json::jsonb))
FROM unnest($1::text[], $2::text[], $3::text[], $4::text[],
            $5::text[], $6::text[], $7::text[], $8::text[])
     AS t(entity_id, domain, unique_id, platform, device_id, area_id, area_name, labels_json)
ON CONFLICT (entity_id) DO UPDATE SET
    unique_id  = EXCLUDED.unique_id,
    platform   = EXCLUDED.platform,
    device_id  = EXCLUDED.device_id,
    area_id    = EXCLUDED.area_id,
    area_name  = EXCLUDED.area_name,
    labels     = EXCLUDED.labels,
    renamed_to = EXCLUDED.renamed_to,
    removed_at = EXCLUDED.removed_at
WHERE (m.unique_id, m.platform, m.device_id, m.area_id, m.area_name, m.labels,
       m.renamed_to, m.removed_at)
      IS DISTINCT FROM
      (EXCLUDED.unique_id, EXCLUDED.platform, EXCLUDED.device_id, EXCLUDED.area_id,
       EXCLUDED.area_name, EXCLUDED.labels, EXCLUDED.renamed_to, EXCLUDED.removed_at)
"""

MARK_REMOVED_SQL = """
UPDATE ha_entity_metadata AS m
SET removed_at = t.removed_at
FROM unnest($1::text[], $2::timestamptz[]) AS t(entity_id, removed_at)
WHERE m.entity_id = t.entity_id
"""

# Removals nobody saw: rows whose registry entry is gone. $1-$3: domain, platform and
# unique id of every entry. Not matched by entity_id, since a rename may still be on
# its way to the database.
MARK_MISSING_REMOVED_SQL = """
UPDATE ha_entity_metadata AS m
SET removed_at = $4::timestamptz
WHERE m.unique_id IS NOT NULL AND m.renamed_to IS NULL AND m.removed_at IS NULL
  AND NOT EXISTS (
      SELECT 1 FROM unnest($1::text[], $2::text[], $3::text[]) AS t(domain, platform, unique_id)
      WHERE t.domain = m.domain AND t.platform = m.platform AND t.unique_id = m.unique_id
  )
"""

# Set renamed_to where it's missing: a sync can clear it if its rows were built just
# before the rename, and a rename can be written before the old id has a row.
# $1: the entity_ids in use now. $2 and $3: entity_id and previous unique id of the
# entries that had another one, since both can change at once.
RESTORE_RENAMED_TO_SQL = """
UPDATE ha_entity_metadata AS m
SET renamed_to = l.renamed_to
FROM (
    SELECT DISTINCT ON (entity_id) entity_id, renamed_to, platform, unique_id
    FROM (
        SELECT old_entity_id AS entity_id, time, new_entity_id AS renamed_to, platform, unique_id
        FROM ha_entity_renames
        UNION ALL
        SELECT new_entity_id, time, NULL, platform, unique_id FROM ha_entity_renames
    ) AS touched
    ORDER BY entity_id, time DESC, renamed_to NULLS FIRST
) AS l
WHERE m.entity_id = l.entity_id AND l.renamed_to IS NOT NULL
  AND m.renamed_to IS NULL AND m.removed_at IS NULL
  AND (m.unique_id IS NULL OR l.unique_id IS NULL
       OR (m.platform, m.unique_id) IS NOT DISTINCT FROM (l.platform, l.unique_id)
       OR (l.renamed_to, m.unique_id) IN (SELECT * FROM unnest($2::text[], $3::text[])))
  AND m.entity_id <> ALL($1::text[])
"""

# An entity without a registry entry took over the id ($1) of one that had one.
CLEAR_REGISTRY_METADATA_SQL = """
UPDATE ha_entity_metadata
SET unique_id = NULL, platform = NULL, device_id = NULL, area_id = NULL,
    area_name = NULL, labels = NULL, renamed_to = NULL, removed_at = NULL
WHERE entity_id = ANY($1::text[])
  AND num_nonnulls(unique_id, platform, device_id, area_id, area_name, labels,
                   renamed_to, removed_at) > 0
"""

# ── Legacy objects (WP5: drop_legacy_data service, and fresh installs) ──────

# Legacy continuous aggregates, top-down (each before the one it's built on).
LEGACY_CAGGS = (
    "ha_state_changes_daily_legacy",
    "ha_state_changes_hourly_legacy",
    "ha_states_daily_legacy",
    "ha_states_hourly_legacy",
    "ha_states_5min_legacy",
)

REGCLASS_EXISTS_SQL = "SELECT to_regclass($1) IS NOT NULL"

# Bucket width of each legacy continuous aggregate (V005).
LEGACY_CAGG_BUCKET_WIDTHS = {
    "ha_state_changes_daily_legacy": timedelta(days=1),
    "ha_state_changes_hourly_legacy": timedelta(hours=1),
    "ha_states_daily_legacy": timedelta(days=1),
    "ha_states_hourly_legacy": timedelta(hours=1),
    "ha_states_5min_legacy": timedelta(minutes=5),
}

# Does the aggregate hold buckets that end before the bucket containing $1 (the
# oldest copied time) starts? Those cover only time that wasn't copied. The
# bucket containing $1 is rebuilt from the copied rows. Format with a name from
# LEGACY_CAGGS (identifiers can't be parameters); $2 is its bucket width.
LEGACY_CAGG_HAS_BUCKETS_BEFORE_SQL = (
    "SELECT EXISTS (SELECT 1 FROM {cagg} WHERE bucket < time_bucket($2::interval, $1::timestamptz))"
)
DROP_LEGACY_CAGG_SQL = "DROP MATERIALIZED VIEW IF EXISTS {cagg} CASCADE"
# CASCADE also drops the legacy continuous aggregates that are still there.
DROP_LEGACY_TABLE_SQL = "DROP TABLE IF EXISTS ha_states_legacy CASCADE"

# ── Housekeeping (WP5, db/housekeeping.py) ──────────────────────────────────

# Orphan attributes: not used by any row inside the raw retention (plus
# GC_SLACK_DAYS).
GC_ATTRIBUTES_BATCH_SQL = """
DELETE FROM ha_state_attributes
WHERE ctid IN (
    SELECT ctid FROM ha_state_attributes
    WHERE last_used < CURRENT_DATE - $1::int
    LIMIT $2
)
"""

PRUNE_DEAD_LETTER_SQL = (
    "DELETE FROM ha_dead_letter WHERE logged_at < NOW() - make_interval(days => $1)"
)

# ── Diagnostics (WP8, diagnostics.py) ───────────────────────────────────────

DIAG_SCHEMA_VERSION_SQL = "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"
DIAG_DATABASE_SIZE_SQL = "SELECT pg_database_size(current_database())"
DIAG_TRACKED_ENTITIES_SQL = "SELECT COUNT(*) FROM ha_entity_metadata WHERE last_seen IS NOT NULL"
DIAG_DEAD_LETTERS_SQL = "SELECT COUNT(*) FROM ha_dead_letter"
DIAG_RENAMES_SQL = "SELECT COUNT(*) FROM ha_entity_renames"
DIAG_HYPERTABLES_SQL = """
SELECT hypertable_name, num_chunks, compression_enabled
FROM timescaledb_information.hypertables
WHERE hypertable_schema = 'public'
ORDER BY hypertable_name
"""
DIAG_COMPRESSION_SQL = """
SELECT h.hypertable_name,
       s.number_compressed_chunks AS compressed_chunks,
       s.before_compression_total_bytes AS before_bytes,
       s.after_compression_total_bytes AS after_bytes
FROM timescaledb_information.hypertables h
CROSS JOIN LATERAL hypertable_compression_stats(
    format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass) s
WHERE h.hypertable_schema = 'public' AND h.compression_enabled
ORDER BY h.hypertable_name
"""
DIAG_LIFECYCLE_SQL = """
SELECT time, event, ha_version, detail
FROM ha_lifecycle
ORDER BY time DESC
LIMIT 5
"""
