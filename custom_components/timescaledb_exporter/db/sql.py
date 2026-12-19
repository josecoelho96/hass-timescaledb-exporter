"""SQL statements used by the exporter at runtime.

All runtime SQL lives here, not inline in Python logic. Schema changes belong in
``db/migrations/versions/``.
"""

from __future__ import annotations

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
        WHERE ha_state_attributes.last_used < EXCLUDED.last_used
)
INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes_id,
                       context_id, is_state_change, origin)
SELECT time, entity_id, state, state_numeric, attributes_id,
       context_id, is_state_change, origin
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
