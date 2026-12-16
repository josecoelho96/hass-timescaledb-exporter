"""SQL statements used by the exporter at runtime.

All runtime SQL lives here, not inline in Python logic. Schema changes belong in
``db/migrations/versions/``.
"""

from __future__ import annotations

# NOTE: WRITE_STATES_SQL and UPSERT_METADATA_SQL are the v0.1.x statements, moved
# here unchanged. WRITE_STATES_SQL still targets the v1 ``ha_states`` schema
# (``attributes`` JSONB column); after migration V008 it no longer matches the
# table. WP2 replaces both statements with the v2 write path.

WRITE_STATES_SQL = (
    "INSERT INTO ha_states "
    "(time, entity_id, state, state_numeric, attributes, "
    "context_id) "
    "VALUES ($1, $2, $3, $4, $5, $6)"
)

UPSERT_METADATA_SQL = """
INSERT INTO ha_entity_metadata
    (entity_id, domain, friendly_name, unit_of_measurement,
     device_class, is_numeric, first_seen, last_seen)
VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW())
ON CONFLICT (entity_id) DO UPDATE SET
    friendly_name = COALESCE(
        EXCLUDED.friendly_name,
        ha_entity_metadata.friendly_name
    ),
    unit_of_measurement = COALESCE(
        EXCLUDED.unit_of_measurement,
        ha_entity_metadata.unit_of_measurement
    ),
    device_class = COALESCE(
        EXCLUDED.device_class,
        ha_entity_metadata.device_class
    ),
    is_numeric = EXCLUDED.is_numeric,
    last_seen = NOW()
"""

# Poison-row sink (table created by V008; used by WP2).
INSERT_DEAD_LETTER_SQL = (
    "INSERT INTO ha_dead_letter (entity_id, event_time, payload, error) VALUES ($1, $2, $3, $4)"
)
