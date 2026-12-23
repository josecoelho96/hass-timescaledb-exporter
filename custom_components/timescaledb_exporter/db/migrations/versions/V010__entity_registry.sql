-- Entity registry: renames and metadata enrichment (see docs/IMPROVEMENT_PLAN.md, WP7).
--
-- Renames are resolved at query time: entity_id values already in ha_states are
-- never rewritten. ha_entity_renames records every rename, and the functions
-- below follow them.

-- ── Renames ─────────────────────────────────────────────────────────────────

CREATE TABLE ha_entity_renames (
    id             BIGSERIAL   PRIMARY KEY,
    time           TIMESTAMPTZ NOT NULL,
    old_entity_id  TEXT        NOT NULL,
    new_entity_id  TEXT        NOT NULL,
    unique_id      TEXT,
    platform       TEXT,
    -- 'event': recorded when it happened. 'registry_diff': made while the exporter
    -- wasn't running and detected on the next connection, so time is approximate. 'manual': added by a user.
    source         TEXT        NOT NULL,
    CONSTRAINT ha_entity_renames_key UNIQUE (time, old_entity_id, new_entity_id)
);
CREATE INDEX ix_ha_entity_renames_new ON ha_entity_renames (new_entity_id, time DESC);
CREATE INDEX ix_ha_entity_renames_old ON ha_entity_renames (old_entity_id, time DESC);

-- ── Registry columns of the entity metadata ─────────────────────────────────

ALTER TABLE ha_entity_metadata
    ADD COLUMN unique_id   TEXT,
    ADD COLUMN platform    TEXT,
    ADD COLUMN device_id   TEXT,
    ADD COLUMN area_id     TEXT,          -- the entity's area, or else its device's
    ADD COLUMN area_name   TEXT,
    ADD COLUMN labels      TEXT[],
    ADD COLUMN renamed_to  TEXT,          -- set when this entity_id was renamed away
    ADD COLUMN removed_at  TIMESTAMPTZ;   -- set when removed from the registry
-- The registry sync also adds rows for entities that never had a state exported.
-- Theirs stay NULL until the first one.
ALTER TABLE ha_entity_metadata
    ALTER COLUMN first_seen DROP DEFAULT,
    ALTER COLUMN last_seen DROP DEFAULT;
-- No index on unique_id: the table is small, and a unique id can be too long for one.

-- ── Query-time resolution ───────────────────────────────────────────────────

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
