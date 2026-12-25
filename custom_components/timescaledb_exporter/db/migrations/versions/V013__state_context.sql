-- What caused each state change (see docs/RELEASE_PLAN.md, R3). Both are NULL for
-- changes a device reports by itself, and for rows written before this migration.

ALTER TABLE ha_states
    ADD COLUMN context_user_id   TEXT,   -- the Home Assistant user who made the change
    ADD COLUMN context_parent_id TEXT;   -- the context that caused this one (e.g. of an automation's trigger)

CREATE OR REPLACE VIEW ha_states_with_attributes AS
SELECT s.time, s.entity_id, s.state, s.state_numeric, a.attributes, s.context_id,
       s.is_state_change, s.origin, s.context_user_id, s.context_parent_id
FROM ha_states s
LEFT JOIN ha_state_attributes a USING (attributes_id);
