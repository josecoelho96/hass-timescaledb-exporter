-- Home Assistant bus events (see docs/IMPROVEMENT_PLAN.md, WP9).
--
-- Only the event types chosen in the options are written; by default none are.

CREATE TABLE ha_events (
    time               TIMESTAMPTZ NOT NULL,   -- when the event was fired
    event_type         TEXT        NOT NULL,
    -- Set by the exporter when it captures the event, so that writing it again (a
    -- retry, a spool replay) changes nothing. Events have no id of their own.
    event_id           UUID        NOT NULL,
    data               JSONB,                  -- secrets are redacted by key name
    context_id         TEXT,                   -- joins to ha_states.context_id
    context_user_id    TEXT,
    context_parent_id  TEXT,                   -- the context that caused this one
    origin             TEXT,                   -- 'LOCAL' or 'REMOTE'
    CONSTRAINT ha_events_key UNIQUE (event_type, time, event_id)
);
SELECT create_hypertable('ha_events', by_range('time', INTERVAL '7 days'));

ALTER TABLE ha_events SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'event_type',
    timescaledb.compress_orderby   = 'time DESC, event_id'
);
SELECT add_compression_policy('ha_events', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_retention_policy('ha_events', INTERVAL '365 days', if_not_exists => TRUE);
