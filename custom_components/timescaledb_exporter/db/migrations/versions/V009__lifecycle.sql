-- Home Assistant and exporter lifecycle markers (see docs/IMPROVEMENT_PLAN.md, WP6).
--
-- A plain table, not a hypertable: it gets a handful of rows per restart.

CREATE TABLE ha_lifecycle (
    time        TIMESTAMPTZ NOT NULL,
    event       TEXT        NOT NULL,  -- const.py: LifecycleEventType
    ha_version  TEXT,
    detail      JSONB,
    CONSTRAINT ha_lifecycle_time_event_key UNIQUE (time, event)
);
CREATE INDEX ix_ha_lifecycle_time ON ha_lifecycle (time DESC);
