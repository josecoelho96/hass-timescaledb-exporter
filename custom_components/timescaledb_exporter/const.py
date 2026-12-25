"""Constants for the TimescaleDB Exporter integration."""

from enum import StrEnum

DOMAIN = "timescaledb_exporter"

# Config keys
CONF_DATABASE = "database"
CONF_SSL = "ssl"

# Option keys
CONF_BATCH_SIZE = "batch_size"
CONF_FLUSH_INTERVAL = "flush_interval"
CONF_INCLUDED_ENTITY_GLOBS = "included_entity_globs"
CONF_INCLUDED_DOMAINS = "included_domains"
CONF_EXCLUDED_ENTITY_GLOBS = "excluded_entity_globs"
CONF_EXCLUDED_DOMAINS = "excluded_domains"
CONF_EXCLUDED_LABELS = "excluded_labels"
CONF_COMPRESSION_AFTER_DAYS = "compression_after_days"
CONF_RETENTION_RAW_DAYS = "retention_raw_days"
CONF_RETENTION_HOURLY_DAYS = "retention_hourly_days"
CONF_RETENTION_DAILY_DAYS = "retention_daily_days"
CONF_CHUNK_INTERVAL_HOURS = "chunk_interval_hours"
CONF_SPOOL_MAX_MB = "spool_max_mb"
CONF_IGNORE_STARTUP_UNAVAILABLE = "ignore_startup_unavailable"
CONF_EXPORTED_EVENT_TYPES = "exported_event_types"
CONF_RETENTION_EVENTS_DAYS = "retention_events_days"

# Defaults
DEFAULT_PORT = 5432
DEFAULT_DATABASE = "homeassistant"
DEFAULT_BATCH_SIZE = 500  # rows per INSERT statement
DEFAULT_FLUSH_INTERVAL = 5
DEFAULT_COMPRESSION_AFTER_DAYS = 7
DEFAULT_RETENTION_RAW_DAYS = 365
DEFAULT_RETENTION_HOURLY_DAYS = 730
DEFAULT_RETENTION_DAILY_DAYS = 0  # 0 = keep forever
DEFAULT_RETENTION_EVENTS_DAYS = 365
DEFAULT_CHUNK_INTERVAL_HOURS = 24
DEFAULT_MAX_QUEUE_SIZE = 50000  # ~25 MB worst case for typical events (~0.5 KB each)
DEFAULT_SPOOL_MAX_MB = 512  # disk spool cap (WP4); 0 disables spooling
DEFAULT_IGNORE_STARTUP_UNAVAILABLE = False

# Option limits
MIN_BATCH_SIZE = 1
MAX_BATCH_SIZE = 5000
MIN_SPOOL_MAX_MB = 0
MAX_SPOOL_MAX_MB = 10240

# Repairs issue ids (WP5, WP8)
ISSUE_DB_UNREACHABLE = "db_unreachable"
ISSUE_SPOOL_NEAR_FULL = "spool_near_full"
ISSUE_LEGACY_DATA_READY_TO_DROP = "legacy_data_ready_to_drop"
ISSUE_BACKFILL_FAILED = "backfill_failed"

# Services (WP5)
SERVICE_DROP_LEGACY_DATA = "drop_legacy_data"
ATTR_INCLUDE_AGGREGATES = "include_aggregates"

# State values to ignore for numeric parsing
IGNORED_STATES = frozenset({"unavailable", "unknown", "none", ""})


class Origin(StrEnum):
    """Where a ha_states row came from (ha_states.origin, schema v2).

    The values are enforced by the ha_states_origin_check constraint (V008).
    """

    LIVE = "live"  # live state_changed event (including spool replay)
    SNAPSHOT = "snapshot"  # startup snapshot of current states (WP6)
    BACKFILL = "backfill"  # copied from ha_states_legacy (WP5)
    RECORDER_IMPORT = "recorder_import"  # reserved: import from the HA recorder (WP9)


class LifecycleEventType(StrEnum):
    """Lifecycle markers (ha_lifecycle.event, WP6)."""

    EXPORTER_START = "exporter_start"  # the integration was set up
    HA_STARTED = "ha_started"  # Home Assistant started (or was already running at setup)
    HA_STOP = "ha_stop"  # Home Assistant is stopping
    EXPORTER_STOP = "exporter_stop"  # the entry was unloaded, or the final write ran
    UNCLEAN_SHUTDOWN = "unclean_shutdown"  # the previous run didn't stop cleanly
    # An earlier run has no stop marker, but part of the spool couldn't be read.
    SHUTDOWN_UNKNOWN = "shutdown_unknown"
    DB_OUTAGE = "db_outage"  # the writer was DISCONNECTED for a while


class SupervisorState(StrEnum):
    """State of the connection supervisor (db/connection.py)."""

    CONNECTING = "connecting"  # creating the connection pool
    MIGRATING = "migrating"  # running migrations and applying policies
    READY = "ready"  # schema up to date, writer has the pool
    AUTH_FAILED = "auth_failed"  # credentials rejected; waiting for reauth


class WriterState(StrEnum):
    """Connection state of the writer (db/writer.py)."""

    STARTING = "starting"  # no pool yet (WP3's supervisor supplies it)
    CONNECTED = "connected"  # last write succeeded
    RETRYING = "retrying"  # writes failing, for less than 60 s
    DISCONNECTED = "disconnected"  # writes failing for 60 s or more


class ExporterStatus(StrEnum):
    """State of the status sensor, from the supervisor and writer states (WP8)."""

    STARTING = "starting"  # connecting for the first time
    MIGRATING = "migrating"  # running migrations and applying policies
    OK = "ok"
    RETRYING = "retrying"  # writes failing, for less than 60 s
    DISCONNECTED = "disconnected"  # connecting or writing has failed for 60 s or more
    AUTH_FAILED = "auth_failed"  # credentials rejected; waiting for reauth
    ERROR = "error"  # rows were dead-lettered since the last poll


class BackfillPhase(StrEnum):
    """Phase of the legacy backfill (ha_backfill_progress.phase, WP5)."""

    COPY = "copy"  # copying legacy rows, newest to oldest
    REFRESH = "refresh"  # refreshing the continuous aggregates over the copied period
    DONE = "done"
