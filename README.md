# Home Assistant TimescaleDB Exporter

[![CI](https://github.com/josecoelho96/hass-timescaledb-exporter/actions/workflows/ci.yml/badge.svg)](https://github.com/josecoelho96/hass-timescaledb-exporter/actions/workflows/ci.yml)
[![HACS](https://img.shields.io/badge/HACS-Custom-41BDF5.svg)](https://hacs.xyz/)

A Home Assistant custom integration that exports **all state changes** to [TimescaleDB](https://www.timescale.com/) for long-term storage, analytics, and visualization.

## Features

- **Real-time export** — Listens to all `EVENT_STATE_CHANGED` events and writes to TimescaleDB
- **Buffered batch writes** — Queues state changes and writes each batch in one idempotent statement; transient errors are retried until they succeed
- **Connection recovery** — Automatic retry with exponential backoff on transient database errors
- **Automatic schema management** — 7 versioned SQL migrations create hypertables, indexes, compression, continuous aggregates, and retention policies
- **TimescaleDB-native features**:
  - **Hypertables** with 7-day chunks
  - **Compression** (90%+ storage reduction) with `segmentby=entity_id, orderby=time DESC`
  - **Continuous aggregates** — hierarchical 5-min → hourly → daily pre-computed statistics (avg, min, max, count, first, last) plus hourly/daily state change counts
  - **Time-weighted averages** — duty cycles and fair averages for sensors that report irregularly (needs the `timescaledb_toolkit` extension)
  - **Retention policies** — automatically drop old raw data while preserving aggregated summaries
- **Dual-column state storage** — `state` (TEXT) + `state_numeric` (FLOAT) for efficient aggregation without query-time casting
- **Event export** — optionally store chosen Home Assistant events, such as triggered automations and service calls, to see what caused a state change
- **Entity metadata tracking** — domain, friendly name, unit, device class
- **Configurable filters** — choose which entities' states are recorded, by glob pattern, domain or label
- **Diagnostic sensors** — 15 individual entities (status, total writes/errors/retries/dropped/duplicates/dead-lettered/spooled/replayed, queue size, queue high watermark, last flush, spool pending, spool size, backfill progress) with proper `state_class` for HA long-term statistics
- **Repairs issues** — when the database has been unreachable for 5 minutes, the disk spool is almost full, or the copy of the legacy data needs attention
- **UI-based configuration** — full Config Flow + Options Flow, no YAML needed
- **Diagnostics** — connection status, queue and spool depth, write stats, backfill progress, recent restarts and outages, database size, compression ratios

## Requirements

- Home Assistant 2025.2.0 or later
- TimescaleDB 2.13+ (PostgreSQL 16 or 17 recommended)
- Optional, for time-weighted averages: the `timescaledb_toolkit` extension (tested with 1.30), included in the `timescale/timescaledb-ha` images

## Installation

### HACS (Recommended)

1. Open HACS → Integrations → ⋮ (top right) → **Custom repositories**
2. Add `https://github.com/josecoelho96/hass-timescaledb-exporter` with category **Integration**
3. Click **Install**
4. Restart Home Assistant

### Manual

1. Copy the `custom_components/timescaledb_exporter` directory to your `config/custom_components/` directory
2. Restart Home Assistant

### Upgrading from v0.1.x

The new version moves your existing data to a new schema. The old table is renamed to `ha_states_legacy` (its aggregates to `*_legacy`), and a background task copies it into the new `ha_states` table, newest data first. Live state changes are written to the new table straight away, and the copy pauses whenever the database is disconnected or queued events are waiting to be written. Depending on your hardware and history size, it takes from minutes to a few hours, and it resumes where it stopped after a restart.

- **Free disk space:** the legacy data stays next to its copy until you drop it, so have free disk space roughly equal to the current size of `ha_states` before upgrading.
- **Only data inside the raw data retention is copied.** Aggregated history older than that stays in the legacy aggregates until you drop them. To keep more, raise **Keep raw data (days)** in the options, during the copy or later: older data is then copied too, as long as you haven't dropped the legacy data.
- When the copy is done, a **Repairs** notice tells you the legacy data can be dropped. Call the `timescaledb_exporter.drop_legacy_data` action to free the space. It refuses if the legacy aggregates hold history that exists nowhere else, unless you set `include_aggregates: true` to accept losing it.

## Configuration

1. Go to **Settings → Devices & Services → Add Integration**
2. Search for **TimescaleDB Exporter**
3. Enter your database connection details:
   - **Host**: TimescaleDB server hostname
   - **Port**: PostgreSQL port (default: 5432)
   - **Database**: Database name (default: `homeassistant`)
   - **Username**: Database user
   - **Password**: Database password
   - **SSL**: Enable SSL connection

The integration will automatically run all database migrations on first setup.

Use a separate database for each Home Assistant instance. The tables don't record which instance a row came from, so with a shared database the entities of one instance can be taken for renamed or removed entities of the other.

### Options

After setup, click **Configure** on the integration to adjust:

| Option | Default | Description |
|--------|---------|-------------|
| Batch size | 500 | Rows per write statement (1–5000) |
| Flush interval | 5s | How often to flush the write buffer. A full batch is written at once. If Home Assistant crashes, up to this much recent data is lost, or more if the database couldn't be reached at the time: changes wait in memory then, and only move to disk in a long outage |
| Only export these entity patterns | _(empty)_ | Glob patterns to export (one per line, e.g. `sensor.power_*`) |
| Only export these domains | _(empty)_ | Domains to export (comma-separated, e.g. `sensor,climate`) |
| Excluded entity patterns | _(empty)_ | Glob patterns to exclude (one per line, e.g. `sensor.weather_*`) |
| Excluded domains | _(empty)_ | Domains to exclude (comma-separated, e.g. `automation,script`) |
| Excluded labels | _(empty)_ | Excludes entities with one of these labels, or whose device or area has it |
| Compress after (days) | 7 | Compress data chunks older than N days. Chunks hold 7 days, so the last 7–14 days stay uncompressed by default |
| Keep raw data (days) | 365 | Drop raw data older than N days (0 = forever). It's dropped a week at a time, so it can stay up to 7 days longer |
| Keep hourly aggregates (days) | 730 | Retention for hourly summaries |
| Keep daily aggregates (days) | 0 | Retention for daily summaries (0 = forever) |
| Event types to export | _(empty)_ | Home Assistant events to store in `ha_events` (one per line, e.g. `automation_triggered`). See [Events](#events) |
| Keep exported events (days) | 365 | Retention for `ha_events` (0 = forever) |

Without the "only export" filters, every entity is exported. With them, an entity has to match at least one. Exclusions always win.

The filters apply to state changes only: exported events, renames, and registry data such as an entity's unique id, area and labels, are stored for every entity.

## Database Schema

### `ha_states` (Hypertable)

| Column | Type | Description |
|--------|------|-------------|
| `time` | TIMESTAMPTZ | Event timestamp |
| `entity_id` | TEXT | Entity ID (e.g., `sensor.temperature`) |
| `state` | TEXT | Raw state string |
| `state_numeric` | DOUBLE PRECISION | Parsed numeric value (NULL for non-numeric) |
| `attributes` | JSONB | Full attributes dict |
| `context_id` | TEXT | HA context ID |
| `context_user_id` | TEXT | Home Assistant user who made the change (NULL if nobody did, or it isn't known) |
| `context_parent_id` | TEXT | Context that caused this one: for a change made by an automation, the `context_id` of what triggered it |

### Continuous Aggregates

- **`ha_states_5min`** — 5-minute avg/min/max/count/first/last for numeric entities
- **`ha_states_hourly`** — Hourly rollup (hierarchical, built on 5-minute)
- **`ha_states_daily`** — Daily rollup (hierarchical, built on hourly)
- **`ha_state_changes_hourly`** — State change counts per entity per state per hour
- **`ha_state_changes_daily`** — Daily state change rollup (hierarchical, built on hourly)
- **`ha_states_hourly_tw`** — Hourly time-weighted summaries, only with the `timescaledb_toolkit` extension. Query it with `ha_time_weighted()` (see [Time-weighted averages](#time-weighted-averages))

### Example Queries

```sql
-- Last 24h of a sensor
SELECT time, state_numeric FROM ha_states
WHERE entity_id = 'sensor.temperature_living_room'
  AND time > NOW() - INTERVAL '24 hours'
ORDER BY time;

-- Daily averages for the last month
SELECT bucket, avg_value, min_value, max_value
FROM ha_states_daily
WHERE entity_id = 'sensor.outdoor_temperature'
  AND bucket > NOW() - INTERVAL '30 days'
ORDER BY bucket;

-- How often did a door open and close today? (For how long: see Time-weighted averages)
SELECT state, COUNT(*) as transitions
FROM ha_state_changes_hourly
WHERE entity_id = 'binary_sensor.front_door'
  AND bucket >= CURRENT_DATE
GROUP BY state;

-- Gap-filled hourly data
SELECT
    time_bucket_gapfill('1 hour', bucket) AS hour,
    locf(avg(avg_value)) AS temperature
FROM ha_states_hourly
WHERE entity_id = 'sensor.temperature_living_room'
  AND bucket >= NOW() - INTERVAL '24 hours'
  AND bucket < NOW()
GROUP BY hour
ORDER BY hour;

-- History of an entity across renames (use its current entity_id)
SELECT s.time, s.state_numeric
FROM ha_entity_id_history('sensor.living_room_temperature') h
JOIN ha_states s
  ON s.entity_id = h.entity_id AND s.time >= h.valid_from AND s.time < h.valid_to
WHERE s.time > NOW() - INTERVAL '30 days'
ORDER BY s.time;
```

In the aggregates, the bucket in which an entity was renamed has one row for the old id and one for the new. Match every bucket that overlaps an id's time range, and combine the rows:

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

Use the aggregate's bucket size as the interval: `'5 minutes'` for `ha_states_5min`, and `'24 hours'` (not `'1 day'`, which varies with daylight saving time) for `ha_states_daily`. For the `ha_state_changes_*` aggregates, group by `bucket, state` and use `SUM(state_change_count)`. If another entity took over an id, the bucket in which that happened can include data of both; query `ha_states` for exact values.

Renames are recorded in `ha_entity_renames`; `entity_id` values already in `ha_states` are never rewritten. A rename made while the exporter wasn't running is detected the next time it connects to the database (`source = 'registry_diff'`) and gets the time the exporter last stopped, so its time is approximate. `ha_current_entity_id('sensor.old_name')` returns the current id of a renamed entity, even if another entity uses the old id now.

Renames made before upgrading to v0.2.0 aren't known, so those histories aren't linked. To link one, add a row to `ha_entity_renames` with the time of the rename, both ids and `source = 'manual'`.

### What caused a change

Each state change has the ids of the user and the context behind it, when Home Assistant knows them:

```sql
-- What did people change today?
SELECT time, entity_id, state, context_user_id
FROM ha_states
WHERE context_user_id IS NOT NULL AND is_state_change AND time >= CURRENT_DATE
ORDER BY time;

-- Which change triggered the automation that switched this light today?
SELECT s.time, s.state, p.entity_id AS caused_by, p.state AS caused_by_state
FROM ha_states s
JOIN ha_states p
  ON p.context_id = s.context_parent_id
 AND p.time BETWEEN s.time - INTERVAL '1 hour' AND s.time
 AND p.time >= CURRENT_DATE - INTERVAL '1 hour'  -- or it reads the whole table
 AND p.is_state_change
WHERE s.entity_id = 'light.living_room' AND s.is_state_change AND s.time >= CURRENT_DATE
ORDER BY s.time;
```

If one action changed several entities, such as a group and its lights, they share a context, and the second query lists each of them as the cause.

Changes that a device reports by itself have neither id, and neither do rows from before v0.2.0. Home Assistant only links a device's response to an action for about 5 seconds.

To see which automation or service call it was, export those [events](#events) too.

### Events

Events are stored only for the types you list in the options. Useful ones are `automation_triggered`, `script_started` and `call_service`. State changes are always exported and can't be listed, and `*` isn't supported.

`ha_events` has the columns `time`, `event_type`, `data` (JSONB), `context_id`, `context_user_id`, `context_parent_id` and `origin`. State changes share the context of what caused them:

```sql
-- What turned this light on or off today?
SELECT s.time, s.state, e.event_type, e.data->>'name' AS name, e.data->>'service' AS service
FROM ha_states s
JOIN ha_events e
  ON e.context_id = s.context_id
 AND e.time BETWEEN s.time - INTERVAL '1 hour' AND s.time + INTERVAL '1 second'
 AND e.time >= CURRENT_DATE - INTERVAL '1 hour'
WHERE s.entity_id = 'light.living_room' AND s.is_state_change AND s.time >= CURRENT_DATE
ORDER BY s.time, e.time;
```

**Privacy:** values under keys that look like secrets, such as `password`, `token` or `code`, are replaced by `**REDACTED**` and never stored. Everything else is stored as is: `call_service` includes the text of notifications, for example.

### Time-weighted averages

`avg_value` in the aggregates above averages over events: a sensor that reports ten times in a minute and then once an hour is mostly judged by that minute. `ha_time_weighted()` weighs each value by how long it lasted, and also works for on/off entities, where the average is the share of time they were on.

```sql
-- How much of each day was the heating on, for the last week?
SELECT bucket, round((avg_value * 100)::numeric, 1) AS percent_on
FROM ha_time_weighted('switch.heating', date_trunc('day', NOW()) - INTERVAL '7 days', NOW(), '1 day');

-- How long was a door open today?
SELECT avg_value * known_fraction * (NOW() - bucket) AS open_for
FROM ha_time_weighted('binary_sensor.front_door', date_trunc('day', NOW()), NOW(), '1 day');
```

- The arguments are the current entity id, the start, the end (default: now) and the bucket size (default: 1 hour; whole hours only). Buckets start at the start you pass, rounded down to the hour, so `date_trunc('day', NOW())` gives days in your session's time zone.
- `avg_value` covers only the time the entity had a value. `known_fraction` says how much of the bucket that was: 0.9 means that it was unavailable, unknown or not recorded yet for 10% of it. Without any value, `avg_value` is NULL.
- These count as 1: `on` (and `open`, `home` or `locked` for a group), a person or device tracker at `home`, a lock that is `locked`, and a cover or valve that isn't `closed`. Entities with other text states, such as `climate`, have no value.
- While the exporter isn't running, the last value is assumed to hold. `ha_lifecycle` has those periods.
- The exporter creates the extension if it's available and the database user may do so. If you install it later, reload the integration; your existing raw data is added in the background, starting about 10 minutes later.

## Grafana Dashboard

A pre-built Grafana dashboard is included in `grafana/dashboard.json`.

### Panels

- **Database Size** — total database size on disk
- **Tracked Entities** — count of unique entities that had a state exported
- **Compression Ratio** — storage savings from compression of `ha_states`
- **Total State Changes (24h)** — state changes over the last day, without attribute-only updates
- **Entity State History** — raw numeric state values for a selected entity, across renames
- **Hourly Aggregates** — avg/min/max from continuous aggregates, across renames
- **State Change Rate** — events per hour bar chart
- **Top 20 Entities by Activity** — busiest entities in the last 24h
- **Chunk Overview** — TimescaleDB chunk status and compression

Restarts, crashes and database outages (from `ha_lifecycle`) show as annotations on the time series panels.

### Setup

1. Add a **PostgreSQL** data source in Grafana pointing to your TimescaleDB instance
2. Go to **Dashboards → Import → Upload JSON file**
3. Select `grafana/dashboard.json`
4. Choose your PostgreSQL data source when prompted

## Development

### Prerequisites

- Python 3.14 (3.13 also works, but tests an older Home Assistant)
- Docker & Docker Compose
- VS Code with Dev Containers extension (optional)

### Quick Start

```bash
# Clone the repository
git clone https://github.com/josecoelho96/hass-timescaledb-exporter.git
cd hass-timescaledb-exporter

# Create virtual environment
python -m venv .venv
source .venv/bin/activate

# Install with dev dependencies
pip install -e ".[dev]"

# Install pre-commit hooks
pre-commit install

# Start TimescaleDB for local development
docker compose up timescaledb -d

# Run unit tests
pytest tests/ -m "not integration" -vv

# Run integration tests (requires TimescaleDB running)
pytest tests/ -m integration -vv

# Run all tests
pytest tests/ -vv

# Lint
pre-commit run --all-files
```

### DevContainer

Open the repo in VS Code and select **Reopen in Container** when prompted. The devcontainer:
- Installs Python 3.14 with all dev dependencies in a virtual environment
- Has Docker-in-Docker for running TimescaleDB
- Forwards ports 8123 (HA) and 5432 (TimescaleDB)

### End-to-End Smoke Test

```bash
make e2e-test
```

This starts a real Home Assistant server and TimescaleDB, sets up the integration through the config flow, changes synthetic entities, and checks the rows in the database, including after a Home Assistant restart. It only needs Docker and the dev dependencies. The stack (`e2e/docker-compose.yml`) has its own containers, volumes and ports (18123 and 15432 on 127.0.0.1), so it doesn't touch the manual-testing stack below, and it's always removed at the end. CI runs it in `.github/workflows/e2e.yml`.

The two checks that read rows back are marked as expected failures until the writer supports schema v2 (WP2 in `docs/IMPROVEMENT_PLAN.md`).

### Manual Testing with Home Assistant

```bash
# Start the full stack (HA + TimescaleDB)
docker compose up -d

# Browse to http://localhost:8123
# Complete onboarding, then:
# Settings → Devices & Services → Add Integration → TimescaleDB Exporter
# Use host: timescaledb, port: 5432, database: homeassistant, user: postgres, password: postgres

# Connect to TimescaleDB directly to verify writes
docker exec -it timescaledb psql -U postgres -d homeassistant
# \dt                         -- list tables
# SELECT COUNT(*) FROM ha_states;
# SELECT * FROM ha_states ORDER BY time DESC LIMIT 10;
```

### Checking migrations against production data

Before merging a PR that adds a migration, run `make prod-check DUMP=<path>` against a
restored copy of the production database. It is local and manual only. See
[docs/PROD_CHECK.md](docs/PROD_CHECK.md).

### Project Structure

```
hass-timescaledb-exporter/
├── custom_components/
│   └── timescaledb_exporter/
│       ├── __init__.py              # Integration setup/teardown
│       ├── config_flow.py           # UI config + options flow
│       ├── const.py                 # Constants and defaults
│       ├── diagnostics.py           # Debug diagnostics
│       ├── issues.py                # Repairs issues (connection, spool)
│       ├── listener.py              # EVENT_STATE_CHANGED handler
│       ├── sensor.py                # Diagnostic sensor entities (15 sensors)
│       ├── manifest.json            # Integration metadata
│       ├── strings.json             # Translation strings
│       ├── translations/en.json     # English translations
│       └── db/
│           ├── __init__.py          # Package exports
│           ├── policies.py          # Runtime retention/compression policies
│           ├── writer.py            # Buffered batch writer
│           └── migrations/
│               ├── manager.py       # SQL migration runner
│               └── versions/        # V001-V007 SQL files
├── tests/
│   ├── conftest.py                  # Test fixtures
│   ├── test_config_flow.py          # Config flow tests
│   ├── test_writer.py               # Writer unit tests
│   ├── test_sensor.py               # Sensor entity tests
│   ├── test_listener.py             # Listener unit tests
│   ├── test_init.py                 # Setup/teardown tests
│   ├── test_migrations.py           # Migration manager tests
│   ├── test_policies.py             # Retention/compression policy tests
│   └── integration/                 # Real DB integration tests
├── e2e/                             # End-to-end smoke test (real HA + TimescaleDB)
├── .devcontainer/                   # VS Code devcontainer
├── .github/workflows/ci.yml        # CI: lint, test, validate
├── grafana/dashboard.json           # Pre-built Grafana dashboard
├── docker-compose.yml               # HA + TimescaleDB stack
├── pyproject.toml                   # Project config
├── hacs.json                        # HACS metadata
└── README.md
```

## License

MIT
