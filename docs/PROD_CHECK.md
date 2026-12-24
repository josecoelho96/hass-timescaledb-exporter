# Production-copy migration check

`make prod-check` applies the migrations in your current checkout to a restored
copy of the production database. It then prints a report with counts and timings.
You start it by hand on your own machine. It never runs in CI: the script refuses
to start when `CI` or `GITHUB_ACTIONS` is set.

We don't run it in CI or on every change because the dump holds private home data
and a full restore is slow. Instead, run it on purpose at the points below.

## When to run it

Run it, and paste the report into the PR, before you:

- merge any PR that adds a migration (V008, V009, V010, V011 and later);
- merge WP5 (legacy backfill), so you know the state its starting point will be in;
- tag 0.2.0, as a last check of the full V001 → latest chain on real data.

The script applies whatever migrations the current checkout contains. To test a
PR, check out its branch (for example `claude/wp1-schema-v2-160e9c` for V008) and
run it from there.

## Making the dump

Use pg_dump's custom format (`-Fc`), version 18. The easiest way is to run pg_dump
inside the production database container, so the client matches the server:

```bash
mkdir -p ~/prod-dumps
docker exec <prod-timescaledb-container> pg_dump -U postgres -Fc -d homeassistant > ~/prod-dumps/ha-$(date +%F).dump
```

- Production runs TimescaleDB 2.32.3 on PostgreSQL 18.7. The check restores into
  `timescale/timescaledb-ha:pg18.7-ts2.32.3`, and a TimescaleDB restore only works
  when the extension version matches. If production is upgraded, update `IMAGE`
  in `scripts/prod_check.sh` first.
- pg_dump may warn about circular foreign keys in TimescaleDB catalog tables. That
  is expected.
- Keep the dump **outside the repo** (for example `~/prod-dumps/`). If you keep it
  inside, use `.prod-dumps/`, which is gitignored, like `*.dump`. The script
  refuses a dump path inside the repo that git doesn't ignore.
- Delete old dumps when you're done with them.

## Running it

```bash
make prod-check DUMP=~/prod-dumps/ha-2026-12-14.dump
```

Each run:

1. Starts a throwaway container `ha-tsdb-prod-check` from the pinned image, bound
   to `127.0.0.1:55432`, with a random password. It doesn't touch the e2e
   `timescaledb` container on :5432. Background workers are off, so no refresh or
   compression job changes the counts during the check.
2. Creates the roles the dump refers to (owners, grantees and the owners of
   TimescaleDB jobs) as `NOLOGIN` roles with no password. It then restores the
   dump into the template database `prodcheck_template`, between
   `timescaledb_pre_restore()` and `timescaledb_post_restore()`, keeping the
   original owners and grants. Role names are never printed.
3. Clones a fresh database with `CREATE DATABASE … TEMPLATE prodcheck_template`.
4. Runs the real `MigrationManager` from this checkout against the clone. It times
   each migration and samples `pg_locks` every 10 ms from a second connection.
   Migrations run as the role that owns `schema_migrations`, which is the
   integration's database user in production, not as a superuser. That role is
   given a login on the throwaway container and made owner of the clone, because
   pg_dump doesn't record who owns the database. If the owner is `postgres`,
   migrations run as `postgres`. See `MIGRATE_AS` below.
5. Prints the report, drops the clone, and removes the container.

For scale: on a laptop with Docker Desktop, a 2.5 GB dump (88M rows, 6 GB
restored) took about 85 minutes to restore and about 20 minutes to clone, while
V008 itself took about 1 second. Most of a run is the restore and the clone.

To skip the restore on repeat runs, keep the container and template:

```bash
KEEP=1 make prod-check DUMP=~/prod-dumps/ha-2026-12-14.dump   # restores once
git switch <other-branch>
KEEP=1 make prod-check DUMP=~/prod-dumps/ha-2026-12-14.dump   # clones only
make prod-check-down                                           # remove when done
```

The template is labelled with the dump's file name, size and mtime. A different
dump triggers a new restore, and so does `FORCE_RESTORE=1`.

Other options, as environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `KEEP` | `0` | Keep the container and template after the run. |
| `KEEP_CLONE` | `0` | Also keep this run's clone database, for poking at it with psql (implies `KEEP=1`). |
| `FORCE_RESTORE` | `0` | Restore the template again. |
| `RESTORE_JOBS` | `1` | `pg_restore --jobs`. |
| `ALLOW_RESTORE_ERRORS` | `0` | Go on even if pg_restore reported errors. |
| `PORT` | `55432` | Host port, bound to 127.0.0.1. The synthetic-dump container uses `PORT+1`. |
| `NAME` | `ha-tsdb-prod-check` | Container name. |
| `MIGRATE_AS` | `owner` | Which role runs the migrations. `owner`: the role that owns `schema_migrations`, without superuser rights (stricter than a superuser). `owner-superuser`: the same role made a superuser, to match a production user that is one (check with `SELECT rolsuper FROM pg_roles WHERE rolname = current_user`). `superuser`: `postgres`. |
| `PG_EXTRA_ARGS` | | Extra server flags, for example `"-c max_locks_per_transaction=64"` to match production's settings. |
| `PYTHON` | `.venv/bin/python` | An interpreter with `asyncpg`. |

## Reading the report

The report has these sections:

- **Environment**: server and TimescaleDB versions, lock settings, whether
  migrations ran as a superuser or as the owning role, the migrations in the
  checkout, and which are pending on the dump.
- **Migrations**: wall time per migration, taken from the manager's own
  `Applying`/`Applied` log lines, and `FAILED` for one that raised.
- **Lock waits and errors**: every lock wait seen (mode, lock type, relation,
  blocking pids, about how long). It also shows the peak number of locks held by
  the migration backend, which matters because a migration that touches every
  chunk takes a lock per chunk. On failure it shows the SQLSTATE, the message with
  literals redacted, and schema, table, column and constraint names.
- **Row counts**: `ha_states` and `ha_states_legacy` before and after. The run
  fails if the raw total changes.
- **Continuous aggregates**: the row count of every cagg before and after, with the
  `*_legacy` ones listed on their own. The run fails if an existing cagg
  disappears or its row count changes (a renamed cagg is compared with its
  `*_legacy` name). A migration that drops or rebuilds a cagg on purpose will fail
  here, so explain it in the PR.
- **Background jobs**: job counts per procedure, plus these checks:
  - no refresh jobs on `*_legacy` objects;
  - no retention jobs on `*_legacy` objects, because they would delete history
    before the WP5 backfill copies it;
  - existing compression jobs kept (the ones that followed a renamed object are
    listed);
  - every live object that had a refresh, compression or retention job before still
    has one, which catches a replacement object created without its policies;
  - the lists of removed and new jobs.
- **Result**: `PASS`, or `FAIL` with the reasons. The exit code is non-zero on
  `FAIL`.

The clone has no live writer and no running jobs, so lock waits will normally be
zero. In production, Home Assistant keeps writing while the migration runs. Treat
the peak lock count and the per-migration time as the numbers to watch: they tell
you how long writes to the renamed tables will block.

## Running a real Home Assistant against the migrated copy

The report only covers the migrations. To see the integration itself work on real
data (supervisor, live writes, the WP5 backfill and its aggregate refresh, restarts),
keep the migrated clone and point a throwaway Home Assistant at it. This is manual and
local only, like the rest of this document.

1. Run the check with `KEEP_CLONE=1`. Note the clone name it prints
   (`kept clone database prodcheck_run_…`).
2. Put the prod-check container on a Docker network with a throwaway Home Assistant:

   ```bash
   docker network create ha-prodcopy-check
   docker network connect ha-prodcopy-check ha-tsdb-prod-check
   ```

   Start Home Assistant (the same image as `e2e/docker-compose.yml`) on that network,
   bound to `127.0.0.1` only, with this checkout's `custom_components/timescaledb_exporter`
   mounted read-only, and a fresh config directory outside the repo.
3. Onboard it and add the integration, as `e2e/test_smoke.py` does: host
   `ha-tsdb-prod-check`, port `5432`, the clone as database, SSL off. Connect as the
   role that owns `schema_migrations` (the production user), with the container's
   `POSTGRES_PASSWORD`: prod-check gave that role a login with that password. Don't
   print either.
4. Watch `ha_backfill_progress` (phase, `rows_copied`, `copy_done_from`) and the Home
   Assistant log. Useful checks while it runs:
   - live writes: set a test entity's state through the API and time how long it takes
     to appear in `ha_states` with `origin = 'live'`;
   - restart: stop and start Home Assistant mid-copy; the copy should resume from the
     same `copy_done_from`, and `rows_copied` should equal
     `SELECT count(*) FROM ha_states WHERE origin = 'backfill'`;
   - the Grafana dashboard queries, with `$__timeFilter` and `$entity_id` filled in.

Things to know:

- A **new** config entry has no saved options, so the backfill uses the default
  retention (365 days raw) and copies only that range. Set your production options in
  the integration's Options right after adding it if you want your real range
  (see D9 in `docs/IMPROVEMENT_PLAN.md`).
- The prod-check container runs with `timescaledb.max_background_workers=0`, so
  TimescaleDB's own scheduled jobs (compression, retention, scheduled refreshes) don't
  run. The backfill and its refreshes run from Home Assistant and are unaffected.
- Home Assistant access tokens expire after 30 minutes; keep the refresh token if a
  script needs to call the API later.
- **Disk:** the clone grows a lot while legacy and v2 data coexist. In the run above it
  went from 5.9 GB to 17 GB: `ha_states_legacy` 3.8 GB, legacy caggs 2.1 GB, v2
  `ha_states` 2.8 GB (compressed as it was copied), `ha_state_attributes` 0.6 GB, and
  v2 caggs 8.1 GB, **uncompressed**, because their compression policy is a background
  job and background workers are off here. Docker Desktop's disk (59 GB here) was 99%
  full with the template, one clone and the usual images. Run large counts one day at
  a time; a single `DISTINCT` over the whole range ran out of temp space.
- Clean up with `docker compose down` for Home Assistant, `docker network rm
  ha-prodcopy-check` and `make prod-check-down`.

## Results log

Add a row each time this is run on a real dump.

| Date | Checkout | Dump | Result |
|---|---|---|---|
| 2026-12-19 | `main` @ 40ab5df (after WP5) | 2026-12-17, 2.5 GB, 88,020,233 raw rows from 2025-05-26 | **PASS.** Clone 517 s (template reused). V008 2.09 s, no lock waits, peak 4,727 locks held (table holds ~25,600). All raw rows and every cagg's rows kept in the `*_legacy` objects. |
| 2026-12-19 to 2026-12-22 | same, real Home Assistant 2026.12.2, default options | same clone | **Backfill done**, 64,887,632 rows for the 365-day range. Row counts match: the range holds 64,887,698 legacy rows, 64,887,632 of them distinct (entity, time) pairs, and exactly those were copied (the 66 duplicates skipped, none outside the range). Copy: about 63 minutes; about 64 s per day-window for the first 10 (cold cache), then 7–11 s per window, roughly 20k rows/s, 200k–390k rows per day. Live writes reached `ha_states` in 0.5–1.7 s during the copy. Resumes: a Home Assistant restart mid-copy resumed from the same day with no duplicates, but logged an ERROR at shutdown (D8). A laptop restart then killed the database mid-refresh; a new Home Assistant with a new config entry resumed the refresh from the saved progress. Dashboard: 9 of 10 queries ran, under 1.5 s each, with the aggregate panels filled after the refresh; "Compression Ratio" uses a removed TimescaleDB view (D11). `drop_legacy_data` without `include_aggregates` refused (HTTP 400: `ha_state_changes_daily_legacy` holds history from before 2025-12-20) and dropped nothing. |
| 2026-12-23 | WP7 branch @ b876cd3 (PR 15, V008 to V010) | same dump | **PASS.** Clone 89 s (template reused). V008 0.64 s, V009 0.02 s, V010 0.04 s, no lock waits, peak 4,727 locks held. All raw rows and every cagg's rows kept in the `*_legacy` objects. |
| 2026-12-24 | WP9 time-weighted averages (PR 17) | same dump | **Measured by hand**, on a clone with the latest 14 days copied (4,430,667 rows). Results in section 9.2 of `IMPROVEMENT_PLAN.md`. |
| 2026-12-24 | WP9 bus events branch (V008 to V011) | same dump | **PASS.** Clone 251 s (template reused, other tests running). V008 1.15 s, V009 0.02 s, V010 0.05 s, V011 0.03 s, no lock waits, peak 4,727 locks held. All raw rows and every cagg's rows kept in the `*_legacy` objects. |

## Privacy

The report holds only counts, object names, timings and lock metadata. It never
prints row contents, entity ids, states, attributes or query text. Error DETAIL
lines are dropped, because they can quote row values. Quoted tokens in error
messages are kept only if they name a catalog object or appear in the migration
SQL. pg_restore's log stays inside the container at `/tmp/prodcheck-restore.log`,
because COPY errors quote rows. Only the error and warning counts are shown. Read
the log yourself with `KEEP=1` if you need it.

## Testing the tool itself

You can build a small synthetic dump with no private data. The script migrates a
scratch database to V007 (or `MAX_VERSION`), inserts `DAYS` (default 10) of fake
sensor data, refreshes the aggregates, compresses older chunks, and runs
`pg_dump -Fc`:

```bash
make prod-check-synthetic-dump OUT=.prod-dumps/synthetic-v007.dump
make prod-check DUMP=.prod-dumps/synthetic-v007.dump
```
