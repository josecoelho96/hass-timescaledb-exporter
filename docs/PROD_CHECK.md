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
