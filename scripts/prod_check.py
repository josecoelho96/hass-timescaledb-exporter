"""Apply this checkout's migrations to a restored production copy and report.

Driven by ``scripts/prod_check.sh`` (``make prod-check DUMP=...``); not meant to
be run on its own, and never in CI.

Subcommands:
  run   Run the real ``MigrationManager`` against a cloned database, time each
        migration, watch for lock waits and print a report.
  seed  Build a small synthetic database (migrations up to ``--max-version``
        plus a few days of fake data) for testing this tool itself.

Privacy: the report holds counts, object names, timings and lock metadata only.
It never prints row contents, entity ids, states, attributes, query text or
error DETAIL lines (those can quote row values).
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from dataclasses import dataclass, field
import importlib.util
import logging
from pathlib import Path
import re
import sys
import time
from typing import Any

import asyncpg

REPO_ROOT = Path(__file__).resolve().parent.parent
MANAGER_PATH = (
    REPO_ROOT / "custom_components" / "timescaledb_exporter" / "db" / "migrations" / "manager.py"
)
MANAGER_MODULE = "prod_check_migration_manager"

COUNT_TABLES = ("ha_states", "ha_states_legacy")
REFRESH_PROC = "policy_refresh_continuous_aggregate"
COMPRESSION_PROC = "policy_compression"
RETENTION_PROC = "policy_retention"
POLICY_PROCS = (REFRESH_PROC, COMPRESSION_PROC, RETENTION_PROC)


def load_manager_module() -> Any:
    """Load manager.py straight from this checkout.

    Loading the file directly (instead of importing the package) avoids pulling
    in Home Assistant, and ``Path(__file__)`` inside it still resolves to this
    checkout's ``versions/`` directory.
    """
    spec = importlib.util.spec_from_file_location(MANAGER_MODULE, MANAGER_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {MANAGER_PATH}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[MANAGER_MODULE] = module
    spec.loader.exec_module(module)
    return module


# ── Snapshots ────────────────────────────────────────────────────────────────


@dataclass
class Job:
    """A TimescaleDB background job, reduced to what the report needs."""

    job_id: int
    proc: str
    target: str
    scheduled: bool


@dataclass
class Snapshot:
    """Counts and job metadata at one point in time."""

    version: int | None
    tables: dict[str, int] = field(default_factory=dict)
    caggs: dict[str, int] = field(default_factory=dict)
    jobs: dict[int, Job] = field(default_factory=dict)
    seconds: float = 0.0


JOBS_SQL = """
SELECT j.job_id,
       j.proc_name::text AS proc,
       COALESCE(ca.view_name, j.hypertable_name, '')::text AS target,
       j.scheduled
FROM timescaledb_information.jobs j
LEFT JOIN timescaledb_information.continuous_aggregates ca
       ON ca.materialization_hypertable_schema = j.hypertable_schema
      AND ca.materialization_hypertable_name = j.hypertable_name
WHERE j.job_id >= 1000
ORDER BY j.job_id
"""


def qident(name: str) -> str:
    """Quote an identifier taken from the catalog."""
    return '"' + name.replace('"', '""') + '"'


async def take_snapshot(conn: asyncpg.Connection) -> Snapshot:
    """Collect row counts, cagg counts and jobs."""
    started = time.monotonic()
    version = None
    if await conn.fetchval("SELECT to_regclass('schema_migrations') IS NOT NULL"):
        version = await conn.fetchval("SELECT COALESCE(MAX(version), 0) FROM schema_migrations")
    snap = Snapshot(version=version)

    for table in COUNT_TABLES:
        if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", table):
            snap.tables[table] = await conn.fetchval(f"SELECT count(*) FROM {qident(table)}")

    caggs = await conn.fetch(
        "SELECT view_schema::text, view_name::text "
        "FROM timescaledb_information.continuous_aggregates ORDER BY view_name"
    )
    for row in caggs:
        snap.caggs[row["view_name"]] = await conn.fetchval(
            f"SELECT count(*) FROM {qident(row['view_schema'])}.{qident(row['view_name'])}"
        )

    for row in await conn.fetch(JOBS_SQL):
        snap.jobs[row["job_id"]] = Job(row["job_id"], row["proc"], row["target"], row["scheduled"])

    snap.seconds = time.monotonic() - started
    return snap


# ── Migration timing and lock sampling ───────────────────────────────────────


@dataclass
class MigrationTiming:
    """Wall-clock time of one migration, taken from the manager's own log lines."""

    version: int
    name: str
    started: float
    finished: float | None = None


class TimingHandler(logging.Handler):
    """Turn the manager's "Applying"/"Applied" log records into timings."""

    def __init__(self) -> None:
        """Initialise with no timings."""
        super().__init__(level=logging.INFO)
        self.timings: list[MigrationTiming] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Record a start or finish time."""
        msg = str(record.msg)
        if not isinstance(record.args, tuple) or len(record.args) < 2:
            return
        version, name = int(record.args[0]), str(record.args[1])
        if msg.startswith("Applying migration"):
            self.timings.append(MigrationTiming(version, name, record.created))
        elif msg.startswith("Applied migration") and self.timings:
            self.timings[-1].finished = record.created


@dataclass
class LockWait:
    """One distinct lock wait seen while migrating."""

    pid: int
    locktype: str
    mode: str
    relation: str
    blockers: str
    first_seen: float
    last_seen: float


LOCK_WAITS_SQL = """
SELECT l.pid, l.locktype, l.mode,
       COALESCE(l.relation::regclass::text, '') AS relation,
       array_to_string(pg_blocking_pids(l.pid), ',') AS blockers
FROM pg_locks l
WHERE NOT l.granted AND l.pid <> pg_backend_pid()
"""


class LockSampler:
    """Poll pg_locks from a second connection while migrations run."""

    def __init__(self, conn: asyncpg.Connection, migration_pid: int, interval: float) -> None:
        """Set up the sampler."""
        self._conn = conn
        self._pid = migration_pid
        self._interval = interval
        self.waits: dict[tuple[int, str, str, str], LockWait] = {}
        self.peak_locks_held = 0
        self.samples = 0
        self.errors = 0

    async def run(self, stop: asyncio.Event) -> None:
        """Sample until ``stop`` is set."""
        while not stop.is_set():
            try:
                now = time.monotonic()
                for row in await self._conn.fetch(LOCK_WAITS_SQL):
                    key = (row["pid"], row["locktype"], row["mode"], row["relation"])
                    wait = self.waits.get(key)
                    if wait is None:
                        self.waits[key] = LockWait(
                            row["pid"],
                            row["locktype"],
                            row["mode"],
                            row["relation"],
                            row["blockers"],
                            now,
                            now,
                        )
                    else:
                        wait.last_seen = now
                held = await self._conn.fetchval(
                    "SELECT count(*) FROM pg_locks WHERE pid = $1", self._pid
                )
                self.peak_locks_held = max(self.peak_locks_held, held or 0)
                self.samples += 1
            except asyncpg.PostgresError:
                self.errors += 1
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=self._interval)


# ── Error reporting without row data ─────────────────────────────────────────

_WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")

CATALOG_NAMES_SQL = """
SELECT relname::text FROM pg_class
UNION SELECT conname::text FROM pg_constraint
UNION SELECT attname::text FROM pg_attribute
UNION SELECT proname::text FROM pg_proc
UNION SELECT typname::text FROM pg_type
UNION SELECT nspname::text FROM pg_namespace
"""


async def known_names(conn: asyncpg.Connection, migrations: list[Any]) -> set[str]:
    """Names that are safe to print: catalog objects and words in the migration SQL.

    Row values (entity ids, states, attributes) are neither, so a quoted token
    that is not in this set is redacted.
    """
    names = {r[0] for r in await conn.fetch(CATALOG_NAMES_SQL)}
    for migration in migrations:
        names.update(_WORD_RE.findall(migration.sql))
    return names


def redact_message(message: str, allowed: set[str]) -> str:
    """Drop single-quoted literals and double-quoted tokens that are not known names."""

    def _double(match: re.Match[str]) -> str:
        parts = match.group(1).split(".")
        return match.group(0) if all(p in allowed for p in parts) else '"<redacted>"'

    message = re.sub(r"'[^']*'", "'<redacted>'", message)
    return re.sub(r'"([^"]*)"', _double, message)


def describe_error(exc: BaseException, allowed: set[str]) -> list[str]:
    """Describe an exception using only schema-level fields."""
    lines = [f"{'type:':<17}{type(exc).__name__}"]
    if isinstance(exc, asyncpg.PostgresError):
        message = str(exc.args[0]) if exc.args else ""
        lines.append(f"{'sqlstate:':<17}{exc.sqlstate}")
        lines.append(f"{'message:':<17}{redact_message(message, allowed)}")
        for attr in ("schema_name", "table_name", "column_name", "constraint_name"):
            value = getattr(exc, attr, None)
            if value:
                lines.append(f"{attr + ':':<17}{value}")
        hint = getattr(exc, "hint", None)
        if hint:
            lines.append(f"{'hint:':<17}{redact_message(hint, allowed)}")
        lines.append("(DETAIL omitted: it can quote row values)")
    else:
        lines.append(f"{'message:':<17}{redact_message(str(exc), allowed)}")
    return lines


# ── Report ───────────────────────────────────────────────────────────────────


def fmt_int(value: int | None) -> str:
    """Format a count, or a dash when absent."""
    return "-" if value is None else f"{value:,}"


def print_section(title: str) -> None:
    """Print a section heading."""
    print(f"\n── {title} " + "─" * max(0, 70 - len(title)))


def print_check(title: str, problems: list[str]) -> list[str]:
    """Print one check with its problems, and return the problems."""
    print(f"[{'FAIL' if problems else 'ok'}] {title}")
    for problem in problems:
        print(f"       {problem}")
    return problems


def report_counts(before: Snapshot, after: Snapshot) -> list[str]:
    """Print table and cagg counts side by side and return failed checks."""
    print_section("Row counts")
    print(f"{'object':<40}{'before':>15}{'after':>15}")
    for table in COUNT_TABLES:
        print(
            f"{table:<40}{fmt_int(before.tables.get(table)):>15}"
            f"{fmt_int(after.tables.get(table)):>15}"
        )
    total_before = sum(before.tables.values())
    total_after = sum(after.tables.values())
    print(f"{'(total raw rows)':<40}{total_before:>15,}{total_after:>15,}")

    print_section("Continuous aggregates (rows)")
    names = sorted(set(before.caggs) | set(after.caggs))
    print(f"{'aggregate':<40}{'before':>15}{'after':>15}")
    for name in names:
        print(
            f"{name:<40}{fmt_int(before.caggs.get(name)):>15}{fmt_int(after.caggs.get(name)):>15}"
        )
    legacy = [n for n in names if n.endswith("_legacy")]
    if legacy:
        print("\n*_legacy aggregates:")
        for name in legacy:
            print(f"  {name:<38}{fmt_int(after.caggs.get(name)):>15}")

    raw_problems = []
    if total_before != total_after:
        raw_problems.append(f"raw rows changed from {total_before:,} to {total_after:,}")
    cagg_problems = []
    for name, rows in before.caggs.items():
        # A cagg renamed by a migration keeps its rows under the *_legacy name.
        renamed = f"{name}_legacy"
        was_renamed = renamed in after.caggs and renamed not in before.caggs
        now = after.caggs.get(renamed if was_renamed else name)
        if now is None:
            cagg_problems.append(f"{name} no longer exists")
        elif now != rows:
            cagg_problems.append(f"{name} changed from {rows:,} to {now:,} rows")
    print()
    return [
        *print_check("raw rows unchanged", raw_problems),
        *print_check("existing aggregates keep their rows", cagg_problems),
    ]


def check_jobs(before: Snapshot, after: Snapshot) -> list[str]:
    """Print the job summary and return failed checks."""
    failures: list[str] = []
    print_section("Background jobs (timescaledb_information.jobs)")
    procs = sorted({j.proc for j in [*before.jobs.values(), *after.jobs.values()]})
    print(f"{'proc':<45}{'before':>10}{'after':>10}")
    for proc in procs:
        n_before = sum(1 for j in before.jobs.values() if j.proc == proc)
        n_after = sum(1 for j in after.jobs.values() if j.proc == proc)
        print(f"{proc:<45}{n_before:>10}{n_after:>10}")

    print()

    def check(title: str, problems: list[str]) -> None:
        failures.extend(print_check(title, problems))

    legacy = [j for j in after.jobs.values() if j.target.endswith("_legacy")]
    check(
        "no refresh jobs on *_legacy objects",
        [f"job {j.job_id} still refreshes {j.target}" for j in legacy if j.proc == REFRESH_PROC],
    )
    # Retention on legacy objects would delete history before the WP5 backfill copies it.
    check(
        "no retention jobs on *_legacy objects",
        [
            f"job {j.job_id} would drop old chunks of {j.target}"
            for j in legacy
            if j.proc == RETENTION_PROC
        ],
    )
    check(
        "existing compression jobs kept",
        [
            f"job {j.job_id} ({j.proc} on {j.target}) was removed"
            for j in before.jobs.values()
            if j.proc == COMPRESSION_PROC and j.job_id not in after.jobs
        ],
    )
    # A renamed object takes its jobs along, so its replacement needs its own.
    policies_after = {(j.proc, j.target) for j in after.jobs.values()}
    check(
        "live objects still have their refresh, compression and retention jobs",
        [
            f"{j.target} no longer has a {j.proc} job"
            for j in before.jobs.values()
            if j.proc in POLICY_PROCS
            and not j.target.endswith("_legacy")
            and (j.proc, j.target) not in policies_after
        ],
    )

    renamed = [
        (j, after.jobs[j.job_id])
        for j in before.jobs.values()
        if j.job_id in after.jobs and after.jobs[j.job_id].target != j.target
    ]
    if renamed:
        print("[note] jobs that followed a renamed object:")
    for old, new in renamed:
        print(f"       job {old.job_id} ({old.proc}) now targets {new.target} (was {old.target})")

    unscheduled = [
        j
        for j in after.jobs.values()
        if not j.scheduled and (j.job_id not in before.jobs or before.jobs[j.job_id].scheduled)
    ]
    if unscheduled:
        print("[note] jobs that became unscheduled:")
        for job in unscheduled:
            print(f"       job {job.job_id} ({job.proc} on {job.target})")

    removed = [j for j in before.jobs.values() if j.job_id not in after.jobs]
    added = [j for j in after.jobs.values() if j.job_id not in before.jobs]
    print(f"\nremoved jobs: {len(removed)}")
    for job in removed:
        print(f"  - {job.job_id:<6} {job.proc:<40} {job.target}")
    print(f"new jobs:     {len(added)}")
    for job in added:
        print(f"  + {job.job_id:<6} {job.proc:<40} {job.target}")
    return failures


async def cmd_run(args: argparse.Namespace) -> int:
    """Migrate the clone and print the report."""
    module = load_manager_module()
    handler = TimingHandler()
    logger = logging.getLogger(MANAGER_MODULE)
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    logger.propagate = False

    pool = await asyncpg.create_pool(args.dsn, min_size=1, max_size=1, command_timeout=None)
    observer = await asyncpg.connect(args.dsn)
    failures: list[str] = []
    try:
        settings = {
            r["name"]: r["setting"]
            for r in await observer.fetch(
                "SELECT name, setting FROM pg_settings WHERE name IN "
                "('server_version', 'max_locks_per_transaction', 'max_connections', "
                "'max_prepared_transactions')"
            )
        }
        ts_version = await observer.fetchval(
            "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"
        )
        manager = module.MigrationManager(pool)
        available = await manager.load_migrations()

        print_section("Environment")
        print(f"postgres:                  {settings.get('server_version')}")
        print(f"timescaledb:               {ts_version}")
        print(f"max_locks_per_transaction: {settings.get('max_locks_per_transaction')}")
        print(f"max_connections:           {settings.get('max_connections')}")
        is_super, is_postgres = await observer.fetchrow(
            "SELECT rolsuper, current_user = 'postgres' FROM pg_roles WHERE rolname = current_user"
        )
        who = "postgres" if is_postgres else "the owner of schema_migrations"
        kind = "a superuser" if is_super else "not a superuser"
        print(f"migrations run as:         {who} ({kind})")
        print(
            f"migrations in checkout:    "
            f"{', '.join(f'V{m.version:03d}' for m in available) or 'none'}"
        )

        print("\ncounting rows before migrating...", flush=True)
        before = await take_snapshot(observer)
        pending = [m for m in available if before.version is None or m.version > before.version]
        print(f"schema version before:     {before.version}")
        print(
            f"pending:                   "
            f"{', '.join(f'V{m.version:03d}' for m in pending) or 'none'}"
        )

        async with pool.acquire() as conn:
            migration_pid = await conn.fetchval("SELECT pg_backend_pid()")
        sampler = LockSampler(observer, migration_pid, args.lock_sample_interval)
        stop = asyncio.Event()

        print("migrating...", flush=True)
        error: BaseException | None = None
        started = time.monotonic()
        sampler_task = asyncio.create_task(sampler.run(stop))
        try:
            applied = await manager.migrate()
        except Exception as exc:
            error = exc
            applied = 0
        finally:
            stop.set()
            await sampler_task
        total = time.monotonic() - started
        applied = sum(1 for t in handler.timings if t.finished is not None)

        print_section("Migrations")
        failed_at = time.time()
        for timing in handler.timings:
            end = timing.finished if timing.finished is not None else failed_at
            state = "ok" if timing.finished is not None else "FAILED"
            print(f"V{timing.version:03d} {timing.name:<40}{end - timing.started:>10.2f}s  {state}")
        if not handler.timings:
            print("(nothing applied)")
        print(f"{'total':<45}{total:>10.2f}s  applied={applied}")

        print_section("Lock waits and errors")
        print(
            f"lock samples taken:        {sampler.samples} "
            f"(every {args.lock_sample_interval:g}s, {sampler.errors} sampler errors)"
        )
        capacity = int(settings.get("max_locks_per_transaction", 0)) * (
            int(settings.get("max_connections", 0))
            + int(settings.get("max_prepared_transactions", 0))
        )
        print(
            f"peak locks held by migration backend: {sampler.peak_locks_held} "
            f"(sampled; shared lock table holds ~{capacity:,})"
        )
        if sampler.waits:
            print(f"distinct lock waits:       {len(sampler.waits)}")
            for wait in sampler.waits.values():
                who = "migration" if wait.pid == migration_pid else f"pid {wait.pid}"
                seen = wait.last_seen - wait.first_seen
                print(
                    f"  {who:<12} {wait.mode:<26} {wait.locktype:<14} "
                    f"{wait.relation or '-':<35} blocked by [{wait.blockers}] ~{seen:.1f}s"
                )
        else:
            print("distinct lock waits:       0")
        if error is not None:
            failures.append("migration failed")
            print("migration error:")
            allowed = await known_names(observer, available)
            for line in describe_error(error, allowed):
                print(f"  {line}")
        else:
            print("migration errors:          none")

        print("\ncounting rows after migrating...", flush=True)
        after = await take_snapshot(observer)
        print(f"schema version after:      {after.version}")
        failures += report_counts(before, after)
        failures += check_jobs(before, after)
        print_section("Timing of the report itself")
        print(f"snapshot before: {before.seconds:.2f}s, snapshot after: {after.seconds:.2f}s")
    finally:
        await observer.close()
        await pool.close()

    print_section("Result")
    if failures:
        print("FAIL")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print("PASS")
    return 0


# ── Synthetic seed ───────────────────────────────────────────────────────────

SEED_SQL = """
WITH entities AS (
    SELECT 'sensor.synthetic_' || i AS entity_id, i FROM generate_series(1, $1::int) i
),
ticks AS (
    SELECT generate_series(now() - make_interval(days => $2::int), now(), interval '1 minute') AS t
)
INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes, context_id)
SELECT t, entity_id, round(v::numeric, 2)::text, v,
       jsonb_build_object('unit_of_measurement', 'u', 'friendly_name', 'Synthetic ' || i),
       md5(entity_id || t::text)
FROM entities, ticks,
     LATERAL (SELECT 20 + 5 * sin(extract(epoch FROM t) / 3600 + i) AS v) val
"""

SEED_BINARY_SQL = """
WITH entities AS (
    SELECT 'binary_sensor.synthetic_' || i AS entity_id, i FROM generate_series(1, $1::int) i
),
ticks AS (
    SELECT generate_series(now() - make_interval(days => $2::int), now(), interval '17 minutes')
           AS t
)
INSERT INTO ha_states (time, entity_id, state, state_numeric, attributes, context_id)
SELECT t, entity_id, CASE WHEN (extract(epoch FROM t)::bigint / 1020 + i) % 2 = 0
                          THEN 'on' ELSE 'off' END,
       NULL, '{}'::jsonb, NULL
FROM entities, ticks
"""

CAGG_ORDER = (
    "ha_states_5min",
    "ha_states_hourly",
    "ha_states_daily",
    "ha_state_changes_hourly",
    "ha_state_changes_daily",
)


async def cmd_seed(args: argparse.Namespace) -> int:
    """Build a synthetic database at schema version ``--max-version``."""
    module = load_manager_module()
    cap = args.max_version

    class CappedManager(module.MigrationManager):  # type: ignore[name-defined,misc]
        async def load_migrations(self):  # type: ignore[no-untyped-def]
            return [m for m in await super().load_migrations() if m.version <= cap]

    pool = await asyncpg.create_pool(args.dsn, min_size=1, max_size=1)
    try:
        applied = await CappedManager(pool).migrate()
        print(f"applied {applied} migrations (up to V{cap:03d})")
        async with pool.acquire() as conn:
            await conn.execute(SEED_SQL, args.entities, args.days)
            await conn.execute(SEED_BINARY_SQL, max(1, args.entities // 4), args.days)
            # A handful of exact duplicates, as older versions could write them.
            await conn.execute(
                "INSERT INTO ha_states SELECT * FROM ha_states "
                "WHERE time > now() - interval '1 hour' LIMIT 25"
            )
            await conn.execute(
                "INSERT INTO ha_entity_metadata "
                "(entity_id, domain, is_numeric, first_seen, last_seen) "
                "SELECT DISTINCT entity_id, split_part(entity_id, '.', 1), "
                "entity_id LIKE 'sensor.%', now(), now() FROM ha_states ON CONFLICT DO NOTHING"
            )
            for cagg in CAGG_ORDER:
                if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", cagg):
                    await conn.execute(f"CALL refresh_continuous_aggregate('{cagg}', NULL, NULL)")
            compressed = await conn.fetchval(
                "SELECT count(compress_chunk(c, if_not_compressed => TRUE)) "
                "FROM show_chunks('ha_states', older_than => interval '3 days') c"
            )
            rows = await conn.fetchval("SELECT count(*) FROM ha_states")
        print(f"seeded {rows:,} rows over {args.days} days, compressed {compressed} chunks")
    finally:
        await pool.close()
    return 0


# ── Roles referenced by a dump ───────────────────────────────────────────────

_IDENT = r'(?:"(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_$]*)'
_OWNER_RE = re.compile(rf"OWNER TO ({_IDENT})")
_FOR_ROLE_RE = re.compile(rf"FOR ROLE ({_IDENT})")
_GRANTEES_RE = re.compile(
    r"^(?:GRANT|REVOKE)\b.*?\b(?:TO|FROM) (.+?)"
    r"(?: WITH (?:GRANT|ADMIN) OPTION)?(?: GRANTED BY .*)?;$"
)
_BUILTIN_ROLES = {"postgres", "public"}


def _unquote(ident: str) -> str:
    ident = ident.strip()
    if ident.startswith('"') and ident.endswith('"'):
        return ident[1:-1].replace('""', '"')
    return ident


def roles_in_dump_sql(lines: Any) -> set[str]:
    """Find role names in pg_restore SQL output (schema plus the bgw_job COPY).

    Roles appear as object owners, grantees, default-privilege targets, and in
    the owner column of TimescaleDB's job table, whose regrole type fails to
    load when the role is missing.
    """
    roles: set[str] = set()
    owner_col: int | None = None
    for raw in lines:
        line = raw.rstrip("\n")
        if owner_col is not None:
            if line == "\\.":
                owner_col = None
            else:
                fields = line.split("\t")
                if owner_col < len(fields) and fields[owner_col] != "\\N":
                    roles.add(_unquote(fields[owner_col]))
            continue
        if line.startswith("COPY _timescaledb_config.bgw_job ("):
            cols = [c.strip() for c in line[line.index("(") + 1 : line.index(")")].split(",")]
            owner_col = cols.index("owner") if "owner" in cols else None
            continue
        roles.update(_unquote(m) for m in _OWNER_RE.findall(line))
        roles.update(_unquote(m) for m in _FOR_ROLE_RE.findall(line))
        grant = _GRANTEES_RE.match(line)
        if grant:
            for grantee in grant.group(1).split(","):
                grantee = grantee.strip().removeprefix("GROUP ").strip()
                if re.fullmatch(_IDENT, grantee):
                    roles.add(_unquote(grantee))
    return {r for r in roles if r.lower() not in _BUILTIN_ROLES and not r.startswith("pg_")}


def cmd_roles(_args: argparse.Namespace) -> int:
    """Read pg_restore SQL on stdin and write CREATE ROLE statements to stdout.

    The output goes straight to psql; role names are never shown to the user.
    """
    for role in sorted(roles_in_dump_sql(sys.stdin)):
        quoted = qident(role)
        literal = role.replace("'", "''")
        print(
            "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = "
            f"'{literal}') THEN CREATE ROLE {quoted} NOLOGIN; END IF; END $$;"
        )
    return 0


def main() -> int:
    """Parse arguments and dispatch."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="migrate a cloned database and report")
    run.add_argument("--dsn", required=True)
    run.add_argument("--lock-sample-interval", type=float, default=0.01)

    seed = sub.add_parser("seed", help="build a synthetic database for testing this tool")
    seed.add_argument("--dsn", required=True)
    seed.add_argument("--max-version", type=int, default=7)
    seed.add_argument("--days", type=int, default=10)
    seed.add_argument("--entities", type=int, default=20)

    sub.add_parser("roles", help="CREATE ROLE statements for roles named in dump SQL on stdin")

    args = parser.parse_args()
    if args.command == "roles":
        return cmd_roles(args)
    handler = cmd_run if args.command == "run" else cmd_seed
    return asyncio.run(handler(args))


if __name__ == "__main__":
    sys.exit(main())
