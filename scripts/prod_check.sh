#!/usr/bin/env bash
# Apply this checkout's migrations to a restored copy of the production DB.
#
# Local, manual check. Never run it in CI. See docs/PROD_CHECK.md.
#
#   scripts/prod_check.sh run <dump>              # make prod-check DUMP=<dump>
#   scripts/prod_check.sh synthetic-dump <out>    # make prod-check-synthetic-dump OUT=<out>
#   scripts/prod_check.sh down                    # remove a container kept with KEEP=1
#
# Environment:
#   KEEP=1           keep the container and the restored template between runs
#   KEEP_CLONE=1     keep this run's cloned database too (implies KEEP=1)
#   FORCE_RESTORE=1  restore the template again even if it matches the dump
#   RESTORE_JOBS=N   pg_restore --jobs (default 1)
#   PORT=N           host port, bound to 127.0.0.1 (default 55432)
#   NAME=...         container name (default ha-tsdb-prod-check)
#   PG_EXTRA_ARGS    extra "-c key=value" server args, e.g. to mirror production
#   MIGRATE_AS=...   owner (default): run migrations as the role owning schema_migrations;
#                    owner-superuser: same role, made a superuser; superuser: as postgres
#   PYTHON=...       interpreter with asyncpg (default .venv/bin/python)
#
# Privacy: nothing here prints row contents. pg_restore's own log stays inside
# the container (it can quote rows from COPY errors); only error counts are shown.
set -euo pipefail

IMAGE="timescale/timescaledb-ha:pg18.7-ts2.32.3"
NAME="${NAME:-ha-tsdb-prod-check}"
PORT="${PORT:-55432}"
LABEL="ha-tsdb-prod-check"
TEMPLATE_DB="prodcheck_template"
RESTORE_JOBS="${RESTORE_JOBS:-1}"
KEEP_CLONE="${KEEP_CLONE:-0}"
KEEP="${KEEP:-0}"
[[ "$KEEP_CLONE" == "1" ]] && KEEP=1
FORCE_RESTORE="${FORCE_RESTORE:-0}"
PG_EXTRA_ARGS="${PG_EXTRA_ARGS:-}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
PYTHON="${PYTHON:-$REPO_ROOT/.venv/bin/python}"

log() { printf '\033[36m==>\033[0m %s\n' "$*" >&2; }
die() { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }

refuse_ci() {
    if [[ -n "${CI:-}" || -n "${GITHUB_ACTIONS:-}" ]]; then
        die "prod-check is a local, manual check and must not run in CI"
    fi
}

abspath() { (cd "$(dirname "$1")" && printf '%s/%s\n' "$(pwd -P)" "$(basename "$1")"); }

file_marker() {
    local size mtime
    size=$(wc -c <"$1" | tr -d ' ')
    mtime=$(stat -f %m "$1" 2>/dev/null || stat -c %Y "$1")
    printf '%s size=%s mtime=%s' "$(basename "$1")" "$size" "$mtime"
}

# Refuse a path inside the repo unless git ignores it.
check_outside_repo() {
    local path="$1"
    case "$path" in
        "$REPO_ROOT"/*)
            git -C "$REPO_ROOT" check-ignore -q "$path" \
                || die "$path is inside the repo and not gitignored; keep dumps in .prod-dumps/ or outside the repo"
            ;;
    esac
}

psql_c() {  # psql_c <db> <sql>
    docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$CTR" psql -U postgres -X -q -A -t -v ON_ERROR_STOP=1 -d "$1" -c "$2"
}

container_password() {
    docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$CTR" \
        | sed -n 's/^POSTGRES_PASSWORD=//p'
}

wait_ready() {
    local i
    for i in $(seq 1 120); do
        # TCP check: the entrypoint's init-time server only listens on the socket.
        if docker exec "$CTR" pg_isready -q -h 127.0.0.1 -U postgres 2>/dev/null; then
            return 0
        fi
        sleep 1
    done
    die "container $CTR did not become ready"
}

# start_container <name> <port>
start_container() {
    CTR="$1"
    local port="$2"
    if docker inspect "$CTR" >/dev/null 2>&1; then
        [[ "$(docker inspect -f "{{index .Config.Labels \"$LABEL\"}}" "$CTR")" == "1" ]] \
            || die "a container named $CTR exists and was not made by this script"
        [[ "$(docker inspect -f '{{.Config.Image}}' "$CTR")" == "$IMAGE" ]] \
            || die "container $CTR uses another image; run 'scripts/prod_check.sh down' first"
        log "reusing container $CTR"
        docker start "$CTR" >/dev/null
    else
        log "starting $CTR ($IMAGE) on 127.0.0.1:$port"
        local password
        password="$(openssl rand -hex 16)"
        # Background workers are off so no refresh/compression job changes the
        # counts between the before and after snapshots.
        # shellcheck disable=SC2086
        docker run -d --name "$CTR" --label "$LABEL=1" \
            -p "127.0.0.1:$port:5432" \
            -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD="$password" \
            -e PGDATA=/home/postgres/pgdata/data \
            "$IMAGE" postgres \
            -c shared_preload_libraries=timescaledb \
            -c timescaledb.telemetry_level=off \
            -c timescaledb.max_background_workers=0 \
            -c log_lock_waits=on \
            $PG_EXTRA_ARGS >/dev/null
    fi
    wait_ready
}

remove_container() {
    log "removing container $1"
    docker rm -f -v "$1" >/dev/null 2>&1 || true
}

restore_template() {
    local dump="$1" marker current
    marker="$(file_marker "$dump")"
    current="$(psql_c postgres "SELECT shobj_description(oid, 'pg_database') FROM pg_database WHERE datname = '$TEMPLATE_DB'")"
    if [[ "$current" == "$marker" && "$FORCE_RESTORE" != "1" ]]; then
        log "template $TEMPLATE_DB already holds $marker, skipping restore"
        return 0
    fi
    if [[ -n "$(psql_c postgres "SELECT 1 FROM pg_database WHERE datname = '$TEMPLATE_DB'")" ]]; then
        log "dropping stale template"
        psql_c postgres "ALTER DATABASE $TEMPLATE_DB WITH IS_TEMPLATE false ALLOW_CONNECTIONS true" >/dev/null
        psql_c postgres "DROP DATABASE $TEMPLATE_DB WITH (FORCE)" >/dev/null
    fi

    log "restoring $(basename "$dump") into $TEMPLATE_DB"
    local started=$SECONDS
    psql_c postgres "CREATE DATABASE $TEMPLATE_DB" >/dev/null
    psql_c "$TEMPLATE_DB" "CREATE EXTENSION IF NOT EXISTS timescaledb" >/dev/null
    psql_c "$TEMPLATE_DB" "SELECT timescaledb_pre_restore()" >/dev/null
    docker cp "$dump" "$CTR:/tmp/prodcheck.dump" >/dev/null
    docker exec -u root "$CTR" chmod 644 /tmp/prodcheck.dump

    # Create the roles the dump refers to (as NOLOGIN, no password), so objects keep
    # their production owners and TimescaleDB's job table, whose owner column is a
    # regrole, loads. The SQL goes straight from pg_restore to psql; nothing is printed.
    docker exec "$CTR" sh -c "pg_restore --schema-only -f - /tmp/prodcheck.dump; \
        pg_restore --data-only -n _timescaledb_config -t bgw_job -f - /tmp/prodcheck.dump" \
        2>/dev/null \
        | "$PYTHON" "$REPO_ROOT/scripts/prod_check.py" roles \
        | docker exec -i "$CTR" psql -U postgres -X -q -v ON_ERROR_STOP=1 -d postgres >/dev/null
    log "roles from the dump: $(psql_c postgres "SELECT count(*) FROM pg_roles WHERE rolname !~ '^pg_' AND rolname <> 'postgres'")"

    local rc=0
    docker exec "$CTR" sh -c \
        "pg_restore -U postgres -d $TEMPLATE_DB --jobs=$RESTORE_JOBS \
         /tmp/prodcheck.dump >/tmp/prodcheck-restore.log 2>&1" || rc=$?
    docker exec -u root "$CTR" rm -f /tmp/prodcheck.dump
    psql_c "$TEMPLATE_DB" "SELECT timescaledb_post_restore()" >/dev/null

    local errors warnings
    errors="$(docker exec "$CTR" grep -c '^pg_restore: error:' /tmp/prodcheck-restore.log || true)"
    warnings="$(docker exec "$CTR" grep -c '^pg_restore: warning:' /tmp/prodcheck-restore.log || true)"
    log "restore took $((SECONDS - started))s, exit=$rc, errors=$errors, warnings=$warnings"
    if [[ "$errors" != "0" ]]; then
        printf '  pg_restore reported errors. Its log can quote row data, so it is not printed.\n' >&2
        printf '  Re-run with KEEP=1 and read it yourself: docker exec %s cat /tmp/prodcheck-restore.log\n' "$CTR" >&2
        [[ "${ALLOW_RESTORE_ERRORS:-0}" == "1" ]] \
            || die "restore failed; set ALLOW_RESTORE_ERRORS=1 to continue anyway"
    fi

    psql_c postgres "COMMENT ON DATABASE $TEMPLATE_DB IS '$marker'" >/dev/null
    # No connections to the template, so CREATE DATABASE ... TEMPLATE never waits.
    psql_c postgres "ALTER DATABASE $TEMPLATE_DB WITH IS_TEMPLATE true ALLOW_CONNECTIONS false" >/dev/null
}

CLONE_DB=""
cleanup_run() {
    local rc=$?
    if [[ -n "$CLONE_DB" && "$KEEP_CLONE" != "1" ]]; then
        psql_c postgres "DROP DATABASE IF EXISTS $CLONE_DB WITH (FORCE)" >/dev/null 2>&1 || true
    fi
    if [[ "$KEEP" == "1" ]]; then
        log "kept container $CTR (127.0.0.1:$PORT) and template $TEMPLATE_DB"
        [[ -n "$CLONE_DB" && "$KEEP_CLONE" == "1" ]] && log "kept clone database $CLONE_DB"
        log "remove it with: scripts/prod_check.sh down"
    else
        remove_container "$CTR"
    fi
    exit "$rc"
}

cmd_run() {
    local dump="${1:-}"
    [[ -n "$dump" ]] || die "usage: make prod-check DUMP=<path to pg_dump -Fc file>"
    [[ -f "$dump" ]] || die "dump not found: $dump"
    dump="$(abspath "$dump")"
    check_outside_repo "$dump"
    [[ -x "$PYTHON" ]] || die "python not found at $PYTHON (run 'make install' or set PYTHON=)"
    case "${MIGRATE_AS:-owner}" in
        owner|owner-superuser|superuser) ;;
        *) die "MIGRATE_AS must be owner, owner-superuser or superuser" ;;
    esac

    start_container "$NAME" "$PORT"
    trap cleanup_run EXIT
    restore_template "$dump"

    CLONE_DB="prodcheck_run_$(date +%Y%m%d_%H%M%S)"
    log "cloning $TEMPLATE_DB into $CLONE_DB"
    local started=$SECONDS
    # FILE_COPY copies the files directly; the default (WAL_LOG) also writes the
    # whole database to WAL (for a 6 GB copy: ~42 minutes, against ~19).
    psql_c postgres "CREATE DATABASE $CLONE_DB TEMPLATE $TEMPLATE_DB STRATEGY FILE_COPY" >/dev/null
    log "clone took $((SECONDS - started))s"

    # Run migrations as the role that applied the earlier ones (the integration's
    # database user in production), not as a superuser, so permission problems
    # show up here. MIGRATE_AS=owner-superuser makes that role a superuser first
    # (matching a production user that is one); MIGRATE_AS=superuser uses postgres.
    local password user=postgres owner mode="${MIGRATE_AS:-owner}"
    password="$(container_password)"
    owner="$(psql_c "$CLONE_DB" "SELECT t.tableowner FROM pg_tables t WHERE t.schemaname = 'public' AND t.tablename = 'schema_migrations' AND t.tableowner <> 'postgres'")"
    if [[ -n "$owner" && "$mode" != "superuser" ]]; then
        local attrs="LOGIN NOSUPERUSER"
        [[ "$mode" == "owner-superuser" ]] && attrs="LOGIN SUPERUSER"
        printf '%s\n' "ALTER ROLE :\"r\" $attrs PASSWORD :'pw';" \
            | docker exec -i "$CTR" psql -U postgres -X -q -v ON_ERROR_STOP=1 -d postgres \
                -v r="$owner" -v pw="$password" >/dev/null
        # pg_dump does not record the database owner. Make the role own the clone, as
        # it most likely owns the production database (since PostgreSQL 15 only the
        # owner may create tables in schema public by default).
        printf '%s\n' "ALTER DATABASE :\"db\" OWNER TO :\"r\";" \
            | docker exec -i "$CTR" psql -U postgres -X -q -v ON_ERROR_STOP=1 -d postgres \
                -v r="$owner" -v db="$CLONE_DB" >/dev/null
        user="$owner"
    fi

    log "checkout: $(git -C "$REPO_ROOT" rev-parse --abbrev-ref HEAD) @ $(git -C "$REPO_ROOT" rev-parse --short HEAD)"
    PGUSER="$user" PGPASSWORD="$password" "$PYTHON" "$REPO_ROOT/scripts/prod_check.py" run \
        --dsn "postgresql://127.0.0.1:$PORT/$CLONE_DB"
}

cmd_synthetic_dump() {
    local out="${1:-}"
    [[ -n "$out" ]] || die "usage: make prod-check-synthetic-dump OUT=<path>"
    mkdir -p "$(dirname "$out")"
    out="$(abspath "$out")"
    check_outside_repo "$out"
    [[ -x "$PYTHON" ]] || die "python not found at $PYTHON (run 'make install' or set PYTHON=)"

    local port=$((PORT + 1))
    start_container "$NAME-synth" "$port"
    trap 'remove_container "$CTR"' EXIT
    # Like production, the data belongs to an ordinary role, not to postgres.
    local password
    password="$(container_password)"
    psql_c postgres "CREATE ROLE ha_writer LOGIN PASSWORD '$password'" >/dev/null
    psql_c postgres "CREATE DATABASE homeassistant OWNER ha_writer" >/dev/null
    "$PYTHON" "$REPO_ROOT/scripts/prod_check.py" seed \
        --dsn "postgresql://ha_writer:$password@127.0.0.1:$port/homeassistant" \
        --max-version "${MAX_VERSION:-7}" --days "${DAYS:-10}"
    docker exec "$CTR" pg_dump -U postgres -Fc -d homeassistant -f /tmp/synthetic.dump 2>/dev/null
    docker cp "$CTR:/tmp/synthetic.dump" "$out" >/dev/null
    log "wrote $out ($(wc -c <"$out" | tr -d ' ') bytes)"
}

cmd_down() {
    CTR="$NAME"
    for c in "$NAME" "$NAME-synth"; do
        if docker inspect "$c" >/dev/null 2>&1; then
            [[ "$(docker inspect -f "{{index .Config.Labels \"$LABEL\"}}" "$c")" == "1" ]] \
                || die "container $c was not made by this script; leaving it alone"
            remove_container "$c"
        fi
    done
}

refuse_ci
case "${1:-}" in
    run) shift; cmd_run "$@" ;;
    synthetic-dump) shift; cmd_synthetic_dump "$@" ;;
    down) cmd_down ;;
    *) die "usage: $0 {run <dump>|synthetic-dump <out>|down}" ;;
esac
