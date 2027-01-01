#!/usr/bin/env bash
# Non-destructive, verified backup of AITOS authoritative data on the staging VPS.
#
# Produces a timestamped, checksummed backup directory containing:
#   - Redis: consistent RDB dump + AOF manifest/incr files, integrity-checked on copies
#   - ClickHouse: native BACKUP of the `aitos` database (consistent part snapshot)
#   - PostgreSQL: custom-format pg_dump when a local OMS instance is available
#   - Neo4j: database/transaction/dbms file copy (community-edition file-level copy)
#
# No production data is deleted, no live database is repaired, and no credentials
# are printed. Retention removes only directories previously created by this script.
set -euo pipefail

AITOS_BACKUP_ROOT="${AITOS_BACKUP_ROOT:-/home/aitos/aitos-backups}"
ENV_FILE="${AITOS_ENV_FILE:-/home/aitos/aitos-paper-run-clean/.env}"
RETENTION_DAYS="${AITOS_BACKUP_RETENTION_DAYS:-14}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
DEST="${AITOS_BACKUP_ROOT}/${STAMP}"

REDIS_CONTAINER="${AITOS_REDIS_CONTAINER:-aitos-paper-run-redis}"
CH_CONTAINER="${AITOS_CLICKHOUSE_CONTAINER:-aitos-paper-run-clickhouse}"
NEO4J_CONTAINER="${AITOS_NEO4J_CONTAINER:-aitos-paper-run-neo4j}"
PG_CONTAINER="${AITOS_POSTGRES_CONTAINER:-aitos-paper-run-postgres}"
BACKED_UP_COMPONENTS=()

log() { printf '[backup %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }

load_env() {
    # Source only KEY=VALUE lines; values stay in this process environment.
    set -a
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +a
}

require_container() {
    if ! docker inspect "$1" >/dev/null 2>&1; then
        log "ERROR: required backup container $1 is not present"
        return 1
    fi
    if [ "$(docker inspect -f '{{.State.Running}}' "$1")" != "true" ]; then
        log "ERROR: required backup container $1 is not running"
        return 1
    fi
    return 0
}

backup_redis() {
    require_container "$REDIS_CONTAINER" || return 0
    mkdir -p "${DEST}/redis"
    local tmp_rdb="/data/.aitos-backup-${STAMP}.rdb"
    log "Redis: triggering BGSAVE on copy"
    docker exec "$REDIS_CONTAINER" redis-cli --no-auth-warning -a "$REDIS_PASSWORD" --rdb "$tmp_rdb" >/dev/null
    docker cp "${REDIS_CONTAINER}:${tmp_rdb}" "${DEST}/redis/dump.rdb"
    docker exec "$REDIS_CONTAINER" rm -f "$tmp_rdb"
    docker cp "${REDIS_CONTAINER}:/data/appendonlydir" "${DEST}/redis/appendonlydir"

    log "Redis: verifying RDB and AOF on backup copies (never touching live data)"
    # redis-check-aof requires writable files, so give it only the copied backup
    # directory (never the live /data volume) and run as the current user.
    chmod -R u+rwX "${DEST}/redis"
    docker run --rm --network none \
        --user "$(id -u):$(id -g)" \
        -v "${DEST}/redis:/check" redis:7.2-alpine \
        sh -c '
            set -e
            redis-check-rdb /check/dump.rdb >/dev/null
            for f in /check/appendonlydir/*.base.rdb; do
                [ -e "$f" ] || continue
                redis-check-rdb "$f" >/dev/null
            done
            for f in /check/appendonlydir/*.incr.aof; do
                [ -e "$f" ] || continue
                redis-check-aof "$f" >/dev/null
            done
        '
    log "Redis: integrity check passed"
    BACKED_UP_COMPONENTS+=(redis)
}

backup_clickhouse() {
    require_container "$CH_CONTAINER" || return 0
    mkdir -p "${DEST}/clickhouse"
    local backup_id="aitos_${STAMP}"
    local ch_user="${CLICKHOUSE_USER:-default}"
    local ch_pass="${CLICKHOUSE_PASSWORD:-}"
    log "ClickHouse: BACKUP DATABASE aitos TO File('${backup_id}')"
    local query_result
    query_result="$(docker exec "$CH_CONTAINER" clickhouse-client \
        --user "$ch_user" --password "$ch_pass" \
        --query "BACKUP DATABASE aitos TO File('${backup_id}')")"
    case "$query_result" in
        *BACKUP_CREATED*) ;;
        *) log "ERROR: ClickHouse backup did not complete: ${query_result}"; return 1 ;;
    esac
    # Stream via tar: docker cp can fail on containers with file bind-mounts.
    docker exec "$CH_CONTAINER" tar -C /var/lib/clickhouse/backups -cf - "$backup_id" \
        | tar -C "${DEST}/clickhouse" -xf -
    # Remove only the temporary in-container backup created by this script.
    docker exec "$CH_CONTAINER" rm -rf "/var/lib/clickhouse/backups/${backup_id}"
    log "ClickHouse: backup copied and container staging removed"
    BACKED_UP_COMPONENTS+=(clickhouse)
}

backup_postgres() {
    require_container "$PG_CONTAINER" || return 0
    mkdir -p "${DEST}/postgres"
    local pg_user="${POSTGRES_USER:-aitos_oms}"
    local pg_db="${POSTGRES_DB:-aitos_oms}"
    log "PostgreSQL: pg_dump -Fc ${pg_db}"
    docker exec -e "PGPASSWORD=${POSTGRES_PASSWORD:-}" "$PG_CONTAINER" \
        pg_dump -U "$pg_user" -d "$pg_db" -Fc -f "/tmp/aitos-pg-${STAMP}.dump"
    docker cp "${PG_CONTAINER}:/tmp/aitos-pg-${STAMP}.dump" "${DEST}/postgres/aitos.dump"
    docker exec "$PG_CONTAINER" rm -f "/tmp/aitos-pg-${STAMP}.dump"
    test -s "${DEST}/postgres/aitos.dump"
    docker run --rm --network none --user "$(id -u):$(id -g)" \
        -v "${DEST}/postgres:/dump:ro" postgres:16-alpine \
        pg_restore -l /dump/aitos.dump >/dev/null
    log "PostgreSQL: custom-format dump integrity check passed"
    BACKED_UP_COMPONENTS+=(postgres)
}

backup_neo4j() {
    require_container "$NEO4J_CONTAINER" || return 0
    mkdir -p "${DEST}/neo4j"
    log "Neo4j: file-level copy of databases/transactions/dbms"
    docker exec "$NEO4J_CONTAINER" tar -C /data -cf - databases transactions dbms \
        | tar -C "${DEST}/neo4j" -xf -
    BACKED_UP_COMPONENTS+=(neo4j)
}

finalize() {
    (cd "$DEST" && find . -type f ! -name data.sha256 ! -name manifest.json -print0 | sort -z | xargs -0 sha256sum > data.sha256)
    (cd "$DEST" && sha256sum -c --quiet data.sha256)
    [ "${#BACKED_UP_COMPONENTS[@]}" -eq 4 ] || {
        log "ERROR: expected all four authoritative components, got: ${BACKED_UP_COMPONENTS[*]:-none}"
        return 1
    }
    local components_json
    printf -v components_json '"%s",' "${BACKED_UP_COMPONENTS[@]}"
    components_json="[ ${components_json%,} ]"
    cat > "${DEST}/manifest.json" <<EOF
{
  "backup_id": "${STAMP}",
  "created_at_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "host": "$(hostname)",
  "components": ${components_json},
  "rpo_seconds": {"redis": 1, "clickhouse": "per-backup", "postgres": "per-backup", "neo4j": "per-backup"},
  "rto_minutes_target": 30,
  "integrity": "sha256sum -c passed"
}
EOF
    log "Verified backup ready: ${DEST}"
}

prune() {
    # Only remove our own timestamped directories older than retention.
    find "$AITOS_BACKUP_ROOT" -mindepth 1 -maxdepth 1 -type d \
        -name '20??????T??????Z' -mtime "+${RETENTION_DAYS}" \
        -print -exec rm -rf {} +
}

main() {
    load_env
    mkdir -p "$AITOS_BACKUP_ROOT"
    local lock="${AITOS_BACKUP_ROOT}/.backup.lock"
    exec 9>"$lock"
    if ! flock -n 9; then
        log "Another backup is running; exiting"
        exit 0
    fi
    backup_redis
    backup_clickhouse
    backup_postgres
    backup_neo4j
    finalize
    prune
}

main "$@"
