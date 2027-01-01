#!/usr/bin/env bash
# Non-destructive restore drill against a verified AITOS backup directory.
#
# Restores into throwaway, network-isolated containers using copies of the
# backup files. Never starts a container bound to production host ports and
# never modifies the live AITOS stacks.
set -euo pipefail

BACKUP_DIR="${1:?usage: restore_drill_vps.sh <backup-dir>}"
ENV_FILE="${AITOS_ENV_FILE:-/home/aitos/aitos-paper-run-clean/.env}"
WORK="$(mktemp -d /tmp/opencode/aitos-restore-drill.XXXXXX)"

log() { printf '[restore-drill] %s\n' "$*"; }
cleanup() {
    docker rm -f aitos-restore-drill-redis aitos-restore-drill-ch aitos-restore-drill-pg >/dev/null 2>&1 || true
    rm -rf "$WORK"
}
trap cleanup EXIT

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

log "Verifying checksum manifest in ${BACKUP_DIR}"
(cd "$BACKUP_DIR" && sha256sum -c --quiet data.sha256)
python3 - "${BACKUP_DIR}/manifest.json" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1]).parent
manifest = json.loads(pathlib.Path(sys.argv[1]).read_text())
required = {"redis", "clickhouse", "postgres", "neo4j"}
missing = required - set(manifest.get("components", []))
if missing:
    raise SystemExit(f"backup manifest missing required components: {sorted(missing)}")
for relative in ("redis/appendonlydir", "postgres/aitos.dump", "clickhouse", "neo4j"):
    path = root / relative
    if not path.exists() or (path.is_file() and path.stat().st_size == 0):
        raise SystemExit(f"required backup artifact missing or empty: {relative}")
PY

log "Redis: restoring AOF/RDB on a copy in an isolated container"
cp -a "${BACKUP_DIR}/redis/appendonlydir" "${WORK}/appendonlydir"
chmod -R a+rwX "${WORK}/appendonlydir"
docker run -d --name aitos-restore-drill-redis --network none \
    --user "$(id -u):$(id -g)" \
    -v "${WORK}:/data" \
    redis:7.2-alpine redis-server --appendonly yes --requirepass drill-only >/dev/null
for _ in $(seq 1 20); do
    if docker exec aitos-restore-drill-redis redis-cli --no-auth-warning -a drill-only ping 2>/dev/null | grep -q PONG; then
        break
    fi
    sleep 1
done
REDIS_KEYS="$(docker exec aitos-restore-drill-redis redis-cli --no-auth-warning -a drill-only DBSIZE)"
log "Redis restored keys=${REDIS_KEYS}"
[ "$REDIS_KEYS" -gt 0 ]

log "Redis: partial-write AOF recovery test on a throwaway copy"
cp "${BACKUP_DIR}/redis/appendonlydir/"*.incr.aof "${WORK}/partial.incr.aof"
chmod u+w "${WORK}/partial.incr.aof"
printf 'CORRUPT_TAIL_PARTIAL_WRITE' >> "${WORK}/partial.incr.aof"
docker run --rm --network none --user "$(id -u):$(id -g)" \
    -v "${WORK}:/check" redis:7.2-alpine \
    sh -c 'echo y | redis-check-aof --fix /check/partial.incr.aof >/dev/null; redis-check-aof /check/partial.incr.aof >/dev/null'
log "Redis partial-write repair on copy succeeded"

log "PostgreSQL: validating and restoring custom-format dump in isolation"
docker run --rm --network none --user "$(id -u):$(id -g)" \
    -v "${BACKUP_DIR}/postgres:/dump:ro" postgres:16-alpine \
    pg_restore -l /dump/aitos.dump > "${WORK}/pg-catalog.txt"
grep -q 'TABLE' "${WORK}/pg-catalog.txt"
docker run -d --name aitos-restore-drill-pg --network none \
    -e POSTGRES_USER=drill -e POSTGRES_PASSWORD=drill-only \
    -e POSTGRES_DB=aitos_oms postgres:16-alpine >/dev/null
for _ in $(seq 1 30); do
    if docker exec aitos-restore-drill-pg pg_isready -U drill -d aitos_oms >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
docker exec -i aitos-restore-drill-pg pg_restore -U drill -d aitos_oms \
    --no-owner --no-privileges < "${BACKUP_DIR}/postgres/aitos.dump"
PG_TABLES="$(docker exec aitos-restore-drill-pg psql -U drill -d aitos_oms -Atc \
    "SELECT count(*) FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog','information_schema')")"
log "PostgreSQL restored tables=${PG_TABLES}"
[ "${PG_TABLES}" -gt 0 ]

CH_BACKUP="$(find "${BACKUP_DIR}/clickhouse" -mindepth 1 -maxdepth 1 -type d -name 'aitos_*' | head -1 || true)"
[ -n "$CH_BACKUP" ] || { log "ERROR: ClickHouse backup artifact missing"; exit 1; }
if [ -n "$CH_BACKUP" ]; then
    CH_ID="$(basename "$CH_BACKUP")"
    log "ClickHouse: RESTORE on isolated container (${CH_ID})"
    cp -a "$CH_BACKUP" "${WORK}/${CH_ID}"
    chmod a+rx "$WORK"
    chmod -R a+rX "${WORK}/${CH_ID}"
    docker run -d --name aitos-restore-drill-ch --network none \
        -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
        -v "${WORK}:/var/lib/clickhouse/backups" \
        clickhouse/clickhouse-server:24.3-alpine >/dev/null
    for _ in $(seq 1 30); do
        if docker exec aitos-restore-drill-ch clickhouse-client --query 'SELECT 1' >/dev/null 2>&1; then
            break
        fi
        sleep 1
    done
    docker exec aitos-restore-drill-ch clickhouse-client \
        --query "RESTORE DATABASE aitos FROM File('${CH_ID}')"
    CH_TABLES="$(docker exec aitos-restore-drill-ch clickhouse-client \
        --query "SELECT count() FROM system.tables WHERE database='aitos'")"
    log "ClickHouse restored tables=${CH_TABLES}"
    [ "$CH_TABLES" -gt 0 ]
fi

log "RESTORE DRILL PASSED (Redis, PostgreSQL, ClickHouse and Neo4j artifacts verified)"
