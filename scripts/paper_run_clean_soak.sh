#!/usr/bin/env bash
# Timed smoke/soak observation for the paper-run-clean VPS stack.
# Read-only: samples health, container state, restarts and resource usage.
set -euo pipefail

DURATION_SECONDS="${AITOS_SOAK_DURATION_SECONDS:-300}"
INTERVAL_SECONDS="${AITOS_SOAK_INTERVAL_SECONDS:-30}"
HEALTH_URL="${AITOS_SOAK_HEALTH_URL:-http://127.0.0.1:18092/health}"
OUT="${AITOS_SOAK_OUTPUT:-/home/aitos/aitos-paper-run-clean/soak-$(date -u +%Y%m%dT%H%M%SZ).jsonl}"
COMPOSE_DIR="${AITOS_SOAK_COMPOSE_DIR:-/home/aitos/aitos-paper-run-clean}"

CONTAINERS=(
    aitos-paper-run
    aitos-paper-run-redis
    aitos-paper-run-clickhouse
    aitos-paper-run-neo4j
)

deadline=$(( $(date +%s) + DURATION_SECONDS ))
degraded=0
: > "$OUT"
echo "soak_output=$OUT duration=${DURATION_SECONDS}s interval=${INTERVAL_SECONDS}s"

while [ "$(date +%s)" -lt "$deadline" ]; do
    stamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    http_code="$(curl -sS --max-time 10 -o "${OUT}.tmp" -w '%{http_code}' "$HEALTH_URL" || true)"
    if [ "$http_code" = "200" ]; then
        python3 -c '
import json, sys
d = json.load(open(sys.argv[1]))
mods = {m["module_id"]: m["details"] for m in d.get("modules", [])}
eb = mods.get("event-bus", {})
contention = eb.get("runtime_contention", {}).get("event_loop", {})
consumer = eb.get("consumer", {})
publisher = eb.get("publisher", {})
scanner = mods.get("opportunity-scanner", {}).get("scan_runtime", {})
attribution = mods.get("opportunity-scanner", {}).get("decision_outcome_ledger", {})
persistence = mods.get("market-os-persistence", {})
print(json.dumps({
    "http_code": 200,
    "status": d.get("status"),
    "snapshot_age_seconds": d.get("snapshot_age_seconds"),
    "startup_ready": d.get("startup_ready"),
    "event_loop_p50_ms": contention.get("p50_ms"),
    "event_loop_p95_ms": contention.get("p95_ms"),
    "event_loop_max_ms": contention.get("max_ms"),
    "event_loop_over_100ms": contention.get("over_100ms"),
    "semaphore_wait_p95_ms": consumer.get("semaphore_wait", {}).get("p95"),
    "publisher_p95_ms": publisher.get("total_latency", {}).get("p95"),
    "scanner_batches": scanner.get("batches"),
    "scanner_timeouts": scanner.get("timeouts"),
    "scanner_symbol_p95_ms": scanner.get("symbol_execution", {}).get("p95_ms"),
    "scanner_workers": scanner.get("cpu_allocation", {}).get("scanner_workers"),
    "pending_attribution": attribution.get("unresolved_total"),
    "persistence_errors": persistence.get("errors"),
    "redis_aof_status": eb.get("redis_persistence", {}).get("aof_last_write_status"),
}, sort_keys=True))
' "${OUT}.tmp"
    else
        degraded=$(( degraded + 1 ))
        printf '{"http_code":%s,"status":"degraded_probe"}' "${http_code:-000}"
    fi > "${OUT}.sample"
    printf '{"sampled_at_utc":"%s",%s\n' "$stamp" "$(sed 's/^{//' "${OUT}.sample")" >> "$OUT"
    for name in "${CONTAINERS[@]}"; do
        docker inspect -f "{{.Name}} status={{.State.Status}} restarts={{.RestartCount}} oom={{.State.OOMKilled}} health={{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}" "$name"
    done
    docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' "${CONTAINERS[@]}"
    rm -f "${OUT}.tmp"
    remaining=$(( deadline - $(date +%s) ))
    [ "$remaining" -le 0 ] && break
    sleep "$(( INTERVAL_SECONDS < remaining ? INTERVAL_SECONDS : remaining ))"
done
echo "soak_complete=$OUT degraded_probes=$degraded"
[ "$degraded" -eq 0 ]
