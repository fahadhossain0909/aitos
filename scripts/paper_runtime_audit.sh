#!/usr/bin/env bash
set -euo pipefail

HEALTH_URL="${AITOS_HEALTH_URL:-http://127.0.0.1:8092/health?compact=market-data}"
METRICS_URL="${AITOS_METRICS_URL:-http://127.0.0.1:8092/metrics}"
MAX_LOG_MB="${AITOS_MAX_LOG_MB:-512}"
MIN_DISK_FREE_GB="${AITOS_MIN_DISK_FREE_GB:-10}"
DATA_ROOT="${AITOS_DATA_ROOT:-/mnt/aitos-data}"
DIAGNOSTIC_LOG_MINUTES="${AITOS_DIAGNOSTIC_LOG_MINUTES:-30}"
REDIS_MEMORY_WARN_PCT="${REDIS_MEMORY_WARN_PCT:-85}"
REDIS_MEMORY_BLOCK_PCT="${REDIS_MEMORY_BLOCK_PCT:-95}"
REDIS_PASSWORD="${REDIS_PASSWORD:-$(sed -n 's/^REDIS_PASSWORD=//p' .env 2>/dev/null | tail -n 1)}"
export REDISCLI_AUTH="$REDIS_PASSWORD"

PAPER_CONTAINER="${AITOS_PAPER_CONTAINER:-aitos-paper}"
REDIS_CONTAINER="${AITOS_REDIS_CONTAINER:-aitos-redis}"
CLICKHOUSE_CONTAINER="${AITOS_CLICKHOUSE_CONTAINER:-aitos-clickhouse}"
NEO4J_CONTAINER="${AITOS_NEO4J_CONTAINER:-aitos-neo4j}"
if [[ -n "${AITOS_REQUIRED_CONTAINERS:-}" ]]; then
  read -r -a REQUIRED_CONTAINERS <<< "$AITOS_REQUIRED_CONTAINERS"
else
  REQUIRED_CONTAINERS=(
    "$REDIS_CONTAINER"
    "$CLICKHOUSE_CONTAINER"
    "$NEO4J_CONTAINER"
    "$PAPER_CONTAINER"
    "${AITOS_LEARNING_CONTAINER:-aitos-learning}"
    "${AITOS_STORAGE_MAINTENANCE_CONTAINER:-aitos-storage-maintenance}"
  )
fi
ALLOWED_EXITED_PATTERNS=(clickhouse-init aitos-backtest aitos-live)
blockers=0

is_allowed_exited() {
  local name="$1" pattern
  for pattern in "${ALLOWED_EXITED_PATTERNS[@]}"; do
    case "$name" in *"$pattern"*) return 0;; esac
  done
  return 1
}

printf '=== AITOS Paper Runtime Audit ===\n'
printf 'UTC: %s\n\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"

if ! command -v docker >/dev/null 2>&1; then
  echo 'BLOCKER: Docker is not installed.'
  blockers=$((blockers + 1))
else
  echo '--- Docker containers ---'
  docker ps -a --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}'
  echo
  echo '--- Container resource usage ---'
  docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\\t{{.BlockIO}}\\t{{.NetIO}}' 2>/dev/null || true
  echo

  echo '--- Redis memory / retention diagnostics ---'
  if docker inspect "$REDIS_CONTAINER" >/dev/null 2>&1; then
    if [ -z "$REDIS_PASSWORD" ]; then
      echo 'BLOCKER: REDIS_PASSWORD is missing from the staging environment.'
      blockers=$((blockers + 1))
    else
      redis_ping="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli PING 2>/dev/null || true)"
      if [ "$redis_ping" != "PONG" ]; then
        echo 'BLOCKER: Redis authentication/health check failed.'
        blockers=$((blockers + 1))
      else
        echo 'Redis authentication: PASS'
      fi
    fi
    redis_info="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli INFO memory 2>/dev/null || true)"
    redis_stats="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli INFO stats 2>/dev/null || true)"
    redis_config="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli CONFIG GET maxmemory maxmemory-policy appendonly appendfsync 2>/dev/null || true)"
    redis_keyspace="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli INFO keyspace 2>/dev/null || true)"
    printf '%s\n' "$redis_info" | grep -E '^(used_memory:|used_memory_human:|used_memory_rss:|used_memory_rss_human:|used_memory_peak:|used_memory_peak_human:|maxmemory:|maxmemory_human:|mem_fragmentation_ratio:)' || true
    printf '%s\n' "$redis_stats" | grep -E '^(instantaneous_ops_per_sec:|total_commands_processed:|evicted_keys:|expired_keys:|keyspace_hits:|keyspace_misses:)' || true
    printf '%s\n' "$redis_config" || true
    printf '%s\n' "$redis_keyspace" | grep '^db[0-9]' || true

    maxmemory_bytes="$(printf '%s\n' "$redis_info" | awk -F: '$1=="maxmemory" {print $2+0; exit}')"
    used_memory_bytes="$(printf '%s\n' "$redis_info" | awk -F: '$1=="used_memory" {print $2+0; exit}')"
    if [ "${maxmemory_bytes:-0}" -gt 0 ]; then
      used_pct="$(awk -v u="$used_memory_bytes" -v m="$maxmemory_bytes" 'BEGIN{printf "%.2f", (u/m)*100}')"
      echo "Redis used_memory/maxmemory: ${used_pct}%"
      if awk -v p="$used_pct" -v b="$REDIS_MEMORY_BLOCK_PCT" 'BEGIN{exit !(p>=b)}'; then
        echo "BLOCKER: Redis memory usage >= ${REDIS_MEMORY_BLOCK_PCT}% of maxmemory"
        blockers=$((blockers + 1))
      elif awk -v p="$used_pct" -v w="$REDIS_MEMORY_WARN_PCT" 'BEGIN{exit !(p>=w)}'; then
        echo "WARNING: Redis memory usage >= ${REDIS_MEMORY_WARN_PCT}% of maxmemory"
      else
        echo "Redis memory usage below warning threshold (${REDIS_MEMORY_WARN_PCT}%)."
      fi
    else
      echo 'Redis maxmemory: unlimited (maxmemory=0); memory percentage check not applicable.'
    fi

    echo 'Redis stream length inventory (actual stored entries):'
    for pattern in 'stream:market.orderbook.*' 'stream:market.liquidity.*' 'stream:market.live_state.*' 'stream:dlq'; do
      found=0
      while IFS= read -r key; do
        [ -n "$key" ] || continue
        found=1
        length="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli XLEN "$key" 2>/dev/null || echo '?')"
        printf '  %-70s XLEN=%s\n' "$key" "$length"
      done < <(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli --raw --scan --pattern "$pattern" 2>/dev/null || true)
      [ "$found" -eq 1 ] || echo "  pattern=$pattern -> no keys"
    done

    echo 'Redis consumer-group pending inventory:'
    while IFS= read -r key; do
      [ -n "$key" ] || continue
      groups="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli XINFO GROUPS "$key" 2>/dev/null || true)"
      if [ -n "$groups" ]; then
        echo "  $key"
        if ! docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli --json XINFO GROUPS "$key" 2>/dev/null; then
          docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli XINFO GROUPS "$key" 2>/dev/null | \
            awk 'BEGIN{ORS=" "} {printf "%s", $0} END{print ""}'
        fi
      fi
    done < <(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli --raw --scan --pattern 'stream:*' 2>/dev/null || true)

    echo 'Redis key TTL/large-key sampling:'
    while IFS= read -r key; do
      [ -n "$key" ] || continue
      type="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli TYPE "$key" 2>/dev/null || echo unknown)"
      ttl="$(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli TTL "$key" 2>/dev/null || echo '?')"
      printf '  type=%-8s ttl=%-8s key=%s\n' "$type" "$ttl" "$key"
    done < <(docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$REDIS_CONTAINER" redis-cli --scan 2>/dev/null | head -n 50 || true)
    echo 'Redis client RTT versus server execution attribution:'
    if [ -f scripts/redis_rtt_server_forensics.sh ]; then
      REDIS_PASSWORD="$REDIS_PASSWORD" \
        AITOS_REDIS_CONTAINER="$REDIS_CONTAINER" \
        AITOS_REDIS_APP_CONTAINER="$PAPER_CONTAINER" \
        bash scripts/redis_rtt_server_forensics.sh || {
          echo 'WARNING: Redis RTT/server-execution diagnostics were partially unavailable.'
        }
    else
      echo 'WARNING: Redis RTT/server-execution forensic helper is missing.'
    fi
    echo 'Redis diagnostic interpretation:'
    echo '  - Streams are bounded by MAXLEN where configured; XLEN shows actual retained entries.'
    echo '  - evicted_keys/expired_keys help distinguish eviction/expiry from simple retention.'
    echo '  - consumer-group pending counts expose unacked entries that can accumulate.'
    echo '  - No destructive FLUSHDB/DEL operation is performed by this audit.'
  else
    echo 'Redis container unavailable; memory diagnostics skipped.'
  fi
  echo

  echo '--- Unhealthy AITOS containers ---'
  unhealthy="$(docker ps -a --filter health=unhealthy --format '{{.Names}}' | grep '^aitos-' || true)"
  if [ -n "$unhealthy" ]; then
    printf '%s\n' "$unhealthy"
    blockers=$((blockers + 1))
    while IFS= read -r container; do
      [ -n "$container" ] || continue
      echo "--- Healthcheck diagnostics: $container ---"
      docker inspect --format 'Status={{.State.Status}} Health={{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}} ExitCode={{.State.ExitCode}} Error={{.State.Error}}' "$container" || true
      docker inspect --format '{{range .State.Health.Log}}time={{.Start}} exit={{.ExitCode}} output={{printf "%q" .Output}}\n{{end}}' "$container" 2>/dev/null | tail -n 10 || true
      echo "--- Recent logs: $container ---"
      docker logs --tail 100 --timestamps "$container" 2>&1 || true
    done <<< "$unhealthy"
  else
    echo 'none'
  fi
  echo

  echo '--- Required runtime containers ---'
  for container in "${REQUIRED_CONTAINERS[@]}"; do
    if ! docker inspect "$container" >/dev/null 2>&1; then
      echo "BLOCKER: required container missing: $container"
      blockers=$((blockers + 1))
      continue
    fi
    status="$(docker inspect --format '{{.State.Status}}' "$container" 2>/dev/null || echo unknown)"
    health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container" 2>/dev/null || echo none)"
    exit_code="$(docker inspect --format '{{.State.ExitCode}}' "$container" 2>/dev/null || echo '?')"
    printf '%-40s status=%s health=%s exit=%s\n' "$container" "$status" "$health" "$exit_code"
    if [ "$status" != "running" ]; then
      echo "BLOCKER: required container not running: $container"
      blockers=$((blockers + 1))
      docker inspect --format 'Status={{.State.Status}} ExitCode={{.State.ExitCode}} Error={{.State.Error}} OOM={{.State.OOMKilled}}' "$container" || true
      docker logs --tail 100 --timestamps "$container" 2>&1 || true
    fi
  done
  echo

  echo '--- Other exited AITOS containers (informational) ---'
  other_stopped=0
  while IFS= read -r container; do
    [ -n "$container" ] || continue
    skip=0
    for req in "${REQUIRED_CONTAINERS[@]}"; do
      [ "$container" = "$req" ] && skip=1 && break
    done
    [ "$skip" -eq 1 ] && continue
    if is_allowed_exited "$container"; then
      printf 'allowed one-shot: %-40s exit=%s\n' "$container" "$(docker inspect --format '{{.State.ExitCode}}' "$container" 2>/dev/null || echo '?')"
      continue
    fi
    other_stopped=1
    printf 'unexpected exited: %-40s exit=%s\n' "$container" "$(docker inspect --format '{{.State.ExitCode}}' "$container" 2>/dev/null || echo '?')"
    blockers=$((blockers + 1))
    docker logs --tail 50 --timestamps "$container" 2>&1 || true
  done < <(docker ps -a --filter status=exited --format '{{.Names}}' | grep '^aitos-' || true)
  [ "$other_stopped" -eq 0 ] && echo 'none unexpected'
  echo

  echo '--- Container restart counts ---'
  while IFS= read -r container; do
    [ -n "$container" ] || continue
    restart_count="$(docker inspect --format '{{.RestartCount}}' "$container" 2>/dev/null || echo 0)"
    status="$(docker inspect --format '{{.State.Status}}' "$container" 2>/dev/null || echo unknown)"
    printf '%-40s restart=%s status=%s\n' "$container" "$restart_count" "$status"
    [ "$restart_count" -gt 0 ] && echo "WARNING: $container has historical Docker restarts; current runtime state is evaluated separately."
  done < <(docker ps -a --format '{{.Names}}' | grep '^aitos-' || true)
  echo

  echo '--- Database storage mounts ---'
  for container in "$CLICKHOUSE_CONTAINER" "$NEO4J_CONTAINER" "$REDIS_CONTAINER"; do
    if docker inspect "$container" >/dev/null 2>&1; then
      printf '%s\n' "$container"
      docker inspect --format '{{range .Mounts}}{{printf "  %s -> %s (%s)\n" .Source .Destination .Type}}{{end}}' "$container" || true
    fi
  done
  if command -v findmnt >/dev/null 2>&1; then
    echo '--- Data disk mount ---'
    findmnt -T "$DATA_ROOT" -o SOURCE,FSTYPE,SIZE,USED,AVAIL,USE%,TARGET 2>/dev/null || echo "WARNING: $DATA_ROOT is not mounted"
  fi
  echo

  echo '--- ClickHouse storage/merge diagnostics ---'
  if docker inspect "$CLICKHOUSE_CONTAINER" >/dev/null 2>&1; then
    docker exec "$CLICKHOUSE_CONTAINER" clickhouse-client --query "SELECT table, formatReadableSize(sum(bytes_on_disk)) AS disk, sum(toUInt64OrZero(toString(rows))) AS rows, count() AS active_parts FROM system.parts WHERE database='aitos' AND active GROUP BY table ORDER BY sum(bytes_on_disk) DESC FORMAT PrettyCompactMonoBlock" 2>/dev/null || echo 'ClickHouse table inventory unavailable'
    docker exec "$CLICKHOUSE_CONTAINER" clickhouse-client --query "SELECT count() AS active_merges, formatReadableSize(sum(toUInt64OrZero(toString(bytes_read_uncompressed)))) AS bytes_read, formatReadableSize(sum(toUInt64OrZero(toString(bytes_written_uncompressed)))) AS bytes_written FROM system.merges FORMAT PrettyCompactMonoBlock" 2>/dev/null || echo 'ClickHouse merge inventory unavailable'
    docker exec "$CLICKHOUSE_CONTAINER" clickhouse-client --query "SELECT count() AS pending_mutations FROM system.mutations WHERE database='aitos' AND is_done=0 FORMAT PrettyCompactMonoBlock" 2>/dev/null || echo 'ClickHouse mutation inventory unavailable'
  fi
  echo
  echo '--- ClickHouse latency/merge/disk forensic breakdown ---'
  if [ -f scripts/clickhouse_runtime_forensics.sh ]; then
    AITOS_DIAGNOSTIC_LOG_MINUTES="$DIAGNOSTIC_LOG_MINUTES" \
      AITOS_CLICKHOUSE_CONTAINER="$CLICKHOUSE_CONTAINER" \
      bash scripts/clickhouse_runtime_forensics.sh || {
        echo 'WARNING: ClickHouse detailed forensic queries were partially unavailable.'
      }
  else
    echo 'WARNING: ClickHouse runtime forensics helper is missing.'
  fi
  echo

  echo '--- Docker disk usage ---'
  docker system df || echo 'WARNING: docker system df unavailable'
  echo
  echo '--- Docker container log sizes ---'
  while IFS= read -r id; do
    [ -n "$id" ] || continue
    name="$(docker inspect --format '{{.Name}}' "$id" 2>/dev/null | sed 's#^/##')"
    case "$name" in aitos-*) ;; *) continue;; esac
    log_path="$(docker inspect --format '{{.LogPath}}' "$id" 2>/dev/null || true)"
    if [ -n "$log_path" ] && [ -f "$log_path" ]; then
      size_mb="$(du -m "$log_path" 2>/dev/null | awk '{print $1}' || echo 0)"
      printf '%-40s %s MB\n' "$name" "$size_mb"
      if [ "${size_mb:-0}" -ge "$MAX_LOG_MB" ]; then
        printf 'BLOCKER: %s log is >= %s MB\n' "$name" "$MAX_LOG_MB"
        blockers=$((blockers + 1))
      fi
    fi
  done < <(docker ps -aq 2>/dev/null || true)
  echo

  echo '--- Paper signal diagnostics (last 30m) ---'
  echo "Capture window: ${DIAGNOSTIC_LOG_MINUTES} minutes"
  echo 'These are observational diagnostics only; they do not change audit blocker status.'
  diagnostic_logs="$(docker logs --since "${DIAGNOSTIC_LOG_MINUTES}m" --timestamps "$PAPER_CONTAINER" 2>&1 | grep 'paper signal diagnostics' || true)"
  if [ -n "$diagnostic_logs" ]; then
    printf '%s\n' "$diagnostic_logs" | tail -n 200
  else
    echo 'NO paper signal diagnostics found in the requested window.'
  fi
  echo
  echo '--- Paper signal diagnostics summary ---'
  diagnostic_count="$(printf '%s\n' "$diagnostic_logs" | grep -c 'paper signal diagnostics' || true)"
  echo "paper signal diagnostic entries in last ${DIAGNOSTIC_LOG_MINUTES}m: $diagnostic_count"
  echo
  echo '--- Trade downstream exception diagnostics ---'
  docker logs --since 30m --timestamps "$PAPER_CONTAINER" 2>&1 | grep -E 'trade downstream processing failed|trade state update failed|REST trade recovery failed' | tail -n 100 || true
  echo
  downstream_count="$(docker logs --since 30m "$PAPER_CONTAINER" 2>&1 | grep -c 'trade downstream processing failed' || true)"
  echo "trade downstream exceptions in last 30m: $downstream_count"
fi

echo

echo '--- Host memory ---'
free -h || true
echo

echo '--- Host disk ---'
df -h / || true
avail_kb="$(df -Pk / 2>/dev/null | awk 'NR==2 {print $4}' || echo 0)"
min_kb="$((MIN_DISK_FREE_GB * 1024 * 1024))"
if [ "${avail_kb:-0}" -lt "$min_kb" ]; then
  echo "BLOCKER: less than ${MIN_DISK_FREE_GB}GB free on /"
  blockers=$((blockers + 1))
fi

echo

echo '--- AITOS paper-trading processes ---'
pgrep -af 'run_paper_trading|aitos' || true

echo
echo '--- AITOS health endpoint ---'
if command -v curl >/dev/null 2>&1; then
  health_body="$(mktemp)"
  health_code="000"
  curl --silent --show-error --max-time 5 -o "$health_body" -w '%{http_code}' "$HEALTH_URL" >"${health_body}.code" 2>/dev/null || true
  health_code="$(cat "${health_body}.code" 2>/dev/null || echo 000)"
  echo "Health HTTP status: $health_code"
  echo 'Health response body:'
  cat "$health_body" || true
  echo
  if [ "$health_code" = "200" ]; then echo 'Health endpoint: PASS'; else echo 'Health endpoint: FAIL/unreachable'; blockers=$((blockers + 1)); fi
  rm -f "$health_body" "${health_body}.code"

  echo
  echo '--- AITOS metrics endpoint ---'
  metrics_body="$(mktemp)"
  metrics_code="000"
  curl --silent --show-error --max-time 5 -o "$metrics_body" -w '%{http_code}' "$METRICS_URL" >"${metrics_body}.code" 2>/dev/null || true
  metrics_code="$(cat "${metrics_body}.code" 2>/dev/null || echo 000)"
  echo "Metrics HTTP status: $metrics_code"
  head -n 40 "$metrics_body" || true
  echo
  if [ "$metrics_code" = "200" ]; then echo 'Metrics endpoint: PASS'; else echo 'Metrics endpoint: FAIL/unreachable'; blockers=$((blockers + 1)); fi
  rm -f "$metrics_body" "${metrics_body}.code"
else
  echo 'curl: NOT INSTALLED; skipped health/metrics checks'
  blockers=$((blockers + 1))
fi


echo
echo '--- Fail-closed market-data runtime acceptance ---'
acceptance_health="$(mktemp)"
acceptance_diagnostics="$(mktemp)"
acceptance_runtime="$(mktemp)"
acceptance_http_code="$(curl --silent --show-error --max-time 10 -o "$acceptance_health" -w '%{http_code}' "$HEALTH_URL" 2>/dev/null || true)"
acceptance_http_code="${acceptance_http_code:-000}"
NTP_SYNCHRONIZED="$(timedatectl show -p NTPSynchronized --value 2>/dev/null || printf 'no')"
echo "Host NTP synchronized: $NTP_SYNCHRONIZED"
echo "Market-data acceptance health HTTP status: $acceptance_http_code"
CPU_PROFILE_ROOT="$HOME/aitos-staging-audit/cpu-profile"
MAIN_CPU_PROFILE="$CPU_PROFILE_ROOT/main-process.pstats"
WORKER_CPU_PROFILE_DIR="$CPU_PROFILE_ROOT/scanner-workers"
mkdir -p "$WORKER_CPU_PROFILE_DIR"
RUNTIME_CALLGRAPH="$CPU_PROFILE_ROOT/runtime-callgraph.json"
if docker cp "$PAPER_CONTAINER":/tmp/aitos-runtime-callgraph.json "$RUNTIME_CALLGRAPH" >/dev/null 2>&1; then
  echo "Runtime callgraph copied: $RUNTIME_CALLGRAPH"
else
  echo "BLOCKER: runtime callgraph was not produced by the paper container."
fi
if docker cp "$PAPER_CONTAINER":/tmp/aitos-cpu-profile.pstats "$MAIN_CPU_PROFILE" >/dev/null 2>&1; then
  echo "Main runtime CPU profile copied: $MAIN_CPU_PROFILE"
  docker cp "$PAPER_CONTAINER":/tmp/aitos-cpu-profile.pstats.json "$MAIN_CPU_PROFILE.json" >/dev/null 2>&1 || true
else
  echo "BLOCKER: main runtime CPU profile was not produced by the paper container."
fi
if docker cp "$PAPER_CONTAINER":/tmp/aitos-scanner-cpu-profiles/. "$WORKER_CPU_PROFILE_DIR/" >/dev/null 2>&1; then
  echo "Scanner worker CPU profiles copied: $WORKER_CPU_PROFILE_DIR"
else
  echo "BLOCKER: scanner worker CPU profiles were not produced by the paper container."
fi
if [ -s "$acceptance_health" ]; then
  # Preserve the response body even for HTTP 503. The acceptance evaluator
  # must report the degraded modules and their latency evidence rather than
  # misclassifying an available unhealthy response as missing health data.
  docker logs --since "${DIAGNOSTIC_LOG_MINUTES}m" --timestamps "$PAPER_CONTAINER" >"$acceptance_runtime" 2>&1 || true
  grep 'paper signal diagnostics' "$acceptance_runtime" >"$acceptance_diagnostics" || true
  if command -v python3 >/dev/null 2>&1 && python3 scripts/paper_runtime_acceptance.py --health "$acceptance_health" --diagnostics "$acceptance_diagnostics" --runtime-log "$acceptance_runtime" --http-status "$acceptance_http_code" --cpu-profile "$MAIN_CPU_PROFILE" --scanner-worker-profile-dir "$WORKER_CPU_PROFILE_DIR" --require-cpu-profile --require-scanner-worker-profile --require-clickhouse-server-latency --runtime-callgraph "$RUNTIME_CALLGRAPH" --require-runtime-callgraph --require-ws-receive-telemetry --require-shared-decode --ntp-synchronized "$NTP_SYNCHRONIZED" --require-ntp-sync; then
    echo 'Market-data acceptance: PASS'
  else
    echo 'BLOCKER: market-data runtime acceptance gate failed or could not run.'
    blockers=$((blockers + 1))
  fi
else
  echo 'BLOCKER: no health response body was received for market-data acceptance.'
  blockers=$((blockers + 1))
fi
rm -f "$acceptance_health" "$acceptance_diagnostics" "$acceptance_runtime"

echo
echo '=== Audit result ==='
if [ "$blockers" -eq 0 ]; then
  echo 'PASS: no production runtime blockers detected.'
else
  echo "FAIL: $blockers production runtime blocker(s) detected."
  exit 1
fi
