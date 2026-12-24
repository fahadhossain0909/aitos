set -Eeuo pipefail
cd /opt/aitos-staging
mkdir -p "$HOME/aitos-staging-audit"
REPORT="$HOME/aitos-staging-audit/soak.txt"
QUEUE_HISTORY_FILE="$HOME/aitos-staging-audit/queue-depth-history.tsv"
: > "$QUEUE_HISTORY_FILE"
STATE_FILE="$HOME/aitos-staging-audit/soak-state.env"
test -s "$STATE_FILE" || { echo "Missing persisted soak baseline: $STATE_FILE"; exit 1; }
declare -A BASELINE_RESTARTS
source "$STATE_FILE"
REDIS_PASSWORD="$(sed -n 's/^REDIS_PASSWORD=//p' .env | tail -n 1)"
CLICKHOUSE_USER="$(sed -n 's/^CLICKHOUSE_USER=//p' .env | tail -n 1)"
CLICKHOUSE_USER="${CLICKHOUSE_USER:-default}"
CLICKHOUSE_PASSWORD="$(sed -n 's/^CLICKHOUSE_PASSWORD=//p' .env | tail -n 1)"
CYCLE=0
ACCEPTANCE_STATUS=0
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  CYCLE=$((CYCLE + 1))
  {
    echo
    echo "=== SOAK CYCLE $CYCLE UTC $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
    for container in aitos-redis aitos-clickhouse aitos-neo4j aitos-paper aitos-learning aitos-storage-maintenance aitos-redis-dlq-retention aitos-redis-stream-archive; do
      status="$(docker inspect --format '{{.State.Status}}' "$container" 2>/dev/null || echo missing)"
      health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container" 2>/dev/null || echo missing)"
      restarts="$(docker inspect --format '{{.RestartCount}}' "$container" 2>/dev/null || echo 0)"
      oom="$(docker inspect --format '{{.State.OOMKilled}}' "$container" 2>/dev/null || echo true)"
      printf '%-34s status=%s health=%s restarts=%s oom=%s\n' "$container" "$status" "$health" "$restarts" "$oom"
      baseline="${BASELINE_RESTARTS[$container]:-0}"
      if [ "$status" != running ] || [ "$health" = unhealthy ] || [ "$oom" = true ] || [ "$restarts" -gt "$baseline" ]; then
        echo "SOAK BLOCKER: $container is not healthy or restarted during soak (baseline=$baseline current=$restarts)"
        docker logs --tail 200 --timestamps "$container" 2>&1 || true
        exit 1
      fi
    done
    SOAK_HEALTH_BODY="$(mktemp)"
    SOAK_HEALTH_HTTP="$(curl --silent --show-error --max-time 5 -o "$SOAK_HEALTH_BODY" -w '%{http_code}' http://127.0.0.1:8092/health 2>/dev/null || true)"
    SOAK_HEALTH_HTTP="${SOAK_HEALTH_HTTP:-000}"
    echo "paper_health_http=$SOAK_HEALTH_HTTP"
    curl -fsS --max-time 5 http://127.0.0.1:8090/metrics | grep -E '^(process_cpu_seconds_total|process_resident_memory_bytes|python_gc_objects_collected_total)' | head -n 12 || true
    echo "--- host resource usage ---"
    uptime
    free -h
    vmstat 1 2
    if command -v iostat >/dev/null 2>&1; then iostat -xz 1 2; else echo "iostat_unavailable; per-container Docker BLOCK I/O remains available below"; fi
    df -h / /mnt/aitos-staging-data
    echo "--- container resource usage ---"
    docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.BlockIO}}\t{{.NetIO}}'
    PAPER_CPU_RAW="$(docker stats --no-stream --format '{{.CPUPerc}}' aitos-paper 2>/dev/null || true)"
    PAPER_CPU_PCT="${PAPER_CPU_RAW%%%}"
    MAX_PAPER_CPU_PCT="${AITOS_ACCEPTANCE_MAX_PAPER_CPU_PCT:-150}"
    if ! awk -v value="$PAPER_CPU_PCT" 'BEGIN {exit !(value ~ /^[0-9]+([.][0-9]+)?$/)}'; then
      echo "SOAK BLOCKER: paper container CPU sample is missing/invalid: $PAPER_CPU_RAW"
      ACCEPTANCE_STATUS=1
    elif awk -v value="$PAPER_CPU_PCT" -v limit="$MAX_PAPER_CPU_PCT" 'BEGIN {exit !(value > limit)}'; then
      echo "SOAK BLOCKER: paper container CPU ${PAPER_CPU_PCT}% exceeds ${MAX_PAPER_CPU_PCT}%"
      ACCEPTANCE_STATUS=1
    else
      echo "paper_container_cpu_pct=$PAPER_CPU_PCT max_allowed_pct=$MAX_PAPER_CPU_PCT"
    fi
    echo "--- market-data, event-loop and persistence acceptance telemetry ---"
    if ! AITOS_HEALTH_HTTP_STATUS="$SOAK_HEALTH_HTTP" AITOS_HEALTH_BODY="$SOAK_HEALTH_BODY" REDIS_PASSWORD="$REDIS_PASSWORD" AITOS_QUEUE_HISTORY_PATH="$QUEUE_HISTORY_FILE" AITOS_ACCEPTANCE_MAX_QUEUE_GROWTH_PER_CYCLE="${AITOS_ACCEPTANCE_MAX_QUEUE_GROWTH_PER_CYCLE:-100}" python3 -c '
    import json, os, subprocess, sys
    from pathlib import Path
    data = json.load(open(os.environ["AITOS_HEALTH_BODY"], encoding="utf-8"))
    modules = {item.get("module_id"): item.get("details", {}) for item in data.get("modules", [])}
    ingestion = modules.get("data-ingestion-service", {})
    canonical = ingestion.get("canonical_market_data", {})
    health = canonical.get("health", {})
    transport = canonical.get("transport", {})
    persistence = ingestion.get("canonical_persistence", {})
    event_details = modules.get("event-bus", {})
    market_data_e2e = event_details.get("market_data_e2e", {})
    event_loop = market_data_e2e.get("event_loop", {})
    handler_latency = market_data_e2e.get("handler_latency", {})
    handler_completion_latency = market_data_e2e.get("handler_completion_latency", {})
    delivery_latency = market_data_e2e.get("delivery_latency", {})
    publisher = event_details.get("publisher", {}).get("redis_execute_latency", {})
    batch_write = persistence.get("batch_write", {})
    checks = []
    queue_depth = persistence.get("queue_depth")
    queue_history_path = os.environ.get("AITOS_QUEUE_HISTORY_PATH")
    if queue_history_path and isinstance(queue_depth, (int, float)):
        history_path = Path(queue_history_path)
        try:
            previous = [
                int(line.split("\t", 1)[1])
                for line in history_path.read_text(encoding="utf-8").splitlines()
                if "\t" in line
            ][-2:]
        except FileNotFoundError:
            previous = []
        history_path.parent.mkdir(parents=True, exist_ok=True)
        with history_path.open("a", encoding="utf-8") as history_file:
            history_file.write(f"{int(__import__('time').time())}\t{int(queue_depth)}\n")
        samples = previous + [int(queue_depth)]
        max_growth = int(os.environ.get("AITOS_ACCEPTANCE_MAX_QUEUE_GROWTH_PER_CYCLE", "100"))
        if (
            len(samples) == 3
            and samples[0] < samples[1] < samples[2]
            and samples[2] - samples[0] > max_growth
        ):
            checks.append(
                "canonical persistence queue grew monotonically by "
                f"{samples[2] - samples[0]} rows across three soak cycles"
            )
    elif queue_history_path:
        checks.append("canonical persistence queue-depth sample is missing")
    health_http_status = os.environ.get("AITOS_HEALTH_HTTP_STATUS", "000")
    if health_http_status != "200":
        checks.append(f"health endpoint HTTP status is {health_http_status}, expected 200")
    if data.get("status") != "healthy":
        checks.append(
            f"health endpoint reports {data.get('status', 'missing')!r}, expected healthy"
        )
    redis_password = os.environ.get("REDIS_PASSWORD", "")
    persistence_streams = (
        "stream:market.book.snapshot",
        "stream:market.kline",
        "stream:market.ticker",
        "stream:market.trade",
    )
    for stream in persistence_streams:
        result = subprocess.run(
            [
                "docker", "exec", "-e",
                f"REDISCLI_AUTH={redis_password}",
                "aitos-redis", "redis-cli", "--json",
                "XINFO", "GROUPS", stream,
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
        groups = json.loads(result.stdout or "[]")
        group = next(
            (item for item in groups if item.get("name") == "market-persistence"),
            None,
        )
        if group is None:
            checks.append(f"missing market-persistence consumer group for {stream}")
            continue
        pending = int(group.get("pending") or 0)
        lag = int(group.get("lag") or 0)
        print(f"redis_backlog {stream} group=market-persistence pending={pending} lag={lag}")
        if pending > 1000:
            checks.append(f"{stream} persistence pending exceeds 1000: {pending}")
        if lag > 2000:
            checks.append(f"{stream} persistence lag exceeds 2000: {lag}")
    # Universe context is subscribed to market.ticker, not the
    # final stream in the persistence loop (market.trade).
    live_stream = "stream:market.ticker"
    live_result = subprocess.run(
        [
            "docker", "exec", "-e",
            f"REDISCLI_AUTH={redis_password}",
            "aitos-redis", "redis-cli", "--json",
            "XINFO", "GROUPS", live_stream,
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    live_groups = json.loads(live_result.stdout or "[]")
    live_group = next(
        (
            item for item in live_groups
            if item.get("name") == "hmie-universe-context-v1"
        ),
        None,
    )
    if live_group is None:
        checks.append(
            f"missing hmie-universe-context-v1 consumer group for {live_stream}"
        )
    else:
        live_pending = int(live_group.get("pending") or 0)
        live_lag = int(live_group.get("lag") or 0)
        print(
            f"redis_backlog {live_stream} group=hmie-universe-context-v1 "
            f"pending={live_pending} lag={live_lag}"
        )
        if live_pending > 100:
            checks.append(
                f"{live_stream} live-only abandoned pending exceeds 100: {live_pending}"
            )
        if live_lag > 2000:
            checks.append(
                f"{live_stream} live-only consumer lag exceeds 2000: {live_lag}"
            )
    if health.get("connected") is not True:
        checks.append("Binance market-data gateway is disconnected")
    if health.get("degraded"):
        checks.append("Binance market-data gateway is degraded")
    abnormal_closes = int(transport.get("abnormal_close_count") or 0)
    if abnormal_closes > 8:
        checks.append(f"abnormal Binance WebSocket closes exceed 8: {abnormal_closes}")
    if int(health.get("sequence_errors") or 0) != 0:
        checks.append("order-book sequence errors are non-zero")
    received_events = int(health.get("received_events") or 0)
    stale_events = int(health.get("stale_events") or 0)
    stale_ratio = stale_events / received_events if received_events else 0.0
    if received_events and stale_ratio > 0.10:
        checks.append(f"stale-event rejection ratio exceeds 10%: {stale_ratio:.1%}")
    source_age = health.get("source_age_ms")
    if source_age is None or float(source_age) > 5000:
        checks.append(f"market-data source age exceeds 5000ms: {source_age}")
    if int(persistence.get("errors") or 0) != 0:
        checks.append("canonical persistence reported write errors")
    if int(persistence.get("rejected") or 0) != 0:
        checks.append("canonical persistence rejected events")
    if int(persistence.get("queue_depth") or 0) > 1000:
        checks.append("canonical persistence backlog exceeded 1000 events")
    loop_lag = event_loop.get("max_lag_ms")
    if loop_lag is None or float(loop_lag) > 1000:
        checks.append(f"event-loop maximum lag exceeds 1000ms: {loop_lag}")
    for handler_name, avg_limit_ms in (
        ("market.book.snapshot", 50.0),
        ("market.trade", 30.0),
    ):
        handler = handler_latency.get(handler_name, {})
        handler_count = int(handler.get("count") or 0)
        handler_avg = handler.get("avg_ms")
        handler_max = handler.get("max_ms")
        print(
            f"handler_latency {handler_name} "
            f"count={handler_count} avg_ms={handler_avg} max_ms={handler_max}"
        )
        if handler_count <= 0:
            checks.append(f"{handler_name} handler telemetry has no samples")
        if handler_avg is None or float(handler_avg) > avg_limit_ms:
            checks.append(
                f"{handler_name} handler average exceeds {avg_limit_ms}ms: {handler_avg}"
            )
        if handler_max is None or float(handler_max) > 1000:
            checks.append(
                f"{handler_name} handler maximum exceeds 1000ms: {handler_max}"
            )
    redis_p95 = publisher.get("p95")
    if redis_p95 is None or float(redis_p95) > 500:
        checks.append(f"Redis execute p95 exceeds 500ms: {redis_p95}")
    write_p95 = batch_write.get("p95_ms")
    if write_p95 is None or float(write_p95) > 5000:
        checks.append(f"ClickHouse batch-write p95 exceeds 5000ms: {write_p95}")
    queue_wait = persistence.get("queue_wait", {})
    queue_wait_p95 = queue_wait.get("p95_ms")
    if queue_wait_p95 is None or float(queue_wait_p95) > 1000:
        checks.append(
            f"canonical persistence queue-wait p95 exceeds 1000ms: {queue_wait_p95}"
        )
    durable_completion = persistence.get("durable_completion", {})
    durable_p95 = durable_completion.get("p95_ms")
    if durable_p95 is None or float(durable_p95) > 5000:
        checks.append(
            f"canonical durable-completion p95 exceeds 5000ms: {durable_p95}"
        )
    print("market_data", json.dumps({key: health.get(key) for key in ("connected", "degraded", "sequence_errors", "received_events", "accepted_events", "rejected_events", "stale_events", "source_age_ms", "last_error")}, sort_keys=True))
    print("transport", json.dumps({key: transport.get(key) for key in ("connect_attempts", "close_count", "abnormal_close_count", "last_close_code", "last_connection_uptime_seconds", "max_ping_rtt_ms")}, sort_keys=True))
    print("persistence", json.dumps({key: persistence.get(key) for key in ("queue_depth", "queue_capacity", "processed", "errors", "rejected", "workers", "batch_size", "batch_wait_seconds", "batch_write")}, sort_keys=True))
    print("event_loop", json.dumps(event_loop, sort_keys=True))
    print("handler_completion_latency", json.dumps(handler_completion_latency, sort_keys=True))
    print("delivery_latency", json.dumps(delivery_latency, sort_keys=True))
    print("redis_execute_latency", json.dumps(publisher, sort_keys=True))
    redis_contention = event_details.get("runtime_contention", {})
    print("runtime_contention", json.dumps(redis_contention, sort_keys=True))
    redis_server = redis_contention.get("redis_server", {})
    print("redis_server_commandstats", json.dumps(redis_server.get("commandstats", {}), sort_keys=True))
    repository_details = modules.get("market-data-repository", {})
    print("clickhouse_insert_latency_by_table", json.dumps(repository_details.get("insert_latency_by_table", {}), sort_keys=True))
    scanner_details = modules.get("opportunity-scanner", {})
    scan_runtime = scanner_details.get("scan_runtime", {})
    print("scanner_timeout_by_stage", json.dumps(scan_runtime.get("timeout_by_stage", {}), sort_keys=True))
    print("orderbook_recovery", json.dumps(transport.get("orderbook_recovery", {}), sort_keys=True))
    if checks:
        raise SystemExit("SOAK ACCEPTANCE BLOCKED: " + "; ".join(checks))
    print("market_data_persistence_latency_acceptance=PASS")
    '; then
      ACCEPTANCE_STATUS=1
      echo "SOAK acceptance failed; continuing read-only diagnostics before returning failure."
    fi
    rm -f "$SOAK_HEALTH_BODY"
    echo "--- Redis persistence and market streams ---"
    docker exec -e REDISCLI_AUTH="$REDIS_PASSWORD" aitos-redis redis-cli INFO memory | grep -E '^(used_memory_human|maxmemory_human|mem_fragmentation_ratio):' || true
    echo "--- Redis server-side command latency (separate from client execute RTT) ---"
    docker exec -e REDISCLI_AUTH="$REDIS_PASSWORD" aitos-redis redis-cli LATENCY HISTOGRAM XADD || true
    docker exec -e REDISCLI_AUTH="$REDIS_PASSWORD" aitos-redis redis-cli INFO commandstats | grep -E '^cmdstat_(xadd|xreadgroup|xack|xautoclaim):' || true
    for key in $(docker exec -e REDISCLI_AUTH="$REDIS_PASSWORD" aitos-redis redis-cli --raw --scan --pattern 'stream:market.*' | head -n 30); do
      stream_length="$(docker exec -e REDISCLI_AUTH="$REDIS_PASSWORD" aitos-redis redis-cli XLEN "$key" 2>/dev/null || echo unavailable)"
      printf '%s XLEN=%s\n' "$key" "$stream_length"
    done
    echo "--- Redis consumer-group pending and lag ---"
    for key in stream:market.book.snapshot stream:market.kline stream:market.ticker stream:market.trade; do
      echo "$key"
      docker exec -e REDISCLI_AUTH="$REDIS_PASSWORD" aitos-redis redis-cli XINFO GROUPS "$key" 2>/dev/null | tr '\n' ' ' | cut -c1-2400 || true
      echo
    done
    echo "--- ClickHouse async insert batching, errors, parts and merges ---"
    docker exec -e CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD" aitos-clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database aitos --query "SELECT table, count() AS inserts, round(avg(rows), 2) AS avg_rows, quantile(0.95)(timeout_milliseconds) AS timeout_p95_ms, countIf(status != 'Ok') AS failed FROM system.asynchronous_insert_log WHERE event_time >= now() - INTERVAL 5 MINUTE GROUP BY table ORDER BY inserts DESC FORMAT PrettyCompact"
    docker exec -e CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD" aitos-clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database aitos --query "SELECT table, count() AS active_parts, sum(toUInt64OrZero(toString(rows))) AS rows, formatReadableSize(sum(bytes_on_disk)) AS disk FROM system.parts WHERE database='aitos' AND active GROUP BY table ORDER BY active_parts DESC LIMIT 12 FORMAT PrettyCompact"
    docker exec -e CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD" aitos-clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database aitos --query "SELECT table, count() AS active_merges, round(max(elapsed), 2) AS longest_merge_seconds FROM system.merges WHERE database='aitos' GROUP BY table ORDER BY active_merges DESC FORMAT PrettyCompact"
    echo "--- paper market-data / decision activity (last 5m) ---"
    docker logs --since 5m --timestamps aitos-paper 2>&1 | grep -Ei 'websocket|market.?data|aggtrade|depth|order.?book|kline|scanner (symbol|cycle) performance|live scanner freshness|paper signal diagnostics|scanner ranking decision|trade candidate' | tail -n 60 || true
    echo "--- persistent storage ---"
    df -h /mnt/aitos-staging-data
  } | tee -a "$REPORT"
  if [ "$ACCEPTANCE_STATUS" -ne 0 ]; then
    echo "SOAK ACCEPTANCE FAILED after diagnostics were captured." | tee -a "$REPORT"
    exit "$ACCEPTANCE_STATUS"
  fi
  remaining=$((DEADLINE - $(date +%s)))
  if [ "$remaining" -gt 0 ]; then
    sleep_for=300
    [ "$DURATION_SECONDS" -eq 300 ] && sleep_for=60
    [ "$remaining" -lt "$sleep_for" ] && sleep_for="$remaining"
    sleep "$sleep_for"
  fi
done
printf '\nSOAK_COMPLETE=true profile=%s requested_duration_seconds=%s cycles=%s elapsed_seconds=%s completed_at=%s\n' "${SOAK_TEST_PROFILE}" "$DURATION_SECONDS" "$CYCLE" "$(( $(date +%s) - START ))" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" | tee -a "$REPORT"


