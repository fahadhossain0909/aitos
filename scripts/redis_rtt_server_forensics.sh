#!/usr/bin/env bash
set -euo pipefail

CONTAINER="${AITOS_REDIS_CONTAINER:-aitos-redis}"
APP_CONTAINER="${AITOS_REDIS_APP_CONTAINER:-aitos-paper}"
SAMPLES="${AITOS_REDIS_RTT_SAMPLES:-100}"
INTERVAL="${AITOS_REDIS_RTT_INTERVAL_SECONDS:-0.05}"
REDIS_PASSWORD="${REDIS_PASSWORD:-${REDISCLI_AUTH:-}}"
export REDISCLI_AUTH="${REDIS_PASSWORD}"

if ! docker inspect "$CONTAINER" >/dev/null 2>&1; then
  echo "BLOCKER: Redis container unavailable: $CONTAINER"
  exit 1
fi
redis() { docker exec -e REDISCLI_AUTH="$REDISCLI_AUTH" "$CONTAINER" redis-cli "$@"; }

echo "--- Redis app-container RTT vs server execution attribution ---"
echo "redis_container=$CONTAINER app_container=$APP_CONTAINER samples=$SAMPLES interval_seconds=$INTERVAL"
echo "App RTT includes app-container networking, Redis scheduling and PING execution."
echo "Server commandstats/SLOWLOG are sampled independently from inside the Redis container."

echo "--- Redis server counters BEFORE ---"
redis INFO commandstats
redis INFO cpu
redis INFO stats | grep -E 'total_commands_processed|instantaneous_ops_per_sec|rejected_connections|total_error_replies' || true

echo "--- Application-container Redis PING RTT (ms) ---"
if docker inspect "$APP_CONTAINER" >/dev/null 2>&1; then
  docker exec -i -e REDIS_PASSWORD="$REDIS_PASSWORD" \
    -e AITOS_REDIS_RTT_SAMPLES="$SAMPLES" \
    -e AITOS_REDIS_RTT_INTERVAL_SECONDS="$INTERVAL" \
    "$APP_CONTAINER" python3 - <<'PY'
import os
import statistics
import time

try:
    import redis
except Exception as exc:
    print(f"APP_RTT_UNAVAILABLE: redis client import failed: {type(exc).__name__}: {exc}")
    raise SystemExit(0)

client = redis.Redis(
    host=os.getenv("REDIS_HOST", "redis"),
    port=int(os.getenv("REDIS_PORT", "6379")),
    db=int(os.getenv("REDIS_DB", "0")),
    password=os.getenv("REDIS_PASSWORD") or None,
    socket_connect_timeout=2,
    socket_timeout=2,
    max_connections=1,
)
count = max(1, int(os.getenv("AITOS_REDIS_RTT_SAMPLES", "100")))
interval = max(0.0, float(os.getenv("AITOS_REDIS_RTT_INTERVAL_SECONDS", "0.05")))
samples = []
errors = 0
for _ in range(count):
    started = time.perf_counter()
    try:
        client.ping()
    except Exception as exc:
        errors += 1
        print(f"PING_ERROR: {type(exc).__name__}: {exc}")
    else:
        samples.append((time.perf_counter() - started) * 1000.0)
    if interval:
        time.sleep(interval)
client.close()
if samples:
    ordered = sorted(samples)
    def percentile(p):
        return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * p + 0.999999))]
    print(
        f"count={len(samples)} errors={errors} "
        f"mean={statistics.fmean(samples):.3f} "
        f"p50={percentile(0.50):.3f} p95={percentile(0.95):.3f} "
        f"p99={percentile(0.99):.3f} max={ordered[-1]:.3f}"
    )
else:
    print(f"no successful app RTT samples; errors={errors}")
PY
else
  echo "APP_RTT_UNAVAILABLE: application container not found: $APP_CONTAINER"
fi

echo "--- Redis server counters AFTER ---"
redis INFO commandstats
redis INFO cpu
redis INFO stats | grep -E 'total_commands_processed|instantaneous_ops_per_sec|rejected_connections|total_error_replies' || true

echo "--- Redis server-side latency evidence ---"
redis LATENCY LATEST 2>/dev/null || true
redis LATENCY HISTOGRAM XADD 2>/dev/null || true
redis LATENCY HISTOGRAM XREADGROUP 2>/dev/null || true
redis LATENCY HISTOGRAM XACK 2>/dev/null || true
redis LATENCY DOCTOR 2>/dev/null || true
redis SLOWLOG GET 128 2>/dev/null || true

echo "--- Interpretation ---"
echo "High app RTT with low server command execution and empty SLOWLOG points to client/network/scheduling delay."
echo "High commandstats usec_per_call or slowlog durations indicate Redis server execution contributes."
echo "Compare app RTT with event-loop lag from /health: high app RTT + high loop lag but low Redis execution indicates client scheduling pressure."
