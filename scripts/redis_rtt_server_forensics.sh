#!/usr/bin/env bash
set -euo pipefail

CONTAINER="${AITOS_REDIS_CONTAINER:-aitos-redis}"
SAMPLES="${AITOS_REDIS_RTT_SAMPLES:-100}"
INTERVAL="${AITOS_REDIS_RTT_INTERVAL_SECONDS:-0.05}"

if ! docker inspect "$CONTAINER" >/dev/null 2>&1; then
  echo "BLOCKER: Redis container unavailable: $CONTAINER"
  exit 1
fi
redis() { docker exec "$CONTAINER" redis-cli "$@"; }

echo "--- Redis client RTT vs server execution attribution ---"
echo "container=$CONTAINER samples=$SAMPLES interval_seconds=$INTERVAL"
echo "NOTE: PING RTT includes client process + container network + Redis scheduling + PING execution."
echo "Server command execution is estimated independently from INFO commandstats and SLOWLOG."

echo "--- Server counters BEFORE ---"
redis INFO commandstats
redis INFO cpu
redis INFO stats | grep -E 'total_commands_processed|instantaneous_ops_per_sec|rejected_connections|total_error_replies' || true

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
i=0
while [ "$i" -lt "$SAMPLES" ]; do
  start="$(date +%s%N)"
  redis --raw PING >/dev/null
  end="$(date +%s%N)"
  awk -v a="$start" -v b="$end" 'BEGIN { printf "%.3f\n", (b-a)/1000000 }' >> "$tmp"
  i=$((i + 1))
  sleep "$INTERVAL"
done

echo "--- Client-observed Redis PING RTT (ms) ---"
sort -n "$tmp" | awk '
  { a[NR]=$1; sum+=$1 }
  END {
    if (NR==0) { print "no samples"; exit }
    p50=int((NR-1)*0.50)+1; p95=int((NR-1)*0.95)+1; p99=int((NR-1)*0.99)+1
    printf "count=%d mean=%.3f p50=%.3f p95=%.3f p99=%.3f max=%.3f\n", NR, sum/NR, a[p50], a[p95], a[p99], a[NR]
  }'

echo "--- Server counters AFTER ---"
redis INFO commandstats
redis INFO cpu
redis INFO stats | grep -E 'total_commands_processed|instantaneous_ops_per_sec|rejected_connections|total_error_replies' || true

echo "--- Server-side latency evidence ---"
redis LATENCY LATEST 2>/dev/null || true
redis LATENCY DOCTOR 2>/dev/null || true
redis SLOWLOG GET 128 2>/dev/null || true

echo "--- Interpretation ---"
echo "High client RTT + low commandstats avg_usec_per_call + empty SLOWLOG => network/client/scheduling path likely dominates."
echo "High commandstats avg_usec_per_call or SLOWLOG durations => Redis command execution likely contributes."
echo "This is a diagnostic snapshot, not a packet-level one-way network measurement; run from the AITOS app container/network namespace for representative RTT."
