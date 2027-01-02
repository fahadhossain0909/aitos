#!/usr/bin/env bash
# Required acceptance: 5-minute smoke followed by a 30-minute latency soak.
# Read-only; it does not restart containers or mutate trading state.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
HEALTH_URL="${AITOS_SOAK_HEALTH_URL:-http://127.0.0.1:18090/health}"
OUTPUT="${AITOS_SOAK_OUTPUT:-/home/aitos/aitos-paper-run-clean/latency-soak-$(date -u +%Y%m%dT%H%M%SZ).jsonl}"
SMOKE_SECONDS="${AITOS_SOAK_SMOKE_SECONDS:-300}"
SOAK_SECONDS="${AITOS_SOAK_DURATION_SECONDS:-1800}"
INTERVAL_SECONDS="${AITOS_SOAK_INTERVAL_SECONDS:-60}"

read -r -a CONTAINERS <<< "${AITOS_SOAK_CONTAINERS:-aitos-paper-run aitos-paper-run-redis aitos-paper-run-clickhouse aitos-paper-run-neo4j aitos-paper-run-postgres}"

exec python3 "$SCRIPT_DIR/latency_stability_acceptance.py" \
    --health-url "$HEALTH_URL" \
    --output "$OUTPUT" \
    --smoke-seconds "$SMOKE_SECONDS" \
    --soak-seconds "$SOAK_SECONDS" \
    --interval-seconds "$INTERVAL_SECONDS" \
    --containers "${CONTAINERS[@]}"
