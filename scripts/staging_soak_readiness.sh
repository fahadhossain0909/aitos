set -Eeuo pipefail
cd /opt/aitos-staging
mkdir -p "$HOME/aitos-staging-audit"
REPORT="$HOME/aitos-staging-audit/soak.txt"
REDIS_PASSWORD="$(sed -n 's/^REDIS_PASSWORD=//p' .env | tail -n 1)"
CLICKHOUSE_USER="$(sed -n 's/^CLICKHOUSE_USER=//p' .env | tail -n 1)"
CLICKHOUSE_USER="${CLICKHOUSE_USER:-default}"
CLICKHOUSE_PASSWORD="$(sed -n 's/^CLICKHOUSE_PASSWORD=//p' .env | tail -n 1)"
START=0
DEADLINE=0
CYCLE=0
DURATION_SECONDS="${SOAK_DURATION_SECONDS:-300}"
case "$DURATION_SECONDS" in
  300|1800|5400) ;;
  *) echo "::error::Unsupported staging observation duration: $DURATION_SECONDS"; exit 2 ;;
esac
DURATION_MINUTES=$((DURATION_SECONDS / 60))
printf 'AITOS staging paper validation started: %s profile=%s duration_seconds=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${SOAK_TEST_PROFILE}" "$DURATION_SECONDS" > "$REPORT"
PAPER_STARTUP_TIMEOUT_SECONDS="${PAPER_STARTUP_TIMEOUT_SECONDS:-600}"
echo "=== WAITING FOR PAPER STARTUP (max ${PAPER_STARTUP_TIMEOUT_SECONDS} seconds) ===" | tee -a "$REPORT"
READY_DEADLINE=$((SECONDS + PAPER_STARTUP_TIMEOUT_SECONDS))
PAPER_READY=false
READY_BODY="$(mktemp)"
while [ "$SECONDS" -lt "$READY_DEADLINE" ]; do
  PAPER_STATE="$(docker inspect --format '{{.State.Status}}' aitos-paper 2>/dev/null || echo missing)"
  PAPER_HEALTH="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' aitos-paper 2>/dev/null || echo missing)"
  printf 'startup_wait elapsed=%ss status=%s health=%s\n' "$((PAPER_STARTUP_TIMEOUT_SECONDS - (READY_DEADLINE - SECONDS)))" "$PAPER_STATE" "$PAPER_HEALTH" | tee -a "$REPORT"
  if [ "$PAPER_STATE" != running ]; then
    echo "Paper container is not running; collecting startup logs." | tee -a "$REPORT"
    docker logs --tail 300 --timestamps aitos-paper 2>&1 | tee -a "$REPORT" || true
    rm -f "$READY_BODY"
    exit 1
  fi
  if [ "$PAPER_HEALTH" = healthy ]; then
    READY_HTTP="$(curl --silent --show-error --max-time 5 -o "$READY_BODY" -w '%{http_code}' http://127.0.0.1:8092/ready?compact=market-data 2>/dev/null || true)"
    READY_HTTP="${READY_HTTP:-000}"
    if [ "$READY_HTTP" = 200 ] && python3 -c 'import json,sys; raise SystemExit(0 if json.load(open(sys.argv[1], encoding="utf-8")).get("status") == "healthy" else 1)' "$READY_BODY"; then
      PAPER_READY=true
      rm -f "$READY_BODY"
      break
    fi
    python3 - "$READY_BODY" "$READY_HTTP" <<'PY' | tee -a "$REPORT"
import json
import sys
from pathlib import Path
try:
    payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
except Exception as exc:
    print(f"readiness_probe http={sys.argv[2]} invalid_json={type(exc).__name__}")
else:
    unhealthy = [
        item.get("module_id", "unknown")
        for item in payload.get("modules", [])
        if isinstance(item, dict) and item.get("status") != "healthy"
    ]
    print(
        f"readiness_probe http={sys.argv[2]} "
        f"status={payload.get('status', 'missing')} "
        f"unhealthy_modules={','.join(unhealthy[:20]) or 'none'}"
    )
PY
  fi
  if [ "$PAPER_HEALTH" = unhealthy ]; then
    echo "Paper container healthcheck is unhealthy; collecting startup logs." | tee -a "$REPORT"
    docker inspect aitos-paper >> "$REPORT" 2>&1 || true
    docker logs --tail 300 --timestamps aitos-paper 2>&1 | tee -a "$REPORT" || true
    rm -f "$READY_BODY"
    exit 1
  fi
  sleep 10
done
if [ "$PAPER_READY" != true ]; then
  echo "Paper container did not become healthy within $PAPER_STARTUP_TIMEOUT_SECONDS seconds." | tee -a "$REPORT"
  docker inspect aitos-paper >> "$REPORT" 2>&1 || true
  docker logs --tail 300 --timestamps aitos-paper 2>&1 | tee -a "$REPORT" || true
  rm -f "$READY_BODY"
  exit 1
fi
echo "=== EXACT IMAGE IDENTITY ===" | tee -a "$REPORT"
EXPECTED_IMAGE_REF="$(sed -n 's/^AITOS_RUNTIME_IMAGE=//p' .env | tail -n 1)"
EXPECTED_IMAGE_ID="$(docker image inspect "$EXPECTED_IMAGE_REF" --format '{{.Id}}')"
for container in aitos-paper aitos-learning aitos-storage-maintenance aitos-redis-stream-archive; do
  ACTUAL_IMAGE_ID="$(docker inspect --format '{{.Image}}' "$container")"
  [ "$ACTUAL_IMAGE_ID" = "$EXPECTED_IMAGE_ID" ] || {
    echo "IMAGE MISMATCH: $container expected=$EXPECTED_IMAGE_ID actual=$ACTUAL_IMAGE_ID" | tee -a "$REPORT"
    exit 1
  }
  printf '%s image_id=%s configured_image=%s\n' "$container" "$ACTUAL_IMAGE_ID" "$(docker inspect --format '{{.Config.Image}}' "$container")" | tee -a "$REPORT"
done
START="$(date +%s)"
DEADLINE=$((START + DURATION_SECONDS))
declare -A BASELINE_RESTARTS
for container in aitos-redis aitos-clickhouse aitos-neo4j aitos-paper aitos-learning aitos-storage-maintenance aitos-redis-dlq-retention aitos-redis-stream-archive; do
  BASELINE_RESTARTS["$container"]="$(docker inspect --format '{{.RestartCount}}' "$container" 2>/dev/null || echo 0)"
  printf 'baseline_restart_count %s=%s\n' "$container" "${BASELINE_RESTARTS[$container]}" | tee -a "$REPORT"
done
echo "Paper health endpoint is ready; beginning ${DURATION_MINUTES}-minute observation." | tee -a "$REPORT"
STATE_FILE="$HOME/aitos-staging-audit/soak-state.env"
printf 'DURATION_SECONDS=%s\nSTART=%s\nDEADLINE=%s\n' "$DURATION_SECONDS" "$START" "$DEADLINE" > "$STATE_FILE"
for container in "${!BASELINE_RESTARTS[@]}"; do
  printf 'BASELINE_RESTARTS[%q]=%q\n' "$container" "${BASELINE_RESTARTS[$container]}" >> "$STATE_FILE"
done
echo "Soak baseline persisted for the observation step." | tee -a "$REPORT"

