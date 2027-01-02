#!/usr/bin/env bash
# Reconcile the AITOS paper runtime with a verified immutable PR commit.
#
# Safety invariants:
#   * paper-only: never starts run_live_trading.py or enables live credentials
#   * no authoritative volumes are touched, removed or recreated
#   * only the aitos-paper service is recreated (infrastructure is untouched)
#   * images are addressed by immutable commit tag AND verified by digest
#   * previous healthy digest is recorded for deterministic rollback
#   * fully idempotent: no recreation when running digest already matches
set -Eeuo pipefail

REPO_DIR="${AITOS_REPO_DIR:-${HOME}/aitos-pr285-deploy}"
STACK_DIR="${AITOS_STACK_DIR:-/home/aitos/aitos-paper-run-clean}"
COMPOSE_FILE="${STACK_DIR}/docker-compose.yml"
OVERRIDE_FILE="${STACK_DIR}/image-override.yml"
STATE_DIR="${AITOS_DEPLOY_STATE_DIR:-${HOME}/.aitos-deploy}"
DEPLOY_STATE="${STATE_DIR}/paper-deployment.json"
ROLLBACK_STATE="${STATE_DIR}/paper-rollback.json"
EXPECTED_SHA="${AITOS_EXPECTED_SHA:-}"
VERIFIED_PR_HEAD_SHA="${AITOS_VERIFIED_PR_HEAD_SHA:-}"
VERIFIED_PR_TREE_SHA="${AITOS_VERIFIED_PR_TREE_SHA:-}"
SERVICE="aitos-paper"
CONTAINER="aitos-paper-run"
HEALTH_URL="${AITOS_HEALTH_URL:-http://127.0.0.1:18090/health}"
LIVE_URL="${AITOS_LIVE_URL:-http://127.0.0.1:18092/live}"
HEALTH_TIMEOUT_SECONDS="${AITOS_HEALTH_TIMEOUT_SECONDS:-180}"
BUILD_IF_MISSING="${AITOS_BUILD_IF_MISSING:-1}"

log() { printf '[reconcile] %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
die() { printf '[reconcile] ERROR: %s\n' "$*" >&2; exit 1; }

mkdir -p "$STATE_DIR"
[[ -f "$COMPOSE_FILE" ]] || die "compose file missing: $COMPOSE_FILE"
[[ -e "$REPO_DIR/.git" ]] || die "git checkout missing: $REPO_DIR"

# ---------------------------------------------------------------------------
# 1. Establish the verified target commit
# ---------------------------------------------------------------------------
cd "$REPO_DIR"
HEAD_SHA="$(git rev-parse HEAD)"
if [[ -n "$EXPECTED_SHA" && "$HEAD_SHA" != "$EXPECTED_SHA" ]]; then
  die "checkout HEAD $HEAD_SHA != expected $EXPECTED_SHA"
fi
# Require a clean checkout before building/deploying; never ship dirt.
if [[ -n "$(git status --porcelain=v1 --untracked-files=all)" ]]; then
  die "git checkout has uncommitted tracked changes; commit or stash before deploying"
fi

SOURCE_SHA="$HEAD_SHA"
verify_expected_pr_head() {
  if [[ -n "$VERIFIED_PR_HEAD_SHA" || -n "$VERIFIED_PR_TREE_SHA" ]]; then
    [[ -n "$VERIFIED_PR_HEAD_SHA" && -n "$VERIFIED_PR_TREE_SHA" ]] || die "both AITOS_VERIFIED_PR_HEAD_SHA and AITOS_VERIFIED_PR_TREE_SHA are required"
    [[ "$VERIFIED_PR_HEAD_SHA" =~ ^[0-9a-f]{40}$ ]] || die "verified PR head SHA is not a full Git SHA"
    [[ "$VERIFIED_PR_TREE_SHA" =~ ^[0-9a-f]{40}$ ]] || die "verified PR tree SHA is not a full Git SHA"
    local local_tree_sha
    local_tree_sha="$(git rev-parse "${HEAD_SHA}^{tree}")"
    [[ "$local_tree_sha" == "$VERIFIED_PR_TREE_SHA" ]] || die "local checkout tree $local_tree_sha != GitHub-verified PR tree $VERIFIED_PR_TREE_SHA"
    SOURCE_SHA="$VERIFIED_PR_HEAD_SHA"
    log "PR #285 head verified via connected GitHub integration: $SOURCE_SHA (matching tree $local_tree_sha)"
    return
  fi

  if command -v gh >/dev/null 2>&1; then
    local pr_head=""
    # GitHub's PR head index can lag a fast push by a few seconds.
    for attempt in 1 2 3 4 5 6; do
      pr_head="$(gh api repos/fahadhossain0909/aitos/pulls/285 --jq '.head.sha' 2>/dev/null || true)"
      [[ "$pr_head" == "$HEAD_SHA" ]] && break
      sleep 3
    done
    if [[ -n "$pr_head" && "$pr_head" != "$HEAD_SHA" ]]; then
      die "GitHub PR #285 head $pr_head != checkout HEAD $HEAD_SHA"
    fi
    log "PR #285 head verified: $pr_head"
  else
    log "gh CLI unavailable; skipped live PR head cross-check"
  fi
}
verify_expected_pr_head

TARGET_SHORT_SHA="${SOURCE_SHA:0:12}"
TARGET_TAG="aitos:pr285-${TARGET_SHORT_SHA}"
log "target source commit $SOURCE_SHA (local build HEAD $HEAD_SHA; tag $TARGET_TAG)"

# ---------------------------------------------------------------------------
# 2. Ensure the immutable image exists and resolve its digest
# ---------------------------------------------------------------------------
if ! docker image inspect "$TARGET_TAG" >/dev/null 2>&1; then
  [[ "$BUILD_IF_MISSING" == "1" ]] || die "image $TARGET_TAG missing and build disabled"
  log "building immutable image $TARGET_TAG from verified PR source $SOURCE_SHA (local build HEAD $HEAD_SHA)"
  docker build --pull=false --tag "$TARGET_TAG" --label "aitos.commit.sha=$SOURCE_SHA" --label "aitos.build.head.sha=$HEAD_SHA" "$REPO_DIR"
fi
TARGET_DIGEST="$(docker image inspect "$TARGET_TAG" --format '{{index .RepoDigests 0}}' 2>/dev/null || true)"
TARGET_ID="$(docker image inspect "$TARGET_TAG" --format '{{.Id}}')"
# Local images built via docker build have no RepoDigest; use the content digest.
if [[ -z "$TARGET_DIGEST" || "$TARGET_DIGEST" != *@sha256:* ]]; then
  TARGET_DIGEST="${TARGET_TAG}@${TARGET_ID}"
fi
log "target image $TARGET_TAG id=$TARGET_ID digest=$TARGET_DIGEST"

# ---------------------------------------------------------------------------
# 3. Preflight: all authoritative infrastructure must be healthy before deploy
# ---------------------------------------------------------------------------
for dependency in \
  aitos-paper-run-postgres \
  aitos-paper-run-redis \
  aitos-paper-run-clickhouse \
  aitos-paper-run-neo4j; do
  docker inspect "$dependency" >/dev/null 2>&1 || die "dependency container missing: $dependency"
  dep_status="$(docker inspect "$dependency" --format '{{.State.Running}}:{{.State.Health.Status}}')"
  if [[ "$dep_status" != "true:healthy" ]]; then
    die "dependency $dependency is not healthy ($dep_status); refusing incomplete deployment"
  fi
done
log "infrastructure health preflight passed"

# ---------------------------------------------------------------------------
# 4. Compare running container state (idempotency gate)
# ---------------------------------------------------------------------------
RUNNING_ID=""
if docker inspect "$CONTAINER" >/dev/null 2>&1; then
  RUNNING_ID="$(docker inspect "$CONTAINER" --format '{{.Image}}')"
  RUNNING_STATE="$(docker inspect "$CONTAINER" --format '{{.State.Running}}:{{.State.Health.Status}}')"
else
  RUNNING_STATE="absent:none"
fi
log "running container image=$RUNNING_ID state=$RUNNING_STATE"

ALLOW_DEGRADED_PREVIOUS_PAPER="${AITOS_ALLOW_DEGRADED_PREVIOUS_PAPER:-false}"
if [[ -n "$RUNNING_ID" && "$RUNNING_STATE" != "true:healthy" && "$ALLOW_DEGRADED_PREVIOUS_PAPER" != "true" ]]; then
  die "previous paper container is not healthy ($RUNNING_STATE); set AITOS_ALLOW_DEGRADED_PREVIOUS_PAPER=true only after reviewing the degraded baseline"
fi

if [[ "$RUNNING_ID" == "$TARGET_ID" && "$RUNNING_STATE" == "true:healthy" ]]; then
  log "already reconciled to $TARGET_DIGEST; no recreation required"
  exit 0
fi

# Record the previous image for rollback (non-secret identity only).
PREVIOUS_TAG=""
if [[ -n "$RUNNING_ID" ]]; then
  PREVIOUS_TAG="$(docker inspect "$CONTAINER" --format '{{.Config.Image}}')"
  cat >"$ROLLBACK_STATE" <<EOF
previous_commit_sha=$(python3 - "$DEPLOY_STATE" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
try:
    print(json.loads(p.read_text()).get("commit_sha", "unknown"))
except Exception:
    print("unknown")
PY
)
previous_image_id=$RUNNING_ID
previous_image_tag=$PREVIOUS_TAG
recorded_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF
  log "rollback target recorded: $PREVIOUS_TAG ($RUNNING_ID)"
fi

write_override() {
  local tag="$1"
  cat >"$OVERRIDE_FILE" <<EOF
# Managed by scripts/reconcile_paper_deployment.sh — do not edit by hand.
services:
  ${SERVICE}:
    image: ${tag}
EOF
  chmod 0644 "$OVERRIDE_FILE"
}

compose_up() {
  local tag="$1"
  write_override "$tag"
  docker compose -p aitos-paper-run \
    -f "$COMPOSE_FILE" \
    -f "$OVERRIDE_FILE" \
    up -d --no-deps --force-recreate --remove-orphans=false "$SERVICE"
}

wait_for_health() {
  local deadline=$(( $(date +%s) + HEALTH_TIMEOUT_SECONDS ))
  while (( $(date +%s) < deadline )); do
    if curl -fsS --max-time 4 "$LIVE_URL" >/dev/null 2>&1; then
      if curl -fsS --max-time 6 "$HEALTH_URL" 2>/dev/null | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(1)
sys.exit(0 if d.get("status") == "healthy" and d.get("startup_ready") is True and d.get("snapshot_stale") is False else 1)
'; then
        return 0
      fi
    fi
    sleep 3
  done
  return 1
}

record_deployment() {
  local tag="$1" digest="$2" outcome="$3"
  python3 - "$DEPLOY_STATE" "$SOURCE_SHA" "$HEAD_SHA" "$tag" "$digest" "$outcome" "$RUNNING_ID" "$PREVIOUS_TAG" <<'PY'
import json, pathlib, sys
path, sha, build_head_sha, tag, digest, outcome, prev_id, prev_tag = sys.argv[1:9]
payload = {
    "commit_sha": sha,
    "build_head_sha": build_head_sha,
    "image_tag": tag,
    "image_digest": digest,
    "outcome": outcome,
    "previous_image_id": prev_id,
    "previous_image_tag": prev_tag,
    "timestamp_utc": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
    "mode": "paper",
}
pathlib.Path(path).write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
PY
}

# ---------------------------------------------------------------------------
# 4. Deploy and verify, rolling back on failure
# ---------------------------------------------------------------------------
log "recreating $SERVICE with $TARGET_TAG"
if compose_up "$TARGET_TAG"; then
  if wait_for_health; then
    ACTUAL_ID="$(docker inspect "$CONTAINER" --format '{{.Image}}')"
    if [[ "$ACTUAL_ID" != "$TARGET_ID" ]]; then
      log "ERROR: running image $ACTUAL_ID != expected $TARGET_ID"
    else
      log "health verified; running digest matches $TARGET_DIGEST"
      record_deployment "$TARGET_TAG" "$TARGET_DIGEST" "verified"
      exit 0
    fi
  else
    log "ERROR: health verification timed out after ${HEALTH_TIMEOUT_SECONDS}s"
  fi
else
  log "ERROR: compose up failed"
fi

if [[ -n "${PREVIOUS_TAG:-}" ]] && docker image inspect "$PREVIOUS_TAG" >/dev/null 2>&1; then
  log "rolling back to last known healthy image $PREVIOUS_TAG"
  if compose_up "$PREVIOUS_TAG" && wait_for_health; then
    record_deployment "$PREVIOUS_TAG" "$PREVIOUS_TAG@$RUNNING_ID" "rolled_back"
    die "deployment failed; successfully rolled back to $PREVIOUS_TAG"
  fi
  die "deployment failed AND rollback failed; manual intervention required"
fi
die "deployment failed; no viable rollback image recorded"
