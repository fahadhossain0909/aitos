# AITOS Deployment Verification (Paper-Only)

## 1. P0 Image Mismatch — Root Cause

At baseline:
- GitHub PR #285 head: `8ab8f5990c2af143f095224c02fbe09b91d056d2`
- VPS checkout `/home/aitos/aitos-pr285`: `8ab8f599` (clean, in sync with remote)
- Built image `aitos:pr285-8ab8f599` (`sha256:365d65907c52…`) existed, plus an unused override `/tmp/aitos-pr285-8ab8f599-image-override.yml`
- Running Paper container used `aitos:pr285-2bc39c2e` (`sha256:343aed58c8c2…`) via active override `/tmp/aitos-pr285-2bc39c2e-image-override.yml`

**Root cause:** deployment was driven by ad-hoc `/tmp/aitos-pr285-*-image-override.yml` files with no single source of truth tying the running container digest to the verified PR commit. Stale override files remained and were passed to `docker compose up`, so recreation used the older tag even after newer images were built and rollback state recorded. Image digest verification and infrastructure health preflight were missing from the reconciliation step.

## 2. Reconciliation Mechanism

Added `scripts/reconcile_paper_deployment.sh`:
1. Resolves target commit from `git rev-parse HEAD` (requires clean tracked tree) and cross-checks GitHub PR #285 head via authoritative `gh api repos/.../pulls/285` (with brief propagation retry).
2. Builds `aitos:<12-char-sha>` immutably with `aitos.commit.sha` label if absent; resolves content digest (`sha256:...`).
3. Preflights all authoritative infrastructure containers (`postgres`, `redis`, `clickhouse`, `neo4j`) as `true:healthy` before deployment.
4. Idempotency gate: exits 0 without recreation when running image ID, running state and health already match target.
5. Writes a single canonical override `image-override.yml` in the stack directory and calls `docker compose -p aitos-paper-run -f docker-compose.yml -f image-override.yml up -d --no-deps --force-recreate aitos-paper` (never touches infrastructure or volumes).
6. Verifies `/live` (probe port 18092) and `/health` (`status=healthy`, `startup_ready=true`, `snapshot_stale=false`), then verifies `docker inspect .Image == target ID`.
7. Records `commit_sha`, `image_tag`, `image_digest`, `outcome`, previous image ID/tag and UTC timestamp in `~/.aitos-deploy/paper-deployment.json`; writes `~/.aitos-deploy/paper-rollback.json` before mutation.
8. On verification failure, rolls back to the recorded previous image and re-verifies health.

Never deletes PostgreSQL, Redis, ClickHouse or Neo4j volumes; never switches to live trading.

## 3. Final Deployment Evidence

| Item | Value |
| --- | --- |
| GitHub PR #285 head SHA | `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4` |
| Branch | `perf/latency-remediation-2026-12-22` |
| VPS checkout HEAD SHA | `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4` |
| Running image tag | `aitos:pr285-c57d6d8f2cbb` |
| Running image ID / digest | `sha256:cd262ad11e495a3898b7bcdc1cf70da6f210faeb1cbd388bd100219afc0bd10d` |
| Previous healthy image (rollback target) | `aitos:pr285-eae24a8f4072` / `sha256:1287f67e5d127b41a25f06786744df7498656359c6b6733289130ed6d577633f` |
| Deployment timestamp | `2026-12-30T17:53:22Z` (health verified `17:53:44Z`) |
| Deployment outcome | `verified` (`~/.aitos-deploy/paper-deployment.json`) |
| Trading mode | `paper` (`live_submissions=0`) |

### Container State After Deployment

| Container | Image | Health | Restarts | OOM |
| --- | --- | --- | ---: | --- |
| `aitos-paper-run` | `aitos:pr285-c57d6d8f2cbb` | healthy | 0 | false |
| `aitos-paper-run-postgres` | `postgres:16-alpine` | healthy | 0 | false |
| `aitos-paper-run-redis` | `redis:7.2-alpine` | healthy | 0 | false |
| `aitos-paper-run-clickhouse` | `clickhouse/clickhouse-server:24.3-alpine` | healthy | 0 | false |
| `aitos-paper-run-neo4j` | `neo4j:5.19-community` | healthy | 0 | false |

### Endpoint Verification

- `http://127.0.0.1:18090/health` → HTTP 200 `healthy`, `startup_ready=true`, `snapshot_stale=false`
- `http://127.0.0.1:18090/health/live` → HTTP 200 `alive`
- `http://127.0.0.1:18090/health/ready` → HTTP 200 `healthy` (dependency-aware readiness summary)
- `http://127.0.0.1:18092/live` → HTTP 200 `alive` (independent thread-backed probe)
- `http://127.0.0.1:18090/metrics` → HTTP 200 Prometheus text

## 4. Compose Project Label Observation

Compose labels on the live stack show three project names sharing one external network `aitos-audit_default` and one compose file `/home/aitos/aitos-paper-run-clean/docker-compose.yml`:
- `aitos-paper-run`: `aitos-paper`, `postgres`
- `aitos-audit`: `redis`, `clickhouse`, `neo4j`

This separation is historical from earlier project creation with `--env-file /tmp/opencode/aitos-audit/.env`. It is functionally coherent (shared names, network, volumes, env file) and was **not** blindly merged. The reconciler pins `-p aitos-paper-run` with explicit `-f` files and `--no-deps`, so it is unaffected by the label split.

## 5. Incident During Acceptance

A `/tmp/opencode` root-owned recreation during host maintenance replaced two ClickHouse bind-mounted config files (`config.d/aitos.xml`, `users.d/aitos.xml`) with empty directories, causing ClickHouse restart failure (exit 127). Restored both files byte-for-byte from canonical `/home/aitos/aitos-paper-run-clean/config/clickhouse/...` and restarted the existing container with no volume deletion or data loss. Added infrastructure health preflight to `reconcile_paper_deployment.sh` so an unhealthy dependency now fails fast with an explicit error instead of deploying an incomplete stack.

## 6. Smoke and Soak

- 5-minute paper smoke (`docs/audit/evidence/smoke-c57d6d8f2cbb.jsonl`): **10/10 healthy probes, 0 degraded, 0 container restarts, 0 OOM**.
- 30-minute paper soak (`docs/audit/evidence/soak30-c57d6d8f2cbb.jsonl`): see `production-readiness-final.md` for complete results.

## 6.1 Final Docs-Only Commit Semantics

The code verified by smoke and 30-minute soak is `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4` (`aitos:pr285-c57d6d8f2cbb`, digest `sha256:cd262ad11e495a3898b7bcdc1cf70da6f210faeb1cbd388bd100219afc0bd10d`). Subsequent commits after that verification are audit-documentation only; `scripts/reconcile_paper_deployment.sh` is re-run after each commit so the running image tag always equals the current PR #285 head SHA. The authoritative runtime SHA, image digest and UTC timestamp are recorded in `~/.aitos-deploy/paper-deployment.json` and can be cross-checked against `gh api repos/fahadhossain0909/aitos/pulls/285 --jq .head.sha`. Application code in the deployed image is byte-identical to the soak-tested build.

## 7. CI Status on Final PR Head

All 19 GitHub check-runs for `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4` completed with `conclusion=success`, including `Unit & Integration Tests (3.10/3.11/3.12)`, `Python Formatting Check`, `Lint & Code Quality`, `Formatting and safe lint checks (no writes)`, `Security Scan`, `Docker & Compose Validation`, `CI Results`.

Local verification on CI-equivalent Python 3.12 image: **4109 passed, 1 skipped-group (71), 1 environment-only failure** (`test_neo4j_round_trip` expects CI password `ci-neo4j-password`; passed with a temporary CI-equivalent Neo4j container). Black (`1106 files unchanged`), flake8 (`0`), isort (`--check-only` clean) all pass.
