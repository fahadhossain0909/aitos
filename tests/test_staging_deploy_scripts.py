"""Regression checks for staging CPU and rollback safety defaults."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_staging_deployment_reserves_cpu_headroom_for_scanner_runtime():
    script = (ROOT / "scripts" / "deploy_staging_remote.sh").read_text(encoding="utf-8")

    assert "AITOS_TUNING_ANALYSIS_EXPENSIVE_ANALYSIS_CONCURRENCY=3" in script
    assert "AITOS_TUNING_HARDWARE_CPU_WORKER_BUDGET=3" in script
    assert "AITOS_TUNING_ANALYSIS_TIMEOUT_SECONDS=8" in script
    assert "AITOS_SCANNER_CPU_WORKERS=3" in script


def test_staging_runtime_audit_requires_main_and_worker_cpu_profiles():
    deploy = (ROOT / "scripts" / "deploy_staging_remote.sh").read_text(encoding="utf-8")
    audit = (ROOT / "scripts" / "paper_runtime_audit.sh").read_text(encoding="utf-8")
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )

    assert "AITOS_CPU_PROFILE_WINDOW_SECONDS=30" in deploy
    assert "AITOS_RUNTIME_CALLGRAPH_PATH=/tmp/aitos-runtime-callgraph.json" in deploy
    assert "AITOS_CPU_PROFILE_DELAY_SECONDS=180" in deploy
    assert "AITOS_SCANNER_CPU_PROFILE_DIR=/tmp/aitos-scanner-cpu-profiles" in deploy
    assert "AITOS_SCANNER_CPU_PROFILE_LIMIT=3" in deploy
    assert "AITOS_CLICKHOUSE_SERVER_LATENCY_DIAGNOSTICS=true" in deploy
    assert 'docker cp "$PAPER_CONTAINER":/tmp/aitos-cpu-profile.pstats' in audit
    assert 'PAPER_CONTAINER="${AITOS_PAPER_CONTAINER:-aitos-paper}"' in audit
    assert "aitos-cpu-profile.pstats.json" in audit
    assert "aitos-runtime-callgraph.json" in audit
    assert "--require-runtime-callgraph" in audit
    assert "{{.BlockIO}}" in audit
    assert "{{.NetIO}}" in audit
    assert "--require-cpu-profile" in audit
    assert "--require-scanner-worker-profile" in audit
    assert "--require-clickhouse-server-latency" in audit
    assert "--require-ws-receive-telemetry" in audit
    assert "timedatectl show -p NTPSynchronized" in audit
    assert "--require-ntp-sync" in audit
    assert "scp -r" in workflow
    assert "aitos-staging-audit/cpu-profile" in workflow


def test_staging_rollback_preflight_requires_immutable_image_and_explicit_degraded_override():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )

    assert "allow_degraded_previous_paper:" in workflow
    assert "default: false" in workflow
    assert 'docker image inspect "$previous_image"' in workflow
    assert '[[ "$health" == healthy ]]' in workflow
    assert "ALLOW_DEGRADED_PREVIOUS_PAPER" in workflow
    assert '[[ "${ALLOW_DEGRADED_PREVIOUS_PAPER:-false}" == "true" ]]' in workflow
    assert "Explicit degraded-baseline override accepted" in workflow
    assert "rollback cannot be represented as a healthy service recovery" in workflow
    assert "ready?compact=market-data" in workflow



def test_staging_deployment_captures_latency_baseline_before_source_replacement():
    deploy = (ROOT / "scripts" / "deploy_staging_remote.sh").read_text(encoding="utf-8")

    baseline_capture = deploy.index("Partial-improvement rollback baseline saved")
    source_replacement = deploy.index("find \"$APP_DIR\" -mindepth 1 -maxdepth 1 -exec rm -rf")
    assert baseline_capture < source_replacement
    assert ".aitos-staging-previous-health.json" in deploy
    assert "scanner_symbol_p95_ms" in deploy
    assert "event_loop_p95_ms" in deploy


def test_rollback_preserves_measured_partial_improvement_without_strict_readiness():
    rollback = (ROOT / "scripts" / "rollback_deploy.sh").read_text(encoding="utf-8")

    comparison = rollback.index("staging_candidate_improvement.py")
    rollback_mutation = rollback.index('echo "Rolling back AITOS runtime')
    assert comparison < rollback_mutation
    assert "candidate_improved=true" in rollback
    assert "measured partial improvement; preserving it" in rollback

def test_rollback_skips_when_preflight_failed_before_runtime_mutation():
    script = (ROOT / "scripts" / "rollback_deploy.sh").read_text(encoding="utf-8")

    skip_guard = script.index("No rollback state was recorded")
    image_validation = script.index('if [[ ! "$IMAGE" =~')
    assert skip_guard < image_validation


def test_rollback_verifies_immutable_image_before_health_wait():
    script = (ROOT / "scripts" / "rollback_deploy.sh").read_text(encoding="utf-8")

    identity_check = script.index("Rollback image identity restored")
    health_wait = script.index("deadline=$((SECONDS + 300))")
    assert identity_check < health_wait
    assert (
        "Rollback immutable image identity, process liveness and strict readiness gates passed."
        in script
    )
    assert "strict application readiness did not recover" in script
    assert "for port in 8092 8090" in script
    assert "/ready?compact=market-data" in script
    assert "aitos-storage-maintenance redis-stream-archive" in script


def test_paper_compose_liveness_probe_is_independent_of_market_data_readiness():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    paper_service = compose.split("  aitos-paper:\n", 1)[1].split(
        "\n  aitos-learning:", 1
    )[0]

    assert "http://127.0.0.1:8092/live" in paper_service
    assert "/proc/1/cmdline" not in paper_service


def test_staging_paper_startup_waits_for_strict_readiness_after_process_liveness():
    script = (ROOT / "scripts" / "staging_soak_readiness.sh").read_text(
        encoding="utf-8"
    )

    assert 'if [ "$PAPER_HEALTH" = healthy ]; then' in script
    assert "http://127.0.0.1:8092/ready?compact=market-data" in script
    assert "PAPER_READY=true" in script


def test_paper_health_server_starts_before_durable_recovery_initialization():
    source = (ROOT / "run_paper_trading.py").read_text(encoding="utf-8")

    assert source.index("await health_server.start()") < source.index(
        "await trade_state_persistence.initialize()"
    )
    assert "health_server.register_modules(agents)" in source
    assert "health_server.set_startup_ready(position_recovery_ready)" in source


def test_rollback_preflight_uses_process_liveness_and_legacy_readiness_fallback():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    rollback = (ROOT / "scripts" / "rollback_deploy.sh").read_text(encoding="utf-8")

    assert "docker exec aitos-paper python3 -c" in workflow
    assert (
        "for container in aitos-learning aitos-redis aitos-clickhouse aitos-neo4j"
        in workflow
    )
    assert "for port in 8092 8090" in workflow
    assert "for port in 8092 8090" in rollback
    assert "process_live=true" in rollback


def test_staging_memory_budget_is_bounded_for_the_target_vps():
    deploy = (ROOT / "scripts" / "deploy_staging_remote.sh").read_text(encoding="utf-8")
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )

    assert "STAGING_MIN_MEMORY_KB:=7340032" in deploy
    assert "STAGING_MIN_VCPUS:=2" in deploy
    assert "REDIS_MAXMEMORY=1gb" in deploy
    assert "REDIS_MEM_LIMIT=1280m" in deploy
    assert "CLICKHOUSE_MEM_LIMIT=1536m" in deploy
    assert "NEO4J_PAGECACHE_SIZE=512m" in deploy
    assert "NEO4J_HEAP_MAX_SIZE=512m" in deploy
    assert "NEO4J_MEM_LIMIT=1280m" in deploy
    assert "AITOS_TRADING_MEM_LIMIT=1536m" in deploy
    assert "LEARNING_MEM_LIMIT=384m" in deploy
    assert "REDIS_ARCHIVE_MEM_LIMIT=192m" in deploy
    assert "STORAGE_MAINTENANCE_MEM_LIMIT=128m" in deploy
    assert 'mem_limit: "${REDIS_MEM_LIMIT:-2.5g}"' in compose
    assert 'mem_limit: "${REDIS_ARCHIVE_MEM_LIMIT:-256m}"' in compose
    assert '"${NEO4J_PAGECACHE_SIZE:-1G}"' in compose
    assert '"${NEO4J_HEAP_MAX_SIZE:-1G}"' in compose
    assert "STAGING_MIN_MEMORY_KB: ${{ env.STAGING_MIN_MEMORY_KB }}" in workflow
    assert "STAGING_MIN_VCPUS: ${{ env.STAGING_MIN_VCPUS }}" in workflow
    assert "STAGING_MIN_MEMORY_KB,STAGING_MIN_VCPUS" in workflow


def test_staging_deployment_is_paper_only_and_uses_simulated_execution():
    deploy = (ROOT / "scripts" / "deploy_staging_remote.sh").read_text(encoding="utf-8")
    runner = (ROOT / "run_paper_trading.py").read_text(encoding="utf-8")
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")

    assert "AITOS_MODE=paper" in deploy
    assert "LIVE_TRADING_ENABLED=false" in deploy
    assert "AITOS_LIVE_EXECUTION_ENABLED=false" in deploy
    assert "BINANCE_API_KEY=" in deploy
    assert "BINANCE_API_SECRET=" in deploy
    assert "AITOS_BINANCE_FUTURES_ENVIRONMENT=mainnet" in deploy
    assert "raw_order_executor = SimulatedOrderExecutor(" in runner
    assert "raw_order_executor.bind_postgres_intent_store(canonical_intents)" in runner
    assert (
        "paper_order_executor = IdempotentOrderExecutor(raw_order_executor)" in runner
    )
    assert "order_executor=paper_order_executor" in runner
    assert "profiles: [live]" in compose
    assert (
        "docker compose up -d aitos-paper aitos-learning aitos-storage-maintenance"
        in deploy
    )


def test_rollback_preflight_allows_stopped_archive_with_matching_immutable_image():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    rollback = (ROOT / "scripts" / "rollback_deploy.sh").read_text(encoding="utf-8")

    assert '[[ "$archive_state" == running || "$archive_state" == exited ]]' in workflow
    assert '[[ "$archive_id" == "$previous_id" ]]' in workflow
    assert "AITOS_ROLLBACK_ARCHIVE_WAS_RUNNING" in workflow
    assert 'if [[ "$ARCHIVE_WAS_RUNNING" == false ]]' in rollback
    assert "docker compose stop redis-stream-archive" in rollback
    assert (
        '[[ "$ARCHIVE_WAS_RUNNING" == true && "$archive_state" == running ]]'
        in rollback
    )
    assert (
        '[[ "$ARCHIVE_WAS_RUNNING" == false && "$archive_state" == exited ]]'
        in rollback
    )


def test_staging_audit_workspace_is_cleared_before_steps_can_be_skipped():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    init = workflow.split("Initialize isolated staging audit workspace", 1)[1].split(
        "Verify previous immutable rollback target", 1
    )[0]
    assert 'rm -rf "$AUDIT_DIR"' in init
    assert "run_id=$AITOS_AUDIT_RUN_ID" in init
    assert "run_attempt=$AITOS_AUDIT_RUN_ATTEMPT" in init
    assert "commit_sha=$AITOS_AUDIT_COMMIT" in init


def test_clickhouse_merge_forensics_casts_system_merge_counters_before_sum():
    audit = (ROOT / "scripts" / "paper_runtime_audit.sh").read_text(encoding="utf-8")
    assert "sum(toUInt64OrZero(toString(bytes_read_uncompressed)))" in audit
    assert "sum(toUInt64OrZero(toString(bytes_written_uncompressed)))" in audit


def test_staging_artifact_retrieval_requires_matching_run_attempt_and_commit():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    retrieval = workflow.split("Retrieve staging audit report", 1)[1].split(
        "Print staging audit report", 1
    )[0]
    assert 'grep -Fxq "run_id=$GITHUB_RUN_ID"' in retrieval
    assert 'grep -Fxq "run_attempt=$GITHUB_RUN_ATTEMPT"' in retrieval
    assert 'grep -Fxq "commit_sha=$GITHUB_SHA"' in retrieval
    assert 'if [[ "$metadata_valid" == true ]]; then' in retrieval
    assert (
        "refusing to retrieve remote files that may belong to an older run" in retrieval
    )
    assert "NOT_RUN: no matching run-scoped audit metadata" in retrieval


def test_staging_workflow_collects_active_binance_recovery_evidence():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    assert "Observe active Binance reconnect and book-resync telemetry" in workflow
    assert "--target binance=http://127.0.0.1:8092/health" in workflow
    assert "--expected-venues binance" in workflow
    assert "venue-recovery.json" in workflow
    assert "steps.venue_recovery_observation.outcome == 'failure'" in workflow


def test_staging_credentials_are_generated_once_and_postgres_dsn_is_wired():
    deploy = (ROOT / "scripts" / "deploy_staging_remote.sh").read_text(encoding="utf-8")
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    env_example = (ROOT / ".env.example").read_text(encoding="utf-8")

    assert "saved_secret POSTGRES_PASSWORD" in deploy
    assert 'POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-$(openssl rand -hex 32)}"' in deploy
    assert "POSTGRES_PASSWORD=%s" in deploy
    assert "urllib.parse.quote" in deploy
    assert "AITOS_POSTGRES_OMS_DSN=$AITOS_POSTGRES_OMS_DSN" in deploy
    assert (
        'POSTGRES_PASSWORD: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"'
        in compose
    )
    assert "profiles: [live]" in compose
    assert "postgres: {condition: service_healthy}" in compose
    assert "POSTGRES_PASSWORD=" in env_example
    assert "AITOS_POSTGRES_OMS_DSN=" in env_example


def test_production_cd_persists_generated_database_credentials_without_required_github_db_secrets():
    workflow = (ROOT / ".github" / "workflows" / "cd.yml").read_text(encoding="utf-8")

    assert "saved_db_secret REDIS_PASSWORD" in workflow
    assert "saved_db_secret CLICKHOUSE_PASSWORD" in workflow
    assert "saved_db_secret NEO4J_PASSWORD" in workflow
    assert "saved_db_secret POSTGRES_PASSWORD" in workflow
    assert "openssl rand -hex 32" in workflow
    assert 'chmod 600 "$DB_SECRETS_FILE"' in workflow
    assert "AITOS_POSTGRES_OMS_DSN=$AITOS_POSTGRES_OMS_DSN" in workflow
    assert "PostgreSQL data exists but its password is missing" in workflow
    assert (
        "for name in DEPLOY_HOST DEPLOY_USER DEPLOY_SSH_KEY AITOS_DATA_DISK_UUID"
        in workflow
    )


def test_database_compose_has_no_insecure_password_fallbacks():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    env_example = (ROOT / ".env.example").read_text(encoding="utf-8")

    assert "changeme" not in compose
    assert "CLICKHOUSE_PASSWORD:?CLICKHOUSE_PASSWORD is required" in compose
    assert "NEO4J_PASSWORD:?NEO4J_PASSWORD is required" in compose
    assert "REDIS_PASSWORD=" in env_example
    assert "CLICKHOUSE_PASSWORD=" in env_example
    assert "NEO4J_PASSWORD=" in env_example
    assert "POSTGRES_PASSWORD=" in env_example


def test_postgres_data_directory_is_part_of_durable_storage_bootstrap():
    bootstrap = (ROOT / "scripts" / "bootstrap_storage.sh").read_text(encoding="utf-8")
    deploy = (ROOT / "scripts" / "deploy_staging_remote.sh").read_text(encoding="utf-8")
    workflow = (ROOT / ".github" / "workflows" / "cd.yml").read_text(encoding="utf-8")

    assert "databases/postgres" in bootstrap
    assert "POSTGRES_DATA_DIR=$AITOS_DATA_ROOT/databases/postgres" in deploy
    assert "POSTGRES_DATA_DIR=$AITOS_DATA_ROOT/databases/postgres" in workflow
    assert "databases/postgres" in workflow


def test_compose_validation_uses_only_ci_placeholder_database_credentials():
    ci_workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text(
        encoding="utf-8"
    )
    market_workflow = (
        ROOT / ".github" / "workflows" / "market-data-contract-audit.yml"
    ).read_text(encoding="utf-8")

    for workflow in (ci_workflow, market_workflow):
        assert "REDIS_PASSWORD=ci-only-not-used" in workflow
        assert "CLICKHOUSE_PASSWORD=ci-only-not-used" in workflow
        assert "NEO4J_PASSWORD=ci-only-not-used" in workflow
        assert "POSTGRES_PASSWORD=ci-only-not-used" in workflow


def test_ci_runs_postgres_compose_first_boot_and_redeploy_smoke():
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")

    assert (
        "Verify PostgreSQL Compose initialization and persistent redeploy" in workflow
    )
    assert "docker compose --profile live up -d postgres" in workflow
    assert "docker compose --profile live restart postgres" in workflow
    assert 'PGPASSWORD="$POSTGRES_PASSWORD"' in workflow
    assert "POSTGRES_DATA_DIR=/tmp/aitos-ci-postgres-" in workflow


def test_reconcile_deployment_accepts_git_worktrees_and_requires_healthy_baseline():
    script = (ROOT / "scripts" / "reconcile_paper_deployment.sh").read_text(
        encoding="utf-8"
    )

    assert 'REPO_DIR="${AITOS_REPO_DIR:-${HOME}/aitos-pr285-deploy}"' in script
    assert '[[ -e "$REPO_DIR/.git" ]]' in script
    assert "git status --porcelain=v1 --untracked-files=all" in script
    assert "AITOS_ALLOW_DEGRADED_PREVIOUS_PAPER" in script
    assert '"$RUNNING_STATE" != "true:healthy"' in script
    assert "previous paper container is not healthy" in script


def test_runtime_audit_supports_clean_run_container_names_and_optional_services():
    script = (ROOT / "scripts" / "paper_runtime_audit.sh").read_text(encoding="utf-8")

    assert 'PAPER_CONTAINER="${AITOS_PAPER_CONTAINER:-aitos-paper}"' in script
    assert 'REDIS_CONTAINER="${AITOS_REDIS_CONTAINER:-aitos-redis}"' in script
    assert (
        'CLICKHOUSE_CONTAINER="${AITOS_CLICKHOUSE_CONTAINER:-aitos-clickhouse}"'
        in script
    )
    assert 'NEO4J_CONTAINER="${AITOS_NEO4J_CONTAINER:-aitos-neo4j}"' in script
    assert 'read -r -a REQUIRED_CONTAINERS <<< "$AITOS_REQUIRED_CONTAINERS"' in script
    assert 'docker cp "$PAPER_CONTAINER":/tmp/aitos-cpu-profile.pstats' in script


def test_rollback_preserves_a_live_strict_ready_candidate_on_acceptance_failure():
    script = (ROOT / "scripts" / "rollback_deploy.sh").read_text(encoding="utf-8")

    candidate_guard = script.index(
        "Candidate image is live and strict-ready; preserving it"
    )
    rollback_mutation = script.index('echo "Rolling back AITOS runtime')
    assert candidate_guard < rollback_mutation
    assert 'candidate_state" == running' in script
    assert 'candidate_health" == healthy' in script
    assert 'candidate_id" != "$previous_id"' in script
    assert 'candidate_ready" == true' in script
    assert "/ready?compact=market-data" in script
    assert "Continue remediation from this image." in script
