"""Regression tests for staging runtime audit shell and Redis backlog gates."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_paper_runtime_audit_uses_valid_shell_continuations():
    script = ROOT / "scripts" / "paper_runtime_audit.sh"
    lines = script.read_text(encoding="utf-8").splitlines()

    assignments = [
        line
        for line in lines
        if "AITOS_DIAGNOSTIC_LOG_MINUTES=" in line
        or "AITOS_CLICKHOUSE_CONTAINER=" in line
    ]
    assert len(assignments) == 2
    assert all(line.endswith("\\") for line in assignments)
    assert all(not line.endswith("\\\\") for line in assignments)


def test_staging_soak_checks_live_universe_group_on_ticker_stream():
    script = (ROOT / "scripts" / "staging_soak_observation.sh").read_text(
        encoding="utf-8"
    )
    assert 'live_stream = "stream:market.ticker"' in script
    assert "XINFO" in script
    assert "hmie-universe-context-v1" in script


def test_staging_soak_embedded_python_is_syntactically_valid():
    import ast
    import textwrap

    script = (ROOT / "scripts" / "staging_soak_observation.sh").read_text(
        encoding="utf-8"
    )
    marker = "python3 -c '"
    assert marker in script
    source = script.split(marker, 1)[1].split("\n    '; then", 1)[0]
    ast.parse(textwrap.dedent(source))


def test_staging_soak_preserves_http_503_health_evidence():
    script = (ROOT / "scripts" / "staging_soak_observation.sh").read_text(
        encoding="utf-8"
    )
    assert "SOAK_HEALTH_HTTP=" in script
    assert 'health_http_status != "200"' in script
    assert 'data.get("status") != "healthy"' in script
    assert "SOAK_HEALTH_BODY" in script


def test_paper_run_clean_soak_script_is_valid_and_records_latency_evidence():
    import subprocess

    script = ROOT / "scripts" / "paper_run_clean_soak.sh"
    result = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    source = script.read_text(encoding="utf-8")
    acceptance = (ROOT / "scripts" / "latency_stability_acceptance.py").read_text(
        encoding="utf-8"
    )
    assert "latency_stability_acceptance.py" in source
    assert "--smoke-seconds" in source
    assert "--soak-seconds" in source
    for token in (
        "event_loop_p95_ms",
        "consumer_semaphore_wait_p95_ms",
        "scanner_timeouts",
        "persistence_pending_batches",
        "persistence_pending_rows",
        "redis_aof_last_write_status",
        "RestartCount",
    ):
        assert token in acceptance


def test_audit_shell_helpers_pass_bash_syntax_check():
    import shutil
    import subprocess

    bash = shutil.which("bash")
    if bash is None:
        return
    for relative in (
        "scripts/paper_runtime_audit.sh",
        "scripts/redis_rtt_server_forensics.sh",
        "scripts/clickhouse_runtime_forensics.sh",
        "scripts/staging_soak_readiness.sh",
        "scripts/staging_soak_observation.sh",
        "scripts/strategy_trade_lifecycle_audit.sh",
        "scripts/backup_vps_authoritative_data.sh",
        "scripts/restore_drill_vps.sh",
    ):
        subprocess.run([bash, "-n", str(ROOT / relative)], check=True)


def test_staging_deploy_requires_sustained_soak_profile():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    gate = workflow.split('case "${DEPLOYMENT_MODE:-}" in', 1)[1]
    deploy = gate.split("deploy)", 1)[1].split(";;", 1)[0]
    assert "standard|extended" in deploy
    assert "smoke)" in gate
    assert "5-minute smoke profile" in gate
    assert "TEST_PROFILE" in workflow


def test_redis_forensics_measures_from_paper_container_and_reads_server_execution():
    script = (ROOT / "scripts" / "redis_rtt_server_forensics.sh").read_text(
        encoding="utf-8"
    )
    assert "AITOS_REDIS_APP_CONTAINER" in script
    assert 'docker exec -i -e REDIS_PASSWORD="$REDIS_PASSWORD"' in script
    assert "redis.Redis(" in script
    assert "INFO commandstats" in script
    assert "LATENCY HISTOGRAM XADD" in script
    assert "SLOWLOG GET 128" in script


def test_startup_readiness_logs_http_status_and_unhealthy_modules_without_json_traceback():
    script = (ROOT / "scripts" / "staging_soak_readiness.sh").read_text(
        encoding="utf-8"
    )
    startup = script.split("=== WAITING FOR PAPER STARTUP", 1)[1].split(
        "=== EXACT IMAGE IDENTITY ===", 1
    )[0]
    assert "READY_HTTP=" in startup
    assert "unhealthy_modules=" in startup
    assert "curl -fsS" not in startup


def test_clickhouse_forensics_casts_string_compatible_counters_before_aggregation():
    script = (ROOT / "scripts" / "clickhouse_runtime_forensics.sh").read_text(
        encoding="utf-8"
    )
    assert "sum(toUInt64OrZero(toString(rows))) AS rows" in script
    assert "sum(toUInt64OrZero(toString(bytes_on_disk)))" in script
    assert "sum(toUInt64OrZero(toString(written_rows)))" in script
    assert "sum(toUInt64OrZero(toString(written_bytes)))" in script
    assert "sumIf(toUInt64OrZero(toString(rows)), event_type = 'MergeParts')" in script
    assert (
        "sumIf(toUInt64OrZero(toString(size_in_bytes)), event_type = 'MergeParts')"
        in script
    )


def test_strategy_trade_audit_marks_empty_trade_history_and_redis_auth_failures():
    script = (ROOT / "scripts" / "strategy_trade_lifecycle_audit.sh").read_text(
        encoding="utf-8"
    )

    assert "PROFITABILITY EVIDENCE: INSUFFICIENT" in script
    assert "Decision evidence quality" in script
    assert "rest_fallback" in script
    assert "zero_ofi_confidence" in script
    assert "negative_statistical_ev" in script
    assert "order_execution_ledger" in script
    assert "paper_closed_trade_ledger" in script
    assert "Redis authentication failures:" in script
    assert "HELLO must be called with the client already authenticated" in script
    assert "oom_killed={{.State.OOMKilled}}" in script


def test_authoritative_backup_fails_closed_and_targets_running_oms_postgres():
    script = (ROOT / "scripts" / "backup_vps_authoritative_data.sh").read_text(
        encoding="utf-8"
    )
    assert "AITOS_POSTGRES_CONTAINER:-aitos-paper-run-postgres" in script
    assert "POSTGRES_USER:-aitos_oms" in script
    assert "POSTGRES_DB:-aitos_oms" in script
    assert 'require_container "$PG_CONTAINER"' in script
    assert "BACKED_UP_COMPONENTS+=(postgres)" in script
    assert "expected all four authoritative components" in script
    assert "pg_restore -l /dump/aitos.dump" in script
    assert 'REDISCLI_AUTH="$REDIS_PASSWORD"' in script
    assert "redis-cli --no-auth-warning -a" not in script


def test_restore_drill_requires_and_actually_restores_postgres_backup():
    script = (ROOT / "scripts" / "restore_drill_vps.sh").read_text(encoding="utf-8")
    assert "required backup artifact missing or empty" in script
    assert "postgres/aitos.dump" in script
    assert "pg_restore -U drill -d aitos_oms" in script
    assert "PG_TABLES=" in script
    assert '[ "${PG_TABLES}" -gt 0 ]' in script


def test_redis_password_is_not_passed_in_redis_process_arguments():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    redis_service = compose.split("\n  redis:\n", 1)[1].split(
        "\n  redis-dlq-retention:", 1
    )[0]
    assert 'entrypoint: ["/bin/sh", "-ec"]' in redis_service
    assert "exec redis-server /tmp/redis.conf" in redis_service
    assert "printf 'requirepass %s\\n'" in redis_service
    assert "- --requirepass" not in redis_service
    assert "redis-cli --no-auth-warning -a" not in redis_service
    assert "chmod 600 /tmp/redis.conf" in redis_service
    assert "printenv REDIS_PASSWORD" in redis_service
    assert "printenv CLICKHOUSE_PASSWORD" in compose
    assert "printenv POSTGRES_USER" in compose
    assert "printenv POSTGRES_DB" in compose


def test_clickhouse_backup_and_healthcheck_use_password_environment_not_argv():
    backup = (ROOT / "scripts" / "backup_vps_authoritative_data.sh").read_text(
        encoding="utf-8"
    )
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert '--password "$ch_pass"' not in backup
    assert "clickhouse-client" in backup
    assert '--user "$ch_user"' in backup
    clickhouse_health = next(
        line
        for line in compose.splitlines()
        if line.startswith("    healthcheck:") and "clickhouse-client" in line
    )
    assert "--password" not in clickhouse_health


def test_compose_policy_accepts_protected_redis_config_file():
    from runpy import run_path

    policy = run_path(str(ROOT / "scripts" / "validate_compose_policy.py"))
    config = {
        "services": {
            "redis": {
                "entrypoint": ["/bin/sh", "-ec"],
                "command": [
                    "set -eu\n"
                    "printf '%s\\n' 'appendonly yes'\n"
                    "printf '%s\\n' 'appendfsync everysec'\n"
                    "printf '%s\\n' 'maxmemory-policy noeviction'\n"
                    "printf 'maxmemory %s\\n' \"2gb\"\n"
                    "printf 'requirepass %s\\n' \"$(printenv REDIS_PASSWORD)\"\n"
                    "chmod 600 /tmp/redis.conf\n"
                    "exec redis-server /tmp/redis.conf"
                ],
                "environment": {"REDIS_PASSWORD": "ci-only-not-used"},
            },
            "aitos-storage-maintenance": {
                "environment": {"DATA_DISK_MIN_FREE_GB": "2.5"}
            },
            "aitos-paper": {"environment": {"REDIS_PASSWORD": "ci-only-not-used"}},
        }
    }

    assert policy["validate"](config) == []
