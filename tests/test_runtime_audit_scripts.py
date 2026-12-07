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
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    assert 'live_stream = "stream:market.ticker"' in workflow
    assert "XINFO" in workflow
    assert "hmie-universe-context-v1" in workflow


def test_staging_soak_embedded_python_is_syntactically_valid():
    import ast
    import textwrap

    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    command = (
        'if ! AITOS_HEALTH_HTTP_STATUS="$SOAK_HEALTH_HTTP" '
        'AITOS_HEALTH_BODY="$SOAK_HEALTH_BODY" '
        'REDIS_PASSWORD="$REDIS_PASSWORD" python3 -c \''
    )
    source = workflow.split(command, 1)[1].split("\n                '; then", 1)[0]
    ast.parse(textwrap.dedent(source))


def test_staging_soak_preserves_http_503_health_evidence():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    assert "SOAK_HEALTH_HTTP=" in workflow
    assert 'health_http_status != "200"' in workflow
    assert 'data.get("status") != "healthy"' in workflow
    assert "SOAK_HEALTH_BODY" in workflow


def test_audit_shell_helpers_pass_bash_syntax_check():
    import shutil
    import subprocess

    bash = shutil.which("bash")
    if bash is None:
        return
    for relative in (
        "scripts/paper_runtime_audit.sh",
        "scripts/clickhouse_runtime_forensics.sh",
    ):
        subprocess.run([bash, "-n", str(ROOT / relative)], check=True)


def test_staging_deploy_requires_sustained_soak_profile():
    workflow = (ROOT / ".github" / "workflows" / "staging-cd.yml").read_text(
        encoding="utf-8"
    )
    gate = workflow.split('case "${DEPLOYMENT_MODE:-}" in', 1)[1]
    deploy = gate.split("deploy)", 1)[1].split(";;", 1)[0]
    assert "standard|extended" in deploy
    assert "5-minute smoke profile" in deploy
    assert "TEST_PROFILE" in workflow
