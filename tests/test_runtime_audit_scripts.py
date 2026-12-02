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
