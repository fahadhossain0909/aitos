"""Tests for staging partial-improvement rollback decisions."""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "staging_candidate_improvement.py"


def _health(
    scanner_p95: float,
    event_loop_p95: float,
    *,
    status: str = "healthy",
    critical_status: str = "healthy",
) -> dict:
    return {
        "status": status,
        "readiness_summary": {
            "scanner_symbol_p95_ms": scanner_p95,
            "event_loop_lag_ms": {"p95_ms": event_loop_p95, "count": 120},
        },
        "modules": [
            {
                "module_id": "opportunity-scanner",
                "status": "healthy",
                "details": {
                    "scan_runtime": {
                        "symbol_execution": {"count": 12, "p95_ms": scanner_p95}
                    }
                },
            },
            {
                "module_id": "event-bus",
                "status": "degraded" if status == "degraded" else "healthy",
                "details": {
                    "publisher": {"redis_execute_latency": {"p95_ms": 90, "count": 120}}
                },
            },
            {
                "module_id": "risk-engine",
                "status": critical_status,
                "details": {},
            },
            {
                "module_id": "data-ingestion-service",
                "status": "healthy",
                "details": {
                    "canonical_persistence": {
                        "durable_completion": {"p95_ms": 400, "count": 120},
                        "batch_write": {"p95_ms": 300, "count": 120},
                        "queue_wait": {"p95_ms": 20, "count": 120},
                    }
                },
            },
        ],
    }


def _write(path: Path, payload: dict) -> None:
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_live_degraded_candidate_with_measured_latency_improvement_is_preserved(
    tmp_path,
):
    baseline_health = _health(2_000, 400)
    candidate_health = _health(1_200, 250, status="degraded")
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    _write(candidate, candidate_health)

    captured = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "capture",
            str(_write_json(tmp_path, baseline_health)),
            str(baseline),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert captured.returncode == 0, captured.stderr + captured.stdout

    compared = subprocess.run(
        [sys.executable, str(SCRIPT), "compare", str(baseline), str(candidate)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert compared.returncode == 0, compared.stderr + compared.stdout
    assert "PARTIAL_IMPROVEMENT scanner_symbol_p95_ms" in compared.stdout
    assert "PARTIAL_IMPROVEMENT event_loop_p95_ms" in compared.stdout


def _write_json(tmp_path: Path, payload: dict) -> Path:
    path = tmp_path / "health.json"
    _write(path, payload)
    return path



def test_preexisting_unhealthy_state_does_not_block_partial_improvement(tmp_path):
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    _write(
        baseline,
        {
            "health_status": "unhealthy",
            "module_statuses": {"event-bus": "unhealthy"},
            "dependency_statuses": {"redis": "degraded"},
            "metrics": {
                "scanner_symbol_p95_ms": {"value": 2_000, "count": 12},
                "event_loop_p95_ms": {"value": 400, "count": 120},
            },
        },
    )
    payload = _health(1_800, 360, status="unhealthy")
    payload["readiness_summary"] = {"dependencies": {"redis": "degraded"}}
    payload["modules"][1]["status"] = "unhealthy"
    _write(candidate, payload)

    compared = subprocess.run(
        [sys.executable, str(SCRIPT), "compare", str(baseline), str(candidate)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert compared.returncode == 0, compared.stderr + compared.stdout
    assert "PARTIAL_IMPROVEMENT scanner_symbol_p95_ms" in compared.stdout


def test_new_unhealthy_state_blocks_partial_improvement(tmp_path):
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    _write(
        baseline,
        {
            "health_status": "degraded",
            "module_statuses": {"event-bus": "degraded"},
            "dependency_statuses": {"redis": "degraded"},
            "metrics": {
                "scanner_symbol_p95_ms": {"value": 2_000, "count": 12},
                "event_loop_p95_ms": {"value": 400, "count": 120},
            },
        },
    )
    payload = _health(1_500, 300, status="unhealthy")
    payload["readiness_summary"] = {"dependencies": {"redis": "degraded"}}
    payload["modules"][1]["status"] = "unhealthy"
    _write(candidate, payload)

    compared = subprocess.run(
        [sys.executable, str(SCRIPT), "compare", str(baseline), str(candidate)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert compared.returncode == 1
    assert "introduced an unhealthy overall state" in compared.stdout


def test_new_dependency_degradation_blocks_partial_improvement(tmp_path):
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    _write(
        baseline,
        {
            "health_status": "degraded",
            "module_statuses": {"event-bus": "degraded"},
            "dependency_statuses": {"redis": "healthy"},
            "metrics": {
                "scanner_symbol_p95_ms": {"value": 2_000, "count": 12},
                "event_loop_p95_ms": {"value": 400, "count": 120},
            },
        },
    )
    payload = _health(1_500, 300, status="degraded")
    payload["readiness_summary"] = {"dependencies": {"redis": "degraded"}}
    _write(candidate, payload)

    compared = subprocess.run(
        [sys.executable, str(SCRIPT), "compare", str(baseline), str(candidate)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert compared.returncode == 1
    assert "introduced dependency regressions" in compared.stdout

def test_small_measured_latency_improvement_is_preserved(tmp_path):
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    _write(
        baseline,
        {
            "metrics": {
                "scanner_symbol_p95_ms": {"value": 1_000, "count": 12},
                "event_loop_p95_ms": {"value": 200, "count": 120},
            }
        },
    )
    _write(candidate, _health(940, 198, status="degraded"))

    compared = subprocess.run(
        [sys.executable, str(SCRIPT), "compare", str(baseline), str(candidate)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert compared.returncode == 0, compared.stderr + compared.stdout
    assert "PARTIAL_IMPROVEMENT scanner_symbol_p95_ms" in compared.stdout


def test_material_latency_regression_blocks_partial_improvement_retention(tmp_path):
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    _write(
        baseline,
        {
            "metrics": {
                "scanner_symbol_p95_ms": {"value": 1_000, "count": 12},
                "event_loop_p95_ms": {"value": 200, "count": 120},
            }
        },
    )
    _write(candidate, _health(900, 270, status="degraded"))

    compared = subprocess.run(
        [sys.executable, str(SCRIPT), "compare", str(baseline), str(candidate)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert compared.returncode == 1
    assert "MATERIAL_REGRESSION event_loop_p95_ms" in compared.stdout


def test_candidate_without_measured_improvement_is_not_preserved(tmp_path):
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    _write(
        baseline,
        {
            "metrics": {
                "scanner_symbol_p95_ms": {"value": 1_000, "count": 12},
                "event_loop_p95_ms": {"value": 200, "count": 120},
            }
        },
    )
    _write(candidate, _health(1_050, 210, status="degraded"))

    compared = subprocess.run(
        [sys.executable, str(SCRIPT), "compare", str(baseline), str(candidate)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert compared.returncode == 1
    assert "No sufficiently sampled latency metric improved" in compared.stdout


def test_critical_unhealthy_module_blocks_partial_improvement_retention(tmp_path):
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    _write(
        baseline,
        {
            "metrics": {
                "scanner_symbol_p95_ms": {"value": 2_000, "count": 12},
                "event_loop_p95_ms": {"value": 400, "count": 120},
            }
        },
    )
    _write(
        candidate, _health(1_000, 200, status="degraded", critical_status="unhealthy")
    )

    compared = subprocess.run(
        [sys.executable, str(SCRIPT), "compare", str(baseline), str(candidate)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert compared.returncode == 1
    assert "Critical modules unhealthy: risk-engine" in compared.stdout
