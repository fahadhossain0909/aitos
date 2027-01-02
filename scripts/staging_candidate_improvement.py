#!/usr/bin/env python3
"""Capture and compare staging latency metrics for partial-improvement rollbacks.

A candidate may miss a strict acceptance threshold and still be objectively
better than the deployed baseline. This helper allows rollback_deploy.sh to
retain such a candidate when the process is healthy, no critical module is
unhealthy, and at least one sufficiently sampled latency metric improves.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

MIN_PARTIAL_IMPROVEMENT = 0.05
MAX_MATERIAL_REGRESSION = 0.25

CRITICAL_MODULES = {
    "event-bus",
    "data-ingestion-service",
    "market-data-repository",
    "opportunity-scanner",
    "risk-engine",
    "trading-engine",
    "execution-engine",
    "capital-allocation-gate",
    "paper-trading-engine",
    "order-management-system",
}

MIN_COUNTS = {
    "scanner_symbol_p95_ms": 5,
    "event_loop_p95_ms": 30,
    "redis_publish_p95_ms": 10,
    "durable_completion_p95_ms": 10,
    "batch_write_p95_ms": 10,
    "queue_wait_p95_ms": 10,
}


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def extract_metrics(payload: dict[str, Any]) -> dict[str, dict[str, float | int]]:
    summary = payload.get("readiness_summary") or {}
    modules = {
        str(item.get("module_id")): item
        for item in payload.get("modules", [])
        if isinstance(item, dict)
    }
    scanner = modules.get("opportunity-scanner", {}).get("details", {})
    scan_runtime = scanner.get("scan_runtime", {})
    symbol_execution = scan_runtime.get("symbol_execution", {})
    event_bus = modules.get("event-bus", {}).get("details", {})
    publisher = (event_bus.get("publisher") or {}).get("redis_execute_latency", {})
    ingestion = modules.get("data-ingestion-service", {}).get("details", {})
    persistence = ingestion.get("canonical_persistence", {})

    event_loop = summary.get("event_loop_lag_ms", {})
    if not isinstance(event_loop, dict):
        event_loop = {}
    if not publisher:
        publisher = summary.get("redis_publish_total_ms", {})
    if not isinstance(publisher, dict):
        publisher = {}

    candidates = {
        "scanner_symbol_p95_ms": (
            summary.get("scanner_symbol_p95_ms"),
            symbol_execution.get("count", 0),
        ),
        "event_loop_p95_ms": (
            event_loop.get("p95_ms", event_loop.get("p95")),
            event_loop.get("count", 0),
        ),
        "redis_publish_p95_ms": (
            publisher.get("p95_ms", publisher.get("p95")),
            publisher.get("count", 0),
        ),
    }
    for key in ("durable_completion", "batch_write", "queue_wait"):
        metric = persistence.get(key, {})
        if isinstance(metric, dict):
            candidates[f"{key}_p95_ms"] = (
                metric.get("p95_ms", metric.get("p95")),
                metric.get("count", 0),
            )

    result: dict[str, dict[str, float | int]] = {}
    for name, (value, count) in candidates.items():
        numeric = _number(value)
        try:
            samples = max(0, int(count or 0))
        except (TypeError, ValueError):
            samples = 0
        if numeric is not None and numeric >= 0:
            result[name] = {"value": numeric, "count": samples}
    return result


def capture(health_path: Path, baseline_path: Path) -> int:
    payload = json.loads(health_path.read_text(encoding="utf-8"))
    metrics = extract_metrics(payload)
    if not metrics:
        print(
            "No usable latency metrics in pre-deployment health snapshot.",
            file=sys.stderr,
        )
        return 1
    baseline = {
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "health_status": payload.get("status"),
        "metrics": metrics,
    }
    baseline_path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(
        prefix=baseline_path.name + ".", suffix=".tmp", dir=baseline_path.parent
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(baseline, handle, indent=2, sort_keys=True)
            handle.write("\n")
        os.chmod(temporary, 0o600)
        os.replace(temporary, baseline_path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
    print(f"Captured {len(metrics)} baseline latency metrics at {baseline_path}")
    return 0


def compare(baseline_path: Path, candidate_path: Path) -> int:
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    candidate = json.loads(candidate_path.read_text(encoding="utf-8"))
    if candidate.get("status") == "unhealthy":
        print("Candidate health is unhealthy; refusing partial-improvement retention.")
        return 1

    unhealthy = sorted(
        str(item.get("module_id", "unknown"))
        for item in candidate.get("modules", [])
        if isinstance(item, dict)
        and item.get("module_id") in CRITICAL_MODULES
        and item.get("status") == "unhealthy"
    )
    if unhealthy:
        print("Critical modules unhealthy: " + ", ".join(unhealthy))
        return 1

    before = baseline.get("metrics") or {}
    after = extract_metrics(candidate)
    improvements: list[tuple[str, float, float, float]] = []
    regressions: list[tuple[str, float, float, float]] = []
    for name, old in before.items():
        if name not in MIN_COUNTS or name not in after:
            continue
        old_value = _number(old.get("value"))
        new_value = _number(after[name].get("value"))
        old_count = int(old.get("count") or 0)
        new_count = int(after[name].get("count") or 0)
        minimum = MIN_COUNTS[name]
        if (
            old_value is None
            or new_value is None
            or old_count < minimum
            or new_count < minimum
            or old_value <= 0
        ):
            continue
        change = (new_value - old_value) / old_value
        if change > MAX_MATERIAL_REGRESSION:
            regressions.append((name, old_value, new_value, change))
        elif change <= -MIN_PARTIAL_IMPROVEMENT:
            improvements.append((name, old_value, new_value, -change))

    if regressions:
        for name, old_value, new_value, regression in regressions:
            print(
                f"MATERIAL_REGRESSION {name}: baseline={old_value:.3f}ms "
                f"candidate={new_value:.3f}ms regression={regression:.1%}"
            )
        print(
            "Candidate has a material latency regression above "
            f"{MAX_MATERIAL_REGRESSION:.0%}; refusing partial-improvement retention."
        )
        return 1

    if not improvements:
        print(
            "No sufficiently sampled latency metric improved by at least "
            f"{MIN_PARTIAL_IMPROVEMENT:.0%}."
        )
        return 1

    for name, old_value, new_value, improvement in improvements:
        print(
            f"PARTIAL_IMPROVEMENT {name}: baseline={old_value:.3f}ms "
            f"candidate={new_value:.3f}ms improvement={improvement:.1%}"
        )
    print(
        "Candidate is live, has no unhealthy critical module, and demonstrates "
        "measured improvement; preserve it and continue remediation."
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)
    capture_parser = subparsers.add_parser("capture")
    capture_parser.add_argument("health_json", type=Path)
    capture_parser.add_argument("baseline_json", type=Path)
    compare_parser = subparsers.add_parser("compare")
    compare_parser.add_argument("baseline_json", type=Path)
    compare_parser.add_argument("candidate_health_json", type=Path)
    args = parser.parse_args()
    if args.command == "capture":
        return capture(args.health_json, args.baseline_json)
    return compare(args.baseline_json, args.candidate_health_json)


if __name__ == "__main__":
    raise SystemExit(main())
