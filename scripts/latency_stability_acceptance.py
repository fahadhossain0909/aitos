#!/usr/bin/env python3
"""Run a five-minute smoke followed by a thirty-minute latency stability soak."""

from __future__ import annotations

import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import urlopen

DEFAULT_CONTAINERS = (
    "aitos-paper-run",
    "aitos-paper-run-redis",
    "aitos-paper-run-clickhouse",
    "aitos-paper-run-neo4j",
    "aitos-paper-run-postgres",
)


def _dig(value: Any, *keys: str) -> Any:
    for key in keys:
        if not isinstance(value, dict):
            return None
        value = value.get(key)
    return value


def _number(value: Any) -> float | None:
    try:
        if value is None:
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_size(value: str) -> int | None:
    units = {
        "B": 1,
        "kB": 1000,
        "KB": 1000,
        "KiB": 1024,
        "MB": 1000**2,
        "MiB": 1024**2,
        "GB": 1000**3,
        "GiB": 1024**3,
        "TB": 1000**4,
        "TiB": 1024**4,
    }
    match = re.match(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)", value)
    if match is None:
        return None
    try:
        return int(float(match.group(1)) * units[match.group(2)])
    except (ValueError, KeyError):
        return None


def _read_cpu_counters() -> dict[str, tuple[int, ...]]:
    result: dict[str, tuple[int, ...]] = {}
    try:
        with open("/proc/stat", encoding="ascii") as handle:
            for line in handle:
                parts = line.split()
                if not parts or not parts[0].startswith("cpu"):
                    continue
                if parts[0] == "cpu":
                    continue
                if not parts[0][3:].isdigit():
                    continue
                result[parts[0]] = tuple(int(item) for item in parts[1:])
    except OSError:
        return {}
    return result


def _cpu_percent(
    previous: dict[str, tuple[int, ...]],
    current: dict[str, tuple[int, ...]],
) -> dict[str, float]:
    result: dict[str, float] = {}
    for cpu, values in current.items():
        old = previous.get(cpu)
        if old is None or len(values) < 5 or len(old) < 5:
            continue
        total_delta = sum(values) - sum(old)
        idle_delta = (values[3] + values[4]) - (old[3] + old[4])
        if total_delta > 0:
            result[cpu] = round(
                max(0.0, min(100.0, (total_delta - idle_delta) / total_delta * 100)),
                2,
            )
    return result


def _read_container_thread_counters(
    container: str,
) -> dict[str, tuple[int, int, str]]:
    """Read host-visible CPU counters for every thread in a Docker container."""
    result: dict[str, tuple[int, int, str]] = {}
    try:
        listed = subprocess.run(
            ["docker", "top", container, "-eo", "pid"],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return result

    for line in listed.stdout.splitlines()[1:]:
        fields = line.split()
        if not fields or not fields[0].isdigit():
            continue
        pid = fields[0]
        task_dir = Path("/proc") / pid / "task"
        try:
            tasks = tuple(task_dir.iterdir())
        except OSError:
            continue
        for task in tasks:
            tid = task.name
            if not tid.isdigit():
                continue
            try:
                stat = (task / "stat").read_text(encoding="ascii")
                close = stat.rfind(")")
                values = stat[close + 2 :].split()
                if close < 0 or len(values) <= 36:
                    continue
                cpu_ticks = int(values[11]) + int(values[12])
                processor = int(values[36])
                name = (task / "comm").read_text(encoding="utf-8").strip()
            except (OSError, ValueError):
                continue
            result[f"{pid}:{tid}"] = (cpu_ticks, processor, name)
    return result


def _thread_cpu_percent(
    previous: dict[str, tuple[int, int, str]],
    current: dict[str, tuple[int, int, str]],
    elapsed_seconds: float,
) -> tuple[dict[str, float], list[dict[str, Any]]]:
    if elapsed_seconds <= 0:
        return {}, []
    ticks_per_second = float(os.sysconf("SC_CLK_TCK"))
    by_last_cpu: dict[str, float] = {}
    top: list[dict[str, Any]] = []
    for identity, (ticks, processor, name) in current.items():
        old = previous.get(identity)
        if old is None:
            continue
        delta = max(0, ticks - old[0])
        cpu_percent = delta / ticks_per_second / elapsed_seconds * 100.0
        if cpu_percent <= 0.01:
            continue
        last_cpu = f"cpu{processor}"
        by_last_cpu[last_cpu] = by_last_cpu.get(last_cpu, 0.0) + cpu_percent
        pid, tid = identity.split(":", 1)
        top.append(
            {
                "pid": int(pid),
                "tid": int(tid),
                "last_cpu": last_cpu,
                "name": name,
                "cpu_percent": round(cpu_percent, 2),
            }
        )
    top.sort(key=lambda item: item["cpu_percent"], reverse=True)
    return (
        {cpu: round(value, 2) for cpu, value in sorted(by_last_cpu.items())},
        top[:12],
    )


def _redis_snapshot(container: str) -> dict[str, Any]:
    info_result = subprocess.run(
        [
            "docker",
            "exec",
            container,
            "sh",
            "-lc",
            'REDISCLI_AUTH="${REDIS_PASSWORD:-}" redis-cli --raw INFO ALL',
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    info: dict[str, str] = {}
    for line in info_result.stdout.splitlines():
        if ":" in line and not line.startswith("#"):
            key, value = line.split(":", 1)
            info[key] = value

    slowlog_result = subprocess.run(
        [
            "docker",
            "exec",
            container,
            "sh",
            "-lc",
            'REDISCLI_AUTH="${REDIS_PASSWORD:-}" redis-cli --json SLOWLOG GET 10',
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    slowlog = json.loads(slowlog_result.stdout or "[]")
    durations = sorted(
        float(item[2]) for item in slowlog if isinstance(item, list) and len(item) > 2
    )

    def command_stat(name: str, field: str) -> float | None:
        raw = info.get(f"cmdstat_{name}", "")
        values = dict(part.split("=", 1) for part in raw.split(",") if "=" in part)
        return _number(values.get(field))

    return {
        "redis_instantaneous_ops_per_sec": _number(
            info.get("instantaneous_ops_per_sec")
        ),
        "redis_connected_clients": _number(info.get("connected_clients")),
        "redis_blocked_clients": _number(info.get("blocked_clients")),
        "redis_used_memory_bytes": _number(info.get("used_memory")),
        "redis_aof_last_write_status": info.get("aof_last_write_status"),
        "redis_aof_delayed_fsync": _number(info.get("aof_delayed_fsync")),
        "redis_aof_pending_bio_fsync": _number(info.get("aof_pending_bio_fsync")),
        "redis_xadd_usec_per_call": command_stat("xadd", "usec_per_call"),
        "redis_xreadgroup_usec_per_call": command_stat("xreadgroup", "usec_per_call"),
        "redis_eval_usec_per_call": command_stat("eval", "usec_per_call"),
        "redis_slowlog_count": len(durations),
        "redis_slowlog_max_duration_us": max(durations) if durations else None,
        "redis_slowlog_p95_duration_us": (
            durations[min(len(durations) - 1, int((len(durations) - 1) * 0.95))]
            if durations
            else None
        ),
    }


def _container_snapshot(names: tuple[str, ...]) -> dict[str, dict[str, Any]]:
    inspected = subprocess.run(
        ["docker", "inspect", *names],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    rows = json.loads(inspected.stdout)
    stats = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}", *names],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    stats_by_name: dict[str, dict[str, Any]] = {}
    for line in stats.stdout.splitlines():
        if line.strip():
            item = json.loads(line)
            stats_by_name[item.get("Name", "")] = item

    result: dict[str, dict[str, Any]] = {}
    for item in rows:
        name = item.get("Name", "").lstrip("/")
        state = item.get("State", {})
        health = state.get("Health") or {}
        stat = stats_by_name.get(name, {})
        result[name] = {
            "status": state.get("Status"),
            "health": health.get("Status", "none"),
            "restarts": item.get("RestartCount", 0),
            "oom": bool(state.get("OOMKilled", False)),
            "cpu_percent": _number(str(stat.get("CPUPerc", "0")).rstrip("%")),
            "memory_bytes": _parse_size(str(stat.get("MemUsage", "")).split("/")[0]),
        }
    return result


def _extract_health(data: dict[str, Any]) -> dict[str, Any]:
    modules = {
        item.get("module_id"): item.get("details", {})
        for item in data.get("modules", [])
        if isinstance(item, dict)
    }
    module_statuses = {
        item.get("module_id"): item.get("status")
        for item in data.get("modules", [])
        if isinstance(item, dict)
    }
    critical_module_ids = {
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
    critical_unhealthy_modules = sorted(
        module_id
        for module_id in critical_module_ids
        if module_statuses.get(module_id) == "unhealthy"
    )
    event_bus = modules.get("event-bus", {})
    ingestion = modules.get("data-ingestion-service", {})
    scanner_details = modules.get("opportunity-scanner", {})
    scanner = scanner_details.get("scan_runtime", {})
    directional_funnel = scanner_details.get("directional_funnel", {})
    capital_gate = directional_funnel.get("stages", {}).get("capital_gate", {})
    deep_rotation = scanner_details.get("deep_rotation", {})
    live_trade_symbols = scanner_details.get("live_trade_events_by_symbol", {})
    universe_context = scanner_details.get("universe_market_context", {})
    financial_ml = scanner_details.get("financial_ml", {})
    financial_ml_consumer = scanner_details.get("background_work", {}).get(
        "financial_ml_consumer", {}
    )
    scanner_stage_latency = scanner.get("stage_latency", {})
    scanner_cpu_execution = scanner.get("cpu_execution", {})
    scanner_cpu_counts = scanner_cpu_execution.get("counts", {})
    scanner_cpu_timings = scanner_cpu_execution.get("timings", {})
    scanner_stage_p95_values = [
        value
        for stage, summary in scanner_stage_latency.items()
        if stage not in {"scanner_start", "scanner_between_stages"}
        and isinstance(summary, dict)
        for value in [_number(summary.get("p95_ms"))]
        if value is not None
    ]
    scanner_stage_p99_values = [
        value
        for stage, summary in scanner_stage_latency.items()
        if stage != "scanner_start" and isinstance(summary, dict)
        for value in [_number(summary.get("p99_ms"))]
        if value is not None
    ]
    persistence = ingestion.get("canonical_persistence", {})
    batch_fill_wait = persistence.get("batch_fill_wait", {})
    durable_completion = persistence.get("durable_completion", {})
    inbox_stage_latency = persistence.get("inbox_stage_latency", {})
    inbox_registration = inbox_stage_latency.get("registration", {})
    inbox_batch_freeze = inbox_stage_latency.get("batch_freeze", {})
    inbox_claim = inbox_stage_latency.get("claim", {})
    inbox_projection = inbox_stage_latency.get("projection", {})
    inbox_completion = inbox_stage_latency.get("completion", {})
    batch_size_observed = persistence.get("batch_size_observed", {})
    repository_insert_round_trip = persistence.get("repository_insert_round_trip", {})
    repository_insert_values = (
        [
            value
            for value in repository_insert_round_trip.values()
            if isinstance(value, dict)
        ]
        if isinstance(repository_insert_round_trip, dict)
        else []
    )
    repository_insert_p95_values = [
        value
        for value in (_number(item.get("p95_ms")) for item in repository_insert_values)
        if value is not None
    ]
    repository_insert_max_values = [
        value
        for value in (_number(item.get("max_ms")) for item in repository_insert_values)
        if value is not None
    ]
    auxiliary_market_data = ingestion.get("auxiliary_market_data", {})
    gateway = (
        auxiliary_market_data.get("gateway", {})
        if isinstance(auxiliary_market_data, dict)
        else {}
    )
    gateway_health = gateway.get("health", {})
    gateway_publisher_latency = gateway.get("publisher_latency", {})
    gateway_queue_wait_latency = gateway.get("queue_wait_latency", {})
    gateway_telemetry = gateway.get("root_cause_telemetry", {})
    gateway_drain = gateway_telemetry.get("gateway_drain", {})
    gateway_drain_stages = gateway_telemetry.get("gateway_drain_stages", {})
    gateway_publisher_stage = gateway_drain_stages.get("publisher", {})
    gateway_queue_get_stage = gateway_drain_stages.get("queue_get", {})
    market_persistence = modules.get("market-os-persistence", {})
    table_write_latency = market_persistence.get("table_write_latency") or persistence.get(
        "table_write_latency", {}
    )
    table_write_values = (
        [value for value in table_write_latency.values() if isinstance(value, dict)]
        if isinstance(table_write_latency, dict)
        else []
    )
    table_write_p95_values = [
        value
        for value in (_number(item.get("p95_ms")) for item in table_write_values)
        if value is not None
    ]
    table_write_max_values = [
        value
        for value in (_number(item.get("max_ms")) for item in table_write_values)
        if value is not None
    ]
    runtime = event_bus.get("runtime_contention", {})
    event_loop = runtime.get("event_loop", {})
    consumer = event_bus.get("consumer", {})
    publisher = event_bus.get("publisher", {})
    decoded_cache = event_bus.get("decoded_event_cache", {})
    market_publish = event_bus.get("market_publish_latency", {})
    batch_write = persistence.get("batch_write", {})
    queue_wait = persistence.get("queue_wait", {})
    scanner_cpu = scanner.get("cpu_allocation", {})

    return {
        "health_status": data.get("status"),
        "startup_ready": data.get("startup_ready"),
        "critical_unhealthy_modules": critical_unhealthy_modules,
        "snapshot_age_seconds": data.get("snapshot_age_seconds"),
        "event_loop_p50_ms": _number(event_loop.get("p50_ms")),
        "event_loop_p95_ms": _number(event_loop.get("p95_ms")),
        "event_loop_p99_ms": _number(event_loop.get("p99_ms")),
        "event_loop_max_ms": _number(event_loop.get("max_ms")),
        "event_loop_over_100ms": _number(event_loop.get("over_100ms")),
        "consumer_read_p95_ms": _number(
            _dig(consumer, "read_latency", "p95_ms")
            or _dig(consumer, "read_latency", "p95")
        ),
        "consumer_handler_p95_ms": _number(
            _dig(consumer, "handler_latency", "p95_ms")
            or _dig(consumer, "handler_latency", "p95")
        ),
        "consumer_ack_p95_ms": _number(
            _dig(consumer, "ack_latency", "p95_ms")
            or _dig(consumer, "ack_latency", "p95")
        ),
        "consumer_semaphore_wait_p95_ms": _number(
            _dig(consumer, "semaphore_wait", "p95_ms")
            or _dig(consumer, "semaphore_wait", "p95")
        ),
        "publisher_p95_ms": _number(
            _dig(publisher, "total_latency", "p95_ms")
            or _dig(publisher, "total_latency", "p95")
        ),
        "publisher_redis_execute_p95_ms": _number(
            _dig(publisher, "redis_execute_latency", "p95_ms")
            or _dig(publisher, "redis_execute_latency", "p95")
        ),
        "decoded_cache_hits": _number(decoded_cache.get("hits")),
        "decoded_cache_misses": _number(decoded_cache.get("misses")),
        "decoded_cache_size": _number(decoded_cache.get("size")),
        "decoded_cache_hit_ratio_pct": (
            round(
                float(decoded_cache.get("hits", 0))
                / max(
                    1.0,
                    float(decoded_cache.get("hits", 0))
                    + float(decoded_cache.get("misses", 0)),
                )
                * 100.0,
                2,
            )
            if decoded_cache.get("hits") is not None
            and decoded_cache.get("misses") is not None
            else None
        ),
        "decode_latency_p95_ms": _number(
            _dig(decoded_cache, "decode_latency", "p95_ms")
            or _dig(decoded_cache, "decode_latency", "p95")
        ),
        "handler_copy_p95_ms": _number(
            _dig(decoded_cache, "handler_copy_latency", "p95_ms")
            or _dig(decoded_cache, "handler_copy_latency", "p95")
        ),
        "market_publish_avg_ms": _number(market_publish.get("avg_ms")),
        "market_publish_max_ms": _number(market_publish.get("max_ms")),
        "scanner_symbol_p95_ms": _number(_dig(scanner, "symbol_execution", "p95_ms")),
        "scanner_batch_p95_ms": _number(_dig(scanner, "batch_execution", "p95_ms")),
        "scanner_symbols_tracked": _number(scanner_details.get("symbols_tracked")),
        "scanner_universe_snapshot_symbols": _number(
            scanner_details.get("universe_snapshot_symbols")
        ),
        "scanner_universe_ranked_symbols": _number(
            scanner_details.get("universe_ranked_symbols")
        ),
        "scanner_universe_1m_ready_symbols": _number(
            universe_context.get("short_term_1m_ready_symbols")
        ),
        "scanner_universe_5m_ready_symbols": _number(
            universe_context.get("short_term_5m_ready_symbols")
        ),
        "scanner_ranked_top50_symbols": scanner_details.get("ranked_top50_symbols", []),
        "scanner_ranked_top10_symbols": scanner_details.get("ranked_top10_symbols", []),
        "scanner_ranked_top2_symbols": scanner_details.get("ranked_top2_symbols", []),
        "scanner_last_candidate_symbols": scanner_details.get(
            "last_candidate_symbols", []
        ),
        "scanner_deep_rotation_pool_symbols": deep_rotation.get("pool_symbols", []),
        "scanner_deep_rotation_last_selected_symbol": deep_rotation.get(
            "last_selected_symbol"
        ),
        "scanner_live_trade_symbols": (
            sorted(live_trade_symbols) if isinstance(live_trade_symbols, dict) else []
        ),
        "scanner_fresh_live_book_symbols": scanner_details.get(
            "fresh_live_book_symbols", []
        ),
        "scanner_stale_live_book_symbols": scanner_details.get(
            "stale_live_book_symbols", []
        ),
        "capital_gate_events": _number(capital_gate.get("events")),
        "capital_gate_by_symbol": capital_gate.get("by_symbol", {}),
        "capital_gate_reasons": capital_gate.get("reasons", {}),
        "financial_ml_processed_market_events": _number(
            financial_ml.get("processed_market_events")
        ),
        "financial_ml_event_bars": _number(financial_ml.get("event_bars")),
        "financial_ml_open_event_bar_states": _number(
            financial_ml.get("open_event_bar_states")
        ),
        "financial_ml_late_market_events": _number(
            financial_ml.get("late_market_events")
        ),
        "financial_ml_consumer": financial_ml_consumer,
        "scanner_stage_latency": scanner_stage_latency,
        "scanner_stage_p95_max_ms": (
            max(scanner_stage_p95_values) if scanner_stage_p95_values else None
        ),
        "scanner_stage_p99_max_ms": (
            max(scanner_stage_p99_values) if scanner_stage_p99_values else None
        ),
        "scanner_cpu_inline_calls": _number(scanner_cpu_counts.get("inline_calls", 0)),
        "scanner_cpu_process_pool_completed": _number(
            scanner_cpu_counts.get("process_pool_completed", 0)
        ),
        "scanner_cpu_inline_compute_p95_ms": _number(
            _dig(scanner_cpu_timings, "inline_compute_ms", "p95_ms")
        ),
        "scanner_cpu_worker_compute_p95_ms": _number(
            _dig(scanner_cpu_timings, "worker_compute_ms", "p95_ms")
        ),
        "scanner_cpu_executor_roundtrip_p95_ms": _number(
            _dig(scanner_cpu_timings, "executor_roundtrip_ms", "p95_ms")
        ),
        "scanner_cpu_executor_overhead_p95_ms": _number(
            _dig(scanner_cpu_timings, "executor_overhead_ms", "p95_ms")
        ),
        "scanner_timeouts": _number(scanner.get("timeouts")),
        "scanner_workers": _number(
            scanner_cpu.get("worker_pool_size", scanner_cpu.get("scanner_workers"))
        ),
        "persistence_queue_depth": _number(persistence.get("queue_depth")),
        "persistence_queue_capacity": _number(persistence.get("queue_capacity")),
        "persistence_batch_size_min": _number(
            _dig(persistence, "batch_size_observed", "min")
        ),
        "persistence_batch_size_max": _number(
            _dig(persistence, "batch_size_observed", "max")
        ),
        "persistence_workers_configured": _number(
            persistence.get("workers_configured")
        ),
        "persistence_workers_running": _number(persistence.get("workers_running")),
        "persistence_batch_write_p95_ms": _number(batch_write.get("p95_ms")),
        "persistence_batch_write_p99_ms": _number(batch_write.get("p99_ms")),
        "persistence_queue_wait_p95_ms": _number(queue_wait.get("p95_ms")),
        "inbox_registration_p95_ms": _number(
            _dig(persistence, "inbox_stage_latency", "registration", "p95_ms")
        ),
        "inbox_batch_freeze_p95_ms": _number(
            _dig(persistence, "inbox_stage_latency", "batch_freeze", "p95_ms")
        ),
        "inbox_claim_p95_ms": _number(
            _dig(persistence, "inbox_stage_latency", "claim", "p95_ms")
        ),
        "inbox_projection_p95_ms": _number(
            _dig(persistence, "inbox_stage_latency", "projection", "p95_ms")
        ),
        "inbox_completion_p95_ms": _number(
            _dig(persistence, "inbox_stage_latency", "completion", "p95_ms")
        ),
        "persistence_errors": _number(persistence.get("errors")),
        "persistence_pending_batches": _number(persistence.get("pending_batches")),
        "persistence_pending_rows": _number(persistence.get("pending_rows")),
        "persistence_batch_fill_wait_p95_ms": _number(batch_fill_wait.get("p95_ms")),
        "persistence_durable_completion_p95_ms": _number(
            durable_completion.get("p95_ms")
        ),
        "persistence_inbox_registration_p95_ms": _number(
            inbox_registration.get("p95_ms")
        ),
        "persistence_inbox_batch_freeze_p95_ms": _number(
            inbox_batch_freeze.get("p95_ms")
        ),
        "persistence_inbox_claim_p95_ms": _number(inbox_claim.get("p95_ms")),
        "persistence_inbox_projection_p95_ms": _number(inbox_projection.get("p95_ms")),
        "persistence_inbox_completion_p95_ms": _number(inbox_completion.get("p95_ms")),
        "persistence_repository_insert_p95_ms": (
            max(repository_insert_p95_values) if repository_insert_p95_values else None
        ),
        "persistence_repository_insert_max_ms": (
            max(repository_insert_max_values) if repository_insert_max_values else None
        ),
        "gateway_publisher_p95_ms": _number(gateway_publisher_latency.get("p95_ms")),
        "gateway_publisher_max_ms": _number(gateway_publisher_latency.get("max_ms")),
        "gateway_queue_wait_p95_ms": _number(gateway_queue_wait_latency.get("p95_ms")),
        "gateway_drain_avg_ms": _number(gateway_drain.get("avg_ms")),
        "gateway_drain_max_ms": _number(gateway_drain.get("max_ms")),
        "gateway_drain_slow_over_100ms": _number(gateway_drain.get("slow_over_100ms")),
        "gateway_publisher_stage_avg_ms": _number(
            gateway_publisher_stage.get("avg_ms")
        ),
        "gateway_publisher_stage_max_ms": _number(
            gateway_publisher_stage.get("max_ms")
        ),
        "gateway_queue_get_avg_ms": _number(gateway_queue_get_stage.get("avg_ms")),
        "gateway_queue_get_max_ms": _number(gateway_queue_get_stage.get("max_ms")),
        "gateway_degraded": gateway_health.get("degraded"),
        "gateway_last_error_stage": gateway_health.get("last_error_stage"),
        "gateway_publish_errors": _number(gateway_health.get("publish_errors")),
        "gateway_dropped_events": _number(gateway_health.get("dropped_events")),
        "gateway_freshness_drops": _number(gateway_health.get("freshness_drops")),
        "gateway_rejected_events": _number(gateway_health.get("rejected_events")),
        "gateway_stale_events": _number(gateway_health.get("stale_events")),
        "gateway_source_age_ms": _number(gateway_health.get("source_age_ms")),
        "gateway_publish_to_now_age_ms": _number(
            gateway_health.get("publish_to_now_age_ms")
        ),
        "clickhouse_table_write_p95_ms": (
            max(table_write_p95_values) if table_write_p95_values else None
        ),
        "clickhouse_table_write_max_ms": (
            max(table_write_max_values) if table_write_max_values else None
        ),
        "clickhouse_pending_rows": _number(market_persistence.get("pending_rows")),
        "clickhouse_errors": _number(market_persistence.get("errors")),
        "clickhouse_failed_rows_total": _number(
            market_persistence.get("failed_rows_total")
        ),
        "trade_stream_dropped": _number(ingestion.get("trade_stream_dropped")),
        "trade_persistence_dropped": _number(
            ingestion.get("trade_persistence_dropped")
        ),
        "event_bus_handler_failures": _number(event_bus.get("handler_failures")),
        "event_bus_dlq_events": _number(event_bus.get("dlq_events")),
        "event_bus_trimmed_unread": _number(event_bus.get("trimmed_unread_detected")),
    }


def _fetch_health_snapshot(health_url: str) -> tuple[int, dict[str, Any]]:
    """Read the health JSON even when a degraded runtime returns HTTP 503."""
    try:
        with urlopen(health_url, timeout=15) as response:
            status = int(response.status)
            body = response.read()
    except HTTPError as exc:
        status = int(exc.code)
        body = exc.read()
    data = json.loads(body)
    if not isinstance(data, dict):
        raise ValueError("health endpoint did not return a JSON object")
    return status, data


def collect_sample(
    phase: str,
    health_url: str,
    containers: tuple[str, ...],
    previous_cpu: dict[str, tuple[int, ...]],
    previous_thread_cpu: dict[str, tuple[int, int, str]],
    previous_thread_sample_at: float,
) -> tuple[
    dict[str, Any],
    dict[str, tuple[int, ...]],
    dict[str, tuple[int, int, str]],
    float,
]:
    sampled_at = datetime.now(timezone.utc).isoformat()
    sample_monotonic = time.monotonic()
    cpu_now = _read_cpu_counters()
    app_container = next(
        (name for name in containers if name == "aitos-paper-run"),
        containers[0] if containers else "",
    )
    thread_cpu_now = (
        _read_container_thread_counters(app_container) if app_container else {}
    )
    thread_cpu_by_core, thread_cpu_top = _thread_cpu_percent(
        previous_thread_cpu,
        thread_cpu_now,
        sample_monotonic - previous_thread_sample_at,
    )
    sample: dict[str, Any] = {
        "sampled_at_utc": sampled_at,
        "phase": phase,
        "health_http_code": 0,
        "host_cpu_by_core_percent": _cpu_percent(previous_cpu, cpu_now),
        "app_thread_cpu_by_last_cpu_percent": thread_cpu_by_core,
        "app_thread_cpu_top": thread_cpu_top,
        "containers": {},
    }
    try:
        status, data = _fetch_health_snapshot(health_url)
        sample["health_http_code"] = status
        sample.update(_extract_health(data))
    except Exception as exc:  # network/JSON failures are recorded as failed samples
        sample["health_error"] = f"{type(exc).__name__}: {exc}"

    try:
        sample["containers"] = _container_snapshot(containers)
    except Exception as exc:
        sample["container_error"] = f"{type(exc).__name__}: {exc}"
    redis_container = next(
        (name for name in containers if "redis" in name.lower()), None
    )
    if redis_container is not None:
        try:
            sample.update(_redis_snapshot(redis_container))
        except Exception as exc:
            sample["redis_error"] = f"{type(exc).__name__}: {exc}"
    return sample, cpu_now, thread_cpu_now, sample_monotonic


def _median(samples: list[dict[str, Any]], key: str) -> float | None:
    values = [
        value for sample in samples if (value := _number(sample.get(key))) is not None
    ]
    return statistics.median(values) if values else None


def _counter_increased(samples: list[dict[str, Any]], key: str) -> bool:
    values = [_number(sample.get(key)) for sample in samples]
    values = [value for value in values if value is not None]
    return len(values) >= 2 and values[-1] > values[0]


def evaluate_samples(
    samples: list[dict[str, Any]],
    *,
    smoke_seconds: int = 300,
    soak_seconds: int = 1800,
    interval_seconds: int = 60,
    require_soak: bool = True,
) -> dict[str, Any]:
    smoke = [sample for sample in samples if sample.get("phase") == "smoke"]
    soak = [sample for sample in samples if sample.get("phase") == "soak"]
    failures: list[str] = []
    fatal_failures: list[str] = []
    warnings: list[str] = []

    expected_smoke = max(2, smoke_seconds // interval_seconds)
    expected_soak = max(2, soak_seconds // interval_seconds)
    if len(smoke) < expected_smoke:
        failures.append(
            f"smoke sample count {len(smoke)} is below expected {expected_smoke}"
        )
    if require_soak and len(soak) < expected_soak:
        failures.append(
            f"soak sample count {len(soak)} is below expected {expected_soak}"
        )

    phase_sample_counts: dict[str, int] = {"smoke": 0, "soak": 0}
    persistence_warmup_keys = {
        "persistence_batch_write_p95_ms",
        "persistence_durable_completion_p95_ms",
        "persistence_inbox_batch_freeze_p95_ms",
    }
    for sample in samples:
        phase = str(sample.get("phase", ""))
        phase_index = phase_sample_counts.get(phase, 0)
        if phase in phase_sample_counts:
            phase_sample_counts[phase] = phase_index + 1
        stamp = sample.get("sampled_at_utc", "unknown")
        health_code = sample.get("health_http_code")
        health_status = sample.get("health_status")
        if health_code == 503 and health_status == "degraded":
            message = f"health probe is degraded (HTTP 503) at {stamp}"
            failures.append(message)
            warnings.append(message)
        elif health_code != 200:
            message = f"health probe failed at {stamp} (HTTP {health_code})"
            failures.append(message)
            fatal_failures.append(message)
        if sample.get("health_error"):
            message = f"health snapshot unavailable at {stamp}: {sample['health_error']}"
            failures.append(message)
            fatal_failures.append(message)
        if sample.get("startup_ready") is not True:
            message = f"runtime was not startup-ready at {stamp}"
            failures.append(message)
            fatal_failures.append(message)
        if health_status in ("unhealthy", "failed", "error", "critical"):
            message = f"overall health was {health_status} at {stamp}"
            failures.append(message)
            fatal_failures.append(message)
        elif health_status == "degraded" and health_code == 200:
            message = f"overall health was degraded at {stamp}"
            failures.append(message)
            warnings.append(message)
        critical_unhealthy = sample.get("critical_unhealthy_modules") or []
        if critical_unhealthy:
            message = (
                "critical modules unhealthy at "
                f"{stamp}: {', '.join(str(item) for item in critical_unhealthy)}"
            )
            failures.append(message)
            fatal_failures.append(message)
        for key in (
            "event_loop_p95_ms",
            "scanner_symbol_p95_ms",
            "scanner_stage_p95_max_ms",
            "scanner_stage_p99_max_ms",
            "scanner_cpu_inline_calls",
            "scanner_cpu_process_pool_completed",
            "persistence_queue_depth",
            "persistence_batch_write_p95_ms",
            "persistence_batch_fill_wait_p95_ms",
            "persistence_durable_completion_p95_ms",
            "persistence_repository_insert_p95_ms",
            "persistence_inbox_registration_p95_ms",
            "persistence_inbox_batch_freeze_p95_ms",
            "persistence_inbox_claim_p95_ms",
            "persistence_inbox_projection_p95_ms",
            "persistence_inbox_completion_p95_ms",
            "gateway_publisher_p95_ms",
            "gateway_degraded",
            "event_loop_max_ms",
            "app_thread_cpu_by_last_cpu_percent",
            "app_thread_cpu_top",
            "gateway_queue_wait_p95_ms",
            "clickhouse_table_write_p95_ms",
        ):
            if phase == "smoke" and phase_index < 2 and key in persistence_warmup_keys:
                # Durable market streams can take up to two sample intervals
                # to deliver the first completed persistence batch after a
                # paper-service restart. Missing histograms during that bounded
                # warm-up are not evidence of a failed pipeline.
                continue
            if sample.get(key) is None:
                message = f"required metric {key} was missing at {stamp}"
                failures.append(message)
                fatal_failures.append(message)
        if sample.get("gateway_degraded") is True:
            message = (
                "gateway was degraded "
                f"({sample.get('gateway_last_error_stage')}) at {stamp}"
            )
            failures.append(message)
            fatal_failures.append(message)
        if sample.get("container_error"):
            message = f"container telemetry failed at {stamp}"
            failures.append(message)
            fatal_failures.append(message)
        if sample.get("redis_error"):
            message = f"Redis telemetry failed at {stamp}"
            failures.append(message)
            fatal_failures.append(message)
        if sample.get("redis_aof_last_write_status") not in (None, "ok"):
            message = (
                f"Redis AOF write status was {sample.get('redis_aof_last_write_status')} at {stamp}"
            )
            failures.append(message)
            fatal_failures.append(message)
        for name, state in sample.get("containers", {}).items():
            if state.get("status") != "running":
                message = f"{name} was not running at {stamp}"
                failures.append(message)
                fatal_failures.append(message)
            if state.get("health") == "unhealthy":
                message = f"{name} was unhealthy at {stamp}"
                failures.append(message)
                fatal_failures.append(message)
            if state.get("oom"):
                message = f"{name} was OOM-killed at {stamp}"
                failures.append(message)
                fatal_failures.append(message)
            if state.get("cpu_percent") is None or state.get("memory_bytes") is None:
                message = f"{name} resource metrics were missing at {stamp}"
                failures.append(message)
                fatal_failures.append(message)

    if samples:
        initial = samples[0].get("containers", {})
        final = samples[-1].get("containers", {})
        for name, state in initial.items():
            if name in final and final[name].get("restarts") != state.get("restarts"):
                message = f"{name} restart count changed during validation"
                failures.append(message)
                fatal_failures.append(message)

    for key in (
        "trade_stream_dropped",
        "trade_persistence_dropped",
        "scanner_timeouts",
        "event_bus_handler_failures",
        "event_bus_dlq_events",
        "event_bus_trimmed_unread",
        "persistence_errors",
        "gateway_publish_errors",
        "gateway_dropped_events",
        "gateway_freshness_drops",
        "gateway_rejected_events",
        "gateway_stale_events",
        "clickhouse_errors",
        "clickhouse_failed_rows_total",
    ):
        if _counter_increased(samples, key):
            message = f"counter increased during validation: {key}"
            failures.append(message)
            fatal_failures.append(message)

    event_loop_p95 = _median(soak or smoke, "event_loop_p95_ms")
    event_loop_p99 = _median(soak or smoke, "event_loop_p99_ms")
    if event_loop_p95 is None:
        failures.append("event-loop p95 metric was not reported")
    elif event_loop_p95 > 100.0:
        failures.append(
            f"median event-loop p95 {event_loop_p95:.1f}ms exceeds 100ms target"
        )
    if event_loop_p99 is not None and event_loop_p99 > 1500.0:
        failures.append(
            f"median event-loop p99 {event_loop_p99:.1f}ms exceeds 1500ms guardrail"
        )
    event_loop_max = _median(soak or smoke, "event_loop_max_ms")
    if event_loop_max is not None and event_loop_max > 5000.0:
        failures.append(
            f"median maximum event-loop lag {event_loop_max:.1f}ms exceeds 5000ms guardrail"
        )
    scanner_stage_p99_max = _median(soak or smoke, "scanner_stage_p99_max_ms")
    if scanner_stage_p99_max is not None and scanner_stage_p99_max > 5000.0:
        failures.append(
            f"median scanner stage p99 max {scanner_stage_p99_max:.1f}ms exceeds 5000ms guardrail"
        )

    if require_soak and len(soak) >= 4:
        first_window = soak[:5]
        last_window = soak[-5:]
        for key, min_increase in (
            ("event_loop_p95_ms", 20.0),
            ("event_loop_p99_ms", 200.0),
            ("event_loop_max_ms", 1000.0),
            ("scanner_stage_p99_max_ms", 100.0),
            ("publisher_redis_execute_p95_ms", 20.0),
            ("consumer_handler_p95_ms", 20.0),
            ("persistence_batch_write_p95_ms", 50.0),
            ("persistence_batch_write_p99_ms", 100.0),
            ("persistence_batch_fill_wait_p95_ms", 20.0),
            ("persistence_durable_completion_p95_ms", 50.0),
            ("persistence_repository_insert_p95_ms", 20.0),
            ("scanner_symbol_p95_ms", 100.0),
            ("gateway_publisher_p95_ms", 20.0),
            ("gateway_queue_wait_p95_ms", 10.0),
            ("clickhouse_table_write_p95_ms", 20.0),
        ):
            first = _median(first_window, key)
            last = _median(last_window, key)
            if first is not None and last is not None:
                threshold = max(first * 1.5, first + min_increase)
                if last > threshold:
                    failures.append(
                        f"{key} degraded over time: first-window median "
                        f"{first:.1f}ms, last-window median {last:.1f}ms"
                    )

        first_queue = _median(first_window, "persistence_queue_depth")
        last_queue = _median(last_window, "persistence_queue_depth")
        if (
            first_queue is not None
            and last_queue is not None
            and last_queue > first_queue + max(10.0, first_queue * 0.5)
        ):
            failures.append(
                f"persistence queue grew over time: {first_queue:.1f} -> {last_queue:.1f}"
            )

        first_clickhouse_pending = _median(first_window, "clickhouse_pending_rows")
        last_clickhouse_pending = _median(last_window, "clickhouse_pending_rows")
        if (
            first_clickhouse_pending is not None
            and last_clickhouse_pending is not None
            and last_clickhouse_pending
            > first_clickhouse_pending + max(10.0, first_clickhouse_pending * 0.5)
        ):
            failures.append(
                "ClickHouse pending rows grew over time: "
                f"{first_clickhouse_pending:.1f} -> {last_clickhouse_pending:.1f}"
            )

        container_names = set(first_window[0].get("containers", {}))
        for name in sorted(container_names):
            first_memory = _median(
                [
                    {
                        "memory": sample.get("containers", {})
                        .get(name, {})
                        .get("memory_bytes")
                    }
                    for sample in first_window
                ],
                "memory",
            )
            last_memory = _median(
                [
                    {
                        "memory": sample.get("containers", {})
                        .get(name, {})
                        .get("memory_bytes")
                    }
                    for sample in last_window
                ],
                "memory",
            )
            if (
                first_memory is not None
                and last_memory is not None
                and last_memory > first_memory * 1.25
                and last_memory - first_memory > 256 * 1024 * 1024
            ):
                failures.append(
                    f"{name} memory grew by more than 25% and 256MiB during the soak"
                )

    for sample in samples:
        if sample.get("health_status") not in (None, "healthy"):
            warnings.append(
                f"overall health status was {sample.get('health_status')} "
                f"at {sample.get('sampled_at_utc')}"
            )
    return {
        "passed": not failures,
        "safe_to_continue": not fatal_failures,
        "fatal_failure_count": len(fatal_failures),
        "fatal_failures": fatal_failures,
        "failure_count": len(failures),
        "failures": failures,
        "warnings": warnings,
        "sample_count": len(samples),
        "smoke_samples": len(smoke),
        "soak_samples": len(soak),
        "event_loop_p95_median_ms": event_loop_p95,
        "event_loop_p99_median_ms": event_loop_p99,
        "scanner_symbol_p95_median_ms": _median(soak or smoke, "scanner_symbol_p95_ms"),
        "scanner_stage_p95_max_median_ms": _median(
            soak or smoke, "scanner_stage_p95_max_ms"
        ),
        "scanner_stage_p99_max_median_ms": _median(
            soak or smoke, "scanner_stage_p99_max_ms"
        ),
        "scanner_cpu_inline_calls_last_sample": (
            (soak or smoke)[-1].get("scanner_cpu_inline_calls")
            if (soak or smoke)
            else None
        ),
        "scanner_cpu_process_pool_completed_last_sample": (
            (soak or smoke)[-1].get("scanner_cpu_process_pool_completed")
            if (soak or smoke)
            else None
        ),
        "scanner_cpu_executor_roundtrip_p95_median_ms": _median(
            soak or smoke, "scanner_cpu_executor_roundtrip_p95_ms"
        ),
        "scanner_cpu_executor_overhead_p95_median_ms": _median(
            soak or smoke, "scanner_cpu_executor_overhead_p95_ms"
        ),
        "scanner_stage_latency_last_sample": (
            (soak or smoke)[-1].get("scanner_stage_latency", {})
            if (soak or smoke)
            else {}
        ),
        "persistence_batch_write_p95_median_ms": _median(
            soak or smoke, "persistence_batch_write_p95_ms"
        ),
        "persistence_batch_fill_wait_p95_median_ms": _median(
            soak or smoke, "persistence_batch_fill_wait_p95_ms"
        ),
        "persistence_durable_completion_p95_median_ms": _median(
            soak or smoke, "persistence_durable_completion_p95_ms"
        ),
        "persistence_inbox_registration_p95_median_ms": _median(
            soak or smoke, "persistence_inbox_registration_p95_ms"
        ),
        "persistence_inbox_batch_freeze_p95_median_ms": _median(
            soak or smoke, "persistence_inbox_batch_freeze_p95_ms"
        ),
        "persistence_inbox_claim_p95_median_ms": _median(
            soak or smoke, "persistence_inbox_claim_p95_ms"
        ),
        "persistence_inbox_projection_p95_median_ms": _median(
            soak or smoke, "persistence_inbox_projection_p95_ms"
        ),
        "persistence_inbox_completion_p95_median_ms": _median(
            soak or smoke, "persistence_inbox_completion_p95_ms"
        ),
        "persistence_repository_insert_p95_median_ms": _median(
            soak or smoke, "persistence_repository_insert_p95_ms"
        ),
        "gateway_publisher_p95_median_ms": _median(
            soak or smoke, "gateway_publisher_p95_ms"
        ),
        "gateway_queue_wait_p95_median_ms": _median(
            soak or smoke, "gateway_queue_wait_p95_ms"
        ),
        "clickhouse_table_write_p95_median_ms": _median(
            soak or smoke, "clickhouse_table_write_p95_ms"
        ),
        "host_cpu_by_core_last_sample": (
            samples[-1].get("host_cpu_by_core_percent", {}) if samples else {}
        ),
        "app_thread_cpu_by_last_cpu_last_sample": (
            samples[-1].get("app_thread_cpu_by_last_cpu_percent", {}) if samples else {}
        ),
        "app_thread_cpu_top_last_sample": (
            samples[-1].get("app_thread_cpu_top", []) if samples else []
        ),
        "redis_ops_per_second_median": _median(
            soak or smoke, "redis_instantaneous_ops_per_sec"
        ),
        "redis_slowlog_max_duration_us": max(
            (
                _number(sample.get("redis_slowlog_max_duration_us")) or 0.0
                for sample in samples
            ),
            default=0.0,
        ),
    }


def run_phase(
    phase: str,
    duration_seconds: int,
    interval_seconds: int,
    health_url: str,
    containers: tuple[str, ...],
    output,
    samples: list[dict[str, Any]],
    previous_cpu: dict[str, tuple[int, ...]],
    previous_thread_cpu: dict[str, tuple[int, int, str]],
    previous_thread_sample_at: float,
) -> tuple[
    dict[str, tuple[int, ...]],
    dict[str, tuple[int, int, str]],
    float,
]:
    deadline = time.monotonic() + duration_seconds
    while True:
        (
            sample,
            previous_cpu,
            previous_thread_cpu,
            previous_thread_sample_at,
        ) = collect_sample(
            phase,
            health_url,
            containers,
            previous_cpu,
            previous_thread_cpu,
            previous_thread_sample_at,
        )
        samples.append(sample)
        output.write(json.dumps(sample, sort_keys=True) + "\n")
        output.flush()
        print(
            f"{phase} {sample['sampled_at_utc']} "
            f"http={sample.get('health_http_code')} "
            f"event_loop_p95_ms={sample.get('event_loop_p95_ms')} "
            f"event_loop_p99_ms={sample.get('event_loop_p99_ms')} "
            f"persistence_p95_ms={sample.get('persistence_batch_write_p95_ms')} "
            f"gateway_p95_ms={sample.get('gateway_publisher_p95_ms')} "
            f"clickhouse_p95_ms={sample.get('clickhouse_table_write_p95_ms')}",
            flush=True,
        )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(interval_seconds, remaining))
    return previous_cpu, previous_thread_cpu, previous_thread_sample_at


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--health-url",
        default="http://127.0.0.1:18092/health",
    )
    parser.add_argument("--output", required=True)
    parser.add_argument("--smoke-seconds", type=int, default=300)
    parser.add_argument("--soak-seconds", type=int, default=1800)
    parser.add_argument("--interval-seconds", type=int, default=60)
    parser.add_argument("--containers", nargs="+", default=list(DEFAULT_CONTAINERS))
    args = parser.parse_args(argv)

    if min(args.smoke_seconds, args.soak_seconds, args.interval_seconds) <= 0:
        parser.error("durations and interval must be positive")

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    samples: list[dict[str, Any]] = []
    previous_cpu = _read_cpu_counters()
    app_container = next(
        (name for name in args.containers if name == "aitos-paper-run"),
        args.containers[0] if args.containers else "",
    )
    # The first sample establishes the per-thread baseline; deltas begin
    # with the next interval so startup-sized samples cannot distort CPU use.
    previous_thread_cpu: dict[str, tuple[int, int, str]] = {}
    previous_thread_sample_at = time.monotonic()
    with output_path.open("w", encoding="utf-8") as output:
        print(
            f"Starting {args.smoke_seconds}s smoke followed by "
            f"{args.soak_seconds}s soak; interval={args.interval_seconds}s; "
            f"output={output_path}",
            flush=True,
        )
        (
            previous_cpu,
            previous_thread_cpu,
            previous_thread_sample_at,
        ) = run_phase(
            "smoke",
            args.smoke_seconds,
            args.interval_seconds,
            args.health_url,
            tuple(args.containers),
            output,
            samples,
            previous_cpu,
            previous_thread_cpu,
            previous_thread_sample_at,
        )
        smoke_report = evaluate_samples(
            samples,
            smoke_seconds=args.smoke_seconds,
            soak_seconds=args.soak_seconds,
            interval_seconds=args.interval_seconds,
            require_soak=False,
        )
        if not smoke_report["safe_to_continue"]:
            print(json.dumps({"smoke": smoke_report}, indent=2, sort_keys=True))
            return 1
        if not smoke_report["passed"]:
            print(
                "Smoke acceptance is incomplete, but no fatal runtime or data-integrity "
                "condition was observed; continuing to the full soak.",
                flush=True,
            )
            print(json.dumps({"smoke": smoke_report}, indent=2, sort_keys=True))

        run_phase(
            "soak",
            args.soak_seconds,
            args.interval_seconds,
            args.health_url,
            tuple(args.containers),
            output,
            samples,
            previous_cpu,
            previous_thread_cpu,
            previous_thread_sample_at,
        )

    report = evaluate_samples(
        samples,
        smoke_seconds=args.smoke_seconds,
        soak_seconds=args.soak_seconds,
        interval_seconds=args.interval_seconds,
        require_soak=True,
    )
    report["output"] = str(output_path)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
