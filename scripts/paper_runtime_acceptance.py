#!/usr/bin/env python3
"""Fail-closed acceptance checks for live market-data quality in paper staging."""

from __future__ import annotations

import argparse
import cProfile
import json
import math
import os
import pstats
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any


def _records(path: Path, message: str | None = None) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.exists():
        return rows
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        start = line.find("{")
        if start < 0:
            continue
        try:
            item = json.loads(line[start:])
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(item, dict) and (
            message is None or item.get("message") == message
        ):
            rows.append(item)
    return rows


def _stack_summary(path: Path) -> dict[str, Any]:
    """Summarize faulthandler timer dumps emitted during event-loop stalls."""
    if not path.exists():
        return {"sample_count": 0, "current_thread_top_frames": []}
    all_frames: dict[str, int] = {}
    current_frames: dict[str, int] = {}
    sample_count = 0
    in_sample = False
    current_thread = False
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if "Timeout (" in line:
            sample_count += 1
            in_sample = True
            current_thread = False
            continue
        if not in_sample:
            continue
        if '"logger":' in line or '"timestamp":' in line:
            in_sample = False
            current_thread = False
            continue
        if "Current thread" in line:
            current_thread = True
            continue
        if re.search(r"Thread 0x[0-9a-fA-F]+", line):
            current_thread = False
            continue
        match = re.search(r'File "([^"]+)", line (\d+), in ([^\s]+)', line)
        if match is None:
            continue
        frame = f"{match.group(1)}:{match.group(2)}:{match.group(3)}"
        all_frames[frame] = all_frames.get(frame, 0) + 1
        if current_thread:
            current_frames[frame] = current_frames.get(frame, 0) + 1

    def top_frames(values: dict[str, int]) -> list[dict[str, Any]]:
        return [
            {"frame": frame, "count": count}
            for frame, count in sorted(
                values.items(), key=lambda item: (-item[1], item[0])
            )[:10]
        ]

    return {
        "sample_count": sample_count,
        "top_frames": top_frames(all_frames),
        "current_thread_top_frames": top_frames(current_frames),
    }


def _profile_stats_summary(
    stats: pstats.Stats, profile_path: str, scope: str, limit: int
) -> dict[str, Any]:
    functions = []
    for (filename, line, function), values in stats.stats.items():
        primitive_calls, calls, self_seconds, cumulative_seconds, _callers = values
        functions.append(
            {
                "function": function,
                "file": filename,
                "line": line,
                "primitive_calls": primitive_calls,
                "calls": calls,
                "self_cpu_seconds": round(self_seconds, 6),
                "cumulative_cpu_seconds": round(cumulative_seconds, 6),
            }
        )
    functions.sort(
        key=lambda item: (
            -item["cumulative_cpu_seconds"],
            -item["self_cpu_seconds"],
            item["file"],
            item["line"],
        )
    )
    return {
        "profile_path": profile_path,
        "total_calls": stats.total_calls,
        "primitive_calls": stats.prim_calls,
        "total_cpu_seconds": round(stats.total_tt, 6),
        "scope": scope,
        "top_functions": functions[: max(1, int(limit))],
    }


def _cpu_profile_summary(path: Path, limit: int = 25) -> dict[str, Any]:
    """Return exact function-level cProfile CPU totals for the main runtime thread."""
    stats = pstats.Stats(str(path))
    report = _profile_stats_summary(
        stats,
        str(path),
        "main runtime thread; process-pool workers are summarized separately",
        limit,
    )
    metadata_path = Path(f"{path}.json")
    if metadata_path.is_file():
        try:
            report["window_metadata"] = json.loads(
                metadata_path.read_text(encoding="utf-8")
            )
        except (OSError, json.JSONDecodeError):
            report["window_metadata"] = {"error": "profile metadata is unreadable"}
    return report


def _scanner_worker_cpu_profile_summary(
    profile_dir: Path, limit: int = 25
) -> dict[str, Any]:
    """Merge bounded cProfile samples collected inside spawned scanner workers."""
    paths = sorted(profile_dir.glob("scanner-worker-*.pstats"))
    if not paths:
        return {
            "sample_count": 0,
            "worker_process_count": 0,
            "profile_files": [],
            "top_functions": [],
        }
    stats = pstats.Stats(str(paths[0]))
    for path in paths[1:]:
        stats.add(str(path))
    worker_pids = {
        path.name.split("-")[2] for path in paths if len(path.name.split("-")) >= 4
    }
    report = _profile_stats_summary(
        stats,
        str(profile_dir),
        "spawned scanner CPU worker processes",
        limit,
    )
    report["sample_count"] = len(paths)
    report["worker_process_count"] = len(worker_pids)
    report["profile_files"] = [path.name for path in paths]
    return report


def _runtime_callgraph_summary(path: Path) -> dict[str, Any]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    edges = payload.get("edges")
    if not isinstance(edges, list):
        raise ValueError("runtime callgraph has no edges array")
    return {
        "profile_path": str(path),
        "snapshot": bool(payload.get("snapshot", False)),
        "unique_edge_count": int(payload.get("unique_edge_count", len(edges))),
        "call_count": int(payload.get("call_count", 0)),
        "capture_duration_seconds": float(
            payload.get("capture_duration_seconds", payload.get("duration_seconds", 0))
        ),
        "dropped_edge_count": int(payload.get("dropped_edge_count", 0)),
        "top_edges": sorted(
            edges,
            key=lambda item: int(item.get("calls", 0)),
            reverse=True,
        )[:25],
    }


def _module(health: dict[str, Any], module_id: str) -> dict[str, Any]:
    for item in health.get("modules", []):
        if isinstance(item, dict) and item.get("module_id") == module_id:
            details = item.get("details", {})
            return details if isinstance(details, dict) else {}
    return {}


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(
        0,
        min(len(ordered) - 1, int((len(ordered) - 1) * percentile + 0.999999)),
    )
    return ordered[index]


def _resolve_redis_container() -> str:
    """Resolve the Redis container name from CLI/env, defaulting to aitos-redis."""
    return (
        os.getenv("AITOS_REDIS_CONTAINER")
        or os.getenv("REDIS_CONTAINER")
        or "aitos-redis"
    )


def _resolve_redis_password(cli_password: str | None) -> str | None:
    """Resolve the Redis password from CLI arg or env (REDISCLI_AUTH preferred)."""
    if cli_password:
        return cli_password
    return (
        os.getenv("REDISCLI_AUTH")
        or os.getenv("AITOS_REDIS_PASSWORD")
        or os.getenv("REDIS_PASSWORD")
    )


def _redis_group_metrics(
    container: str | None = None, password: str | None = None
) -> tuple[list[dict[str, Any]] | None, str | None]:
    """Read Redis stream consumer-group pending and lag without mutating Redis."""
    container = container or _resolve_redis_container()
    password = password or _resolve_redis_password(None)
    if not password:
        return (
            None,
            "Redis password is not configured (set REDISCLI_AUTH, AITOS_REDIS_PASSWORD, or --redis-password)",
        )
    if not shutil.which("docker"):
        return None, "Docker CLI is unavailable"
    auth_env = f"REDISCLI_AUTH={password}"
    keys_result = subprocess.run(
        [
            "docker",
            "exec",
            "-e",
            auth_env,
            container,
            "redis-cli",
            "--raw",
            "--scan",
            "--pattern",
            "stream:market.*",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )
    if keys_result.returncode:
        return None, "could not list Redis market streams"
    keys = [key.strip() for key in keys_result.stdout.splitlines() if key.strip()]
    if not keys:
        return None, "no Redis market streams were found"
    groups: list[dict[str, Any]] = []
    for key in keys:
        result = subprocess.run(
            [
                "docker",
                "exec",
                "-e",
                auth_env,
                container,
                "redis-cli",
                "--json",
                "XINFO",
                "GROUPS",
                key,
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode:
            return None, f"XINFO GROUPS failed for {key}"
        try:
            stream_groups = json.loads(result.stdout or "[]")
        except json.JSONDecodeError:
            return None, f"XINFO GROUPS returned invalid JSON for {key}"
        if not isinstance(stream_groups, list):
            return None, f"XINFO GROUPS returned an invalid shape for {key}"
        for group in stream_groups:
            if isinstance(group, dict):
                groups.append({"stream": key, **group})
    if not groups:
        return None, "no Redis market-stream consumer groups were found"
    return groups, None


def _check_latency(
    blockers: list[str],
    notes: list[str],
    label: str,
    stats: Any,
    threshold_ms: float,
    metric: str = "p95_ms",
) -> None:
    if not isinstance(stats, dict):
        blockers.append(f"missing {label} latency evidence")
        return
    value = stats.get(metric)
    if not isinstance(value, (int, float)):
        blockers.append(f"missing {label} {metric} telemetry")
        return
    notes.append(f"{label}_{metric}={float(value):.1f}ms")
    if float(value) > threshold_ms:
        blockers.append(
            f"{label} {metric} {float(value):.1f}ms exceeds {threshold_ms:.1f}ms"
        )


def _record_latency_distribution(
    blockers: list[str],
    notes: list[str],
    label: str,
    stats: Any,
    *,
    millisecond_suffix: bool,
) -> None:
    if not isinstance(stats, dict):
        blockers.append(f"missing {label} p50/p95/p99/max latency distribution")
        return
    try:
        sample_count = int(stats.get("count", stats.get("sample_count", 0)) or 0)
    except (TypeError, ValueError):
        sample_count = 0
    if sample_count <= 0:
        blockers.append(f"{label} latency distribution has no samples")
        return
    suffix = "_ms" if millisecond_suffix else ""
    keys = tuple(f"{name}{suffix}" for name in ("p50", "p95", "p99", "max"))
    values = []
    for key in keys:
        value = stats.get(key)
        if not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            blockers.append(f"{label} latency distribution is missing {key}")
            return
        if float(value) < 0:
            blockers.append(f"{label} latency distribution has negative {key}")
            return
        values.append(float(value))
    if values != sorted(values):
        blockers.append(f"{label} p50/p95/p99/max latency values are not monotonic")
        return
    notes.append(
        f"{label}_distribution p50={values[0]:.3f} p95={values[1]:.3f} "
        f"p99={values[2]:.3f} max={values[3]:.3f} samples={sample_count}"
    )


def _latency_distribution_complete(stats: Any) -> bool:
    if not isinstance(stats, dict):
        return False
    try:
        sample_count = int(stats.get("count", 0) or 0)
    except (TypeError, ValueError):
        return False
    if sample_count <= 0:
        return False
    keys = ("p50_ms", "p95_ms", "p99_ms", "max_ms")
    values = []
    for key in keys:
        value = stats.get(key)
        if not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            return False
        if float(value) < 0:
            return False
        values.append(float(value))
    return values == sorted(values)


def _check_ws_receive_telemetry(
    ingestion: dict[str, Any], blockers: list[str], notes: list[str]
) -> None:
    canonical = ingestion.get("canonical_market_data")
    transport = canonical.get("transport") if isinstance(canonical, dict) else None
    percentiles = (
        transport.get("e2e_receive_percentiles")
        if isinstance(transport, dict)
        else None
    )
    if not isinstance(percentiles, dict):
        blockers.append("missing Binance websocket receive-stage telemetry")
        return
    _record_latency_distribution(
        blockers,
        notes,
        "WebSocket exchange source age",
        percentiles.get("source_age_ms"),
        millisecond_suffix=False,
    )
    _record_latency_distribution(
        blockers,
        notes,
        "WebSocket receive wait",
        percentiles.get("receive_wait_ms"),
        millisecond_suffix=False,
    )


def _check_clickhouse_server_latency(
    persistence: dict[str, Any], blockers: list[str], notes: list[str]
) -> None:
    snapshot = persistence.get("server_latency_snapshot")
    if not isinstance(snapshot, dict) or not snapshot:
        blockers.append(
            "missing ClickHouse server-side query_log/asynchronous_insert_log evidence"
        )
        return
    correlated = []
    for table, evidence in snapshot.items():
        if not isinstance(evidence, dict) or evidence.get("status") != "correlated":
            continue
        async_rows = evidence.get("async_insert_rows")
        flush_rows = evidence.get("flush_query_rows")
        if not isinstance(async_rows, list) or not async_rows:
            continue
        if not any(
            row.get("flush_query_id") for row in async_rows if isinstance(row, dict)
        ):
            continue
        if not isinstance(flush_rows, list) or not flush_rows:
            continue
        source_latency = evidence.get("source_query_latency")
        flush_latency = evidence.get("flush_query_latency")
        if not _latency_distribution_complete(source_latency):
            blockers.append(
                f"ClickHouse {table} source query latency lacks p50/p95/p99/max samples"
            )
            continue
        if not _latency_distribution_complete(flush_latency):
            blockers.append(
                f"ClickHouse {table} flush query latency lacks p50/p95/p99/max samples"
            )
            continue
        correlated.append(table)
    if not correlated:
        blockers.append(
            "no ClickHouse table has correlated client query_id, "
            "asynchronous_insert_log.flush_query_id and system.query_log evidence"
        )
    else:
        notes.append(
            "ClickHouse server query/async-insert/flush latency correlated tables="
            + ",".join(sorted(correlated))
        )


def evaluate(
    health: dict[str, Any],
    diagnostics: list[dict[str, Any]],
    runtime_events: list[dict[str, Any]],
    redis_groups: list[dict[str, Any]] | None = None,
    *,
    http_status: str = "200",
    stack_summary: dict[str, Any] | None = None,
    require_clickhouse_server_latency: bool = False,
    require_ws_receive_telemetry: bool = False,
    require_ntp_sync: bool = False,
    ntp_synchronized: str = "unknown",
    require_shared_decode: bool = False,
) -> tuple[list[str], list[str]]:
    blockers: list[str] = []
    notes: list[str] = []
    ntp_state = str(ntp_synchronized).strip().lower()
    if require_ntp_sync and ntp_state not in {"yes", "true", "1"}:
        blockers.append(
            f"host NTP synchronization is not confirmed (NTPSynchronized={ntp_state})"
        )
    elif ntp_state in {"yes", "true", "1"}:
        notes.append("host_ntp_synchronized=yes")
    if health.get("status") != "healthy":
        blockers.append(
            f"health endpoint reports {health.get('status', 'missing')!r}; "
            "strict readiness requires 'healthy'"
        )
    if str(http_status) != "200":
        blockers.append(f"health endpoint HTTP status {http_status}; expected 200")
    minimum_samples = int(os.getenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "100"))
    min_core_symbol_samples = int(
        os.getenv("AITOS_ACCEPTANCE_MIN_CORE_SYMBOL_SAMPLES", "20")
    )
    core_symbols = [
        symbol.strip().upper()
        for symbol in os.getenv(
            "AITOS_ACCEPTANCE_CORE_SYMBOLS", "BTCUSDT,ETHUSDT"
        ).split(",")
        if symbol.strip()
    ]
    min_live_fresh_pct = float(os.getenv("AITOS_ACCEPTANCE_MIN_LIVE_FRESH_PCT", "80"))
    max_rest_fallback_pct = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_REST_FALLBACK_PCT", "20")
    )
    min_depth_pct = float(os.getenv("AITOS_ACCEPTANCE_MIN_DEPTH_AVAILABLE_PCT", "50"))
    max_stale_ratio = float(os.getenv("AITOS_ACCEPTANCE_MAX_STALE_RATIO_60S", "10"))
    min_stale_samples = int(os.getenv("AITOS_ACCEPTANCE_MIN_STALE_SAMPLES", "100"))
    max_ws_errors = int(os.getenv("AITOS_ACCEPTANCE_MAX_WS_ERRORS_30M", "3"))
    max_sequence_gaps = int(os.getenv("AITOS_ACCEPTANCE_MAX_SEQUENCE_GAPS_30M", "3"))
    max_event_loop_lag = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_EVENT_LOOP_LAG_MS", "1000")
    )
    max_book_handler_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_BOOK_HANDLER_P95_MS", "500")
    )
    max_trade_handler_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_TRADE_HANDLER_P95_MS", "100")
    )
    max_redis_pending = int(os.getenv("AITOS_ACCEPTANCE_MAX_REDIS_PENDING", "500"))
    max_redis_lag = int(os.getenv("AITOS_ACCEPTANCE_MAX_REDIS_LAG", "1000"))
    max_ws_ping_rtt = float(os.getenv("AITOS_ACCEPTANCE_MAX_WS_PING_RTT_MS", "5000"))
    max_event_loop_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_EVENT_LOOP_P95_MS", "100")
    )
    max_event_loop_p99 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_EVENT_LOOP_P99_MS", "500")
    )
    max_redis_publish_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_REDIS_PUBLISH_P95_MS", "100")
    )
    max_redis_execute_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_REDIS_EXECUTE_P95_MS", "100")
    )
    max_persistence_queue_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_PERSISTENCE_QUEUE_P95_MS", "250")
    )
    max_persistence_batch_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_PERSISTENCE_BATCH_P95_MS", "2000")
    )
    max_event_version_persist_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_EVENT_VERSION_PERSIST_P95_MS", "1500")
    )
    max_trade_persist_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_TRADE_PERSIST_P95_MS", "1500")
    )
    max_book_persist_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_BOOK_PERSIST_P95_MS", "2000")
    )
    max_analytics_persist_p95 = float(
        os.getenv("AITOS_ACCEPTANCE_MAX_ANALYTICS_PERSIST_P95_MS", "1500")
    )

    if len(diagnostics) < minimum_samples:
        blockers.append(
            f"insufficient scanner freshness evidence: {len(diagnostics)} samples "
            f"(minimum {minimum_samples})"
        )
    else:
        fresh = sum(bool(row.get("live_fresh")) for row in diagnostics)
        rest = sum(
            "rest" in str(row.get("market_source", "")).lower() for row in diagnostics
        )
        depth = sum(bool(row.get("depth_ofi_available")) for row in diagnostics)
        total = len(diagnostics)
        fresh_pct = 100.0 * fresh / total
        rest_pct = 100.0 * rest / total
        depth_pct = 100.0 * depth / total
        notes.append(
            f"scanner samples={total} live_fresh={fresh_pct:.1f}% "
            f"REST_fallback={rest_pct:.1f}% depth_available={depth_pct:.1f}%"
        )
        if fresh_pct < min_live_fresh_pct:
            blockers.append(
                f"live freshness {fresh_pct:.1f}% is below {min_live_fresh_pct:.1f}%"
            )
        if rest_pct > max_rest_fallback_pct:
            blockers.append(
                f"REST fallback {rest_pct:.1f}% exceeds {max_rest_fallback_pct:.1f}%"
            )
        if depth_pct < min_depth_pct:
            blockers.append(
                f"fresh depth/OFI coverage {depth_pct:.1f}% is below "
                f"{min_depth_pct:.1f}%"
            )

    for symbol in core_symbols:
        symbol_rows = [
            row for row in diagnostics if str(row.get("symbol", "")).upper() == symbol
        ]
        if len(symbol_rows) < min_core_symbol_samples:
            blockers.append(
                f"{symbol} has insufficient scanner evidence: {len(symbol_rows)} "
                f"samples, requires {min_core_symbol_samples}"
            )
            continue
        symbol_fresh_pct = (
            100.0
            * sum(bool(row.get("live_fresh")) for row in symbol_rows)
            / len(symbol_rows)
        )
        symbol_rest_pct = (
            100.0
            * sum(
                "rest" in str(row.get("market_source", "")).lower()
                for row in symbol_rows
            )
            / len(symbol_rows)
        )
        symbol_depth_pct = (
            100.0
            * sum(bool(row.get("depth_ofi_available")) for row in symbol_rows)
            / len(symbol_rows)
        )
        notes.append(
            f"{symbol}_fresh={symbol_fresh_pct:.1f}% "
            f"REST_or_mixed={symbol_rest_pct:.1f}% "
            f"depth_OFI={symbol_depth_pct:.1f}% samples={len(symbol_rows)}"
        )
        if symbol_fresh_pct < min_live_fresh_pct:
            blockers.append(
                f"{symbol} live freshness {symbol_fresh_pct:.1f}% is below "
                f"{min_live_fresh_pct:.1f}%"
            )
        if symbol_rest_pct > max_rest_fallback_pct:
            blockers.append(
                f"{symbol} REST/mixed fallback {symbol_rest_pct:.1f}% exceeds "
                f"{max_rest_fallback_pct:.1f}%"
            )
        if symbol_depth_pct < min_depth_pct:
            blockers.append(
                f"{symbol} depth/OFI coverage {symbol_depth_pct:.1f}% is below "
                f"{min_depth_pct:.1f}%"
            )

    ingestion = _module(health, "data-ingestion-service")
    canonical = ingestion.get("canonical_market_data")
    if not isinstance(canonical, dict):
        blockers.append("missing canonical_market_data health evidence")
        canonical = {}
    gateway_health = canonical.get("health", {})
    if not isinstance(gateway_health, dict):
        blockers.append("missing canonical gateway health counters")
        gateway_health = {}
    stale_samples = gateway_health.get("stale_window_samples")
    if not isinstance(stale_samples, (int, float)) or stale_samples < min_stale_samples:
        blockers.append(
            f"insufficient rolling stale-event evidence: {stale_samples!r} samples "
            f"(minimum {min_stale_samples})"
        )
    stale_ratio = gateway_health.get("stale_event_ratio_60s")
    if not isinstance(stale_ratio, (int, float)):
        blockers.append("missing rolling 60-second stale-event ratio telemetry")
    else:
        notes.append(f"gateway stale_event_ratio_60s={float(stale_ratio) * 100:.2f}%")
        if float(stale_ratio) * 100 > max_stale_ratio:
            blockers.append(
                f"rolling stale-event ratio {float(stale_ratio) * 100:.2f}% "
                f"exceeds {max_stale_ratio:.2f}%"
            )

    transport = canonical.get("transport", {})
    if not isinstance(transport, dict):
        blockers.append("missing Binance WebSocket transport telemetry")
        transport = {}
    transport_state = str(transport.get("state", "unknown")).lower()
    if transport_state != "connected":
        blockers.append(f"Binance transport state is {transport_state}")
    abnormal = transport.get("abnormal_close_count")
    handshakes = transport.get("successful_handshakes")
    if (
        not isinstance(abnormal, (int, float))
        or not isinstance(handshakes, (int, float))
        or handshakes <= 0
    ):
        blockers.append("missing Binance WebSocket handshake/close counters")
    elif abnormal / handshakes > 0.10:
        blockers.append(
            f"abnormal WebSocket close ratio {int(abnormal)}/{int(handshakes)} "
            f"({100 * abnormal / handshakes:.1f}%) exceeds 10%"
        )
    ping_rtt = transport.get("max_ping_rtt_ms")
    if not isinstance(ping_rtt, (int, float)):
        blockers.append("missing maximum WebSocket ping RTT telemetry")
    elif float(ping_rtt) > max_ws_ping_rtt:
        blockers.append(
            f"maximum WebSocket ping RTT {float(ping_rtt):.1f}ms exceeds "
            f"{max_ws_ping_rtt:.1f}ms"
        )

    if not runtime_events:
        blockers.append("missing structured runtime log evidence")
    ws_errors = sum(
        1
        for row in runtime_events
        if row.get("message") == "Binance managed websocket error"
    )
    sequence_gaps = sum(
        1
        for row in runtime_events
        if row.get("stage") == "orderbook_sequence_rebootstrap"
    )
    notes.append(
        f"last-window websocket_errors={ws_errors} " f"sequence_reboots={sequence_gaps}"
    )
    if ws_errors > max_ws_errors:
        blockers.append(
            f"WebSocket errors in observation window: {ws_errors} "
            f"(maximum {max_ws_errors})"
        )
    if sequence_gaps > max_sequence_gaps:
        blockers.append(
            f"order-book sequence reboots in observation window: {sequence_gaps} "
            f"(maximum {max_sequence_gaps})"
        )

    if redis_groups is None:
        blockers.append("missing Redis consumer-group pending/lag evidence")
    elif not redis_groups or not all(
        isinstance(group.get("pending"), (int, float))
        and isinstance(group.get("lag"), (int, float))
        for group in redis_groups
    ):
        blockers.append("incomplete Redis consumer-group pending/lag evidence")
    else:
        pending_values = [int(group["pending"]) for group in redis_groups]
        lag_values = [int(group["lag"]) for group in redis_groups]
        max_pending = max(pending_values)
        max_lag = max(lag_values)
        notes.append(
            f"redis_groups={len(redis_groups)} max_pending={max_pending} "
            f"max_lag={max_lag}"
        )
        if max_pending > max_redis_pending:
            blockers.append(
                f"Redis consumer-group pending {max_pending} exceeds "
                f"{max_redis_pending}"
            )
        if max_lag > max_redis_lag:
            blockers.append(
                f"Redis consumer-group lag {max_lag} exceeds {max_redis_lag}"
            )

    event_bus = _module(health, "event-bus")
    e2e = event_bus.get("market_data_e2e", {})
    if not isinstance(e2e, dict):
        e2e = {}
    event_loop = e2e.get("event_loop", {})
    lag = event_loop.get("max_lag_ms") if isinstance(event_loop, dict) else None
    if not isinstance(lag, (int, float)):
        blockers.append("missing event-loop lag telemetry")
    else:
        notes.append(f"event_loop_max_lag_ms={float(lag):.1f}")
        if float(lag) > max_event_loop_lag:
            blockers.append(
                f"event-loop max lag {float(lag):.1f}ms exceeds "
                f"{max_event_loop_lag:.1f}ms"
            )
            stack_samples = (
                stack_summary.get("sample_count", 0)
                if isinstance(stack_summary, dict)
                else 0
            )
            if not isinstance(stack_samples, int) or stack_samples <= 0:
                blockers.append(
                    "event-loop lag exceeded its threshold but no faulthandler "
                    "stall-stack samples were captured"
                )

    if isinstance(stack_summary, dict):
        stack_samples = stack_summary.get("sample_count", 0)
        if isinstance(stack_samples, int) and stack_samples > 0:
            notes.append(f"event_loop_stall_stack_samples={stack_samples}")
            for frame in stack_summary.get("current_thread_top_frames", [])[:5]:
                if isinstance(frame, dict) and frame.get("frame"):
                    notes.append(
                        f"event_loop_current_thread_frame={frame['frame']} "
                        f"count={frame.get('count', 0)}"
                    )

    contention = event_bus.get("runtime_contention", {})
    contention_loop = (
        contention.get("event_loop", {}) if isinstance(contention, dict) else {}
    )
    _record_latency_distribution(
        blockers, notes, "event-loop", contention_loop, millisecond_suffix=True
    )
    _check_latency(blockers, notes, "event-loop", contention_loop, max_event_loop_p95)
    _check_latency(
        blockers,
        notes,
        "event-loop",
        contention_loop,
        max_event_loop_p99,
        metric="p99_ms",
    )

    publisher = event_bus.get("publisher", {})
    if not isinstance(publisher, dict):
        publisher = {}
    _record_latency_distribution(
        blockers,
        notes,
        "Redis publisher",
        publisher.get("total_latency"),
        millisecond_suffix=False,
    )
    _record_latency_distribution(
        blockers,
        notes,
        "Redis execute",
        publisher.get("redis_execute_latency"),
        millisecond_suffix=False,
    )
    _check_latency(
        blockers,
        notes,
        "Redis publisher",
        publisher.get("total_latency"),
        max_redis_publish_p95,
        metric="p95",
    )
    _check_latency(
        blockers,
        notes,
        "Redis execute",
        publisher.get("redis_execute_latency"),
        max_redis_execute_p95,
        metric="p95",
    )

    decoded_cache = event_bus.get("decoded_event_cache", {})
    if not isinstance(decoded_cache, dict):
        decoded_cache = {}
    if require_shared_decode:
        cache_hits = decoded_cache.get("hits")
        cache_misses = decoded_cache.get("misses")
        cache_size = decoded_cache.get("size")
        cache_limit = decoded_cache.get("max_entries")
        if not isinstance(cache_hits, (int, float)) or cache_hits <= 0:
            blockers.append("shared decode cache has no measured cross-group hits")
        if not isinstance(cache_misses, (int, float)) or cache_misses <= 0:
            blockers.append("shared decode cache has no measured decode misses")
        if (
            not isinstance(cache_size, (int, float))
            or not isinstance(cache_limit, (int, float))
            or cache_size < 0
            or cache_limit <= 0
            or cache_size > cache_limit
        ):
            blockers.append("shared decode cache size/capacity telemetry is invalid")
        for metric_name, label in (
            ("decode_latency", "shared event decode"),
            ("handler_copy_latency", "isolated handler payload copy"),
        ):
            distribution = decoded_cache.get(metric_name)
            _record_latency_distribution(
                blockers, notes, label, distribution, millisecond_suffix=True
            )
    consumer = event_bus.get("consumer", {})
    if not isinstance(consumer, dict):
        consumer = {}
    _record_latency_distribution(
        blockers,
        notes,
        "EventBus consumer read",
        consumer.get("read_latency"),
        millisecond_suffix=False,
    )
    _record_latency_distribution(
        blockers,
        notes,
        "EventBus handler",
        consumer.get("handler_latency"),
        millisecond_suffix=False,
    )
    _record_latency_distribution(
        blockers,
        notes,
        "EventBus durable ACK",
        consumer.get("ack_latency"),
        millisecond_suffix=False,
    )
    _check_latency(
        blockers,
        notes,
        "EventBus consumer read",
        consumer.get("read_latency"),
        float(os.getenv("AITOS_ACCEPTANCE_MAX_CONSUMER_READ_P95_MS", "500")),
        metric="p95",
    )
    _check_latency(
        blockers,
        notes,
        "EventBus handler",
        consumer.get("handler_latency"),
        float(os.getenv("AITOS_ACCEPTANCE_MAX_CONSUMER_HANDLER_P95_MS", "1000")),
        metric="p95",
    )
    _check_latency(
        blockers,
        notes,
        "EventBus durable ACK",
        consumer.get("ack_latency"),
        float(os.getenv("AITOS_ACCEPTANCE_MAX_CONSUMER_ACK_P95_MS", "500")),
        metric="p95",
    )
    consumed_events = event_bus.get("consumed_events")
    acked_events = event_bus.get("acked_events")
    if isinstance(consumed_events, (int, float)) and isinstance(
        acked_events, (int, float)
    ):
        unacked_events = max(0, int(consumed_events) - int(acked_events))
        notes.append(f"eventbus_unacked_events={unacked_events}")
        max_unacked_events = int(
            os.getenv("AITOS_ACCEPTANCE_MAX_EVENTBUS_UNACKED", "100")
        )
        if unacked_events > max_unacked_events:
            blockers.append(
                f"EventBus consumed-but-unacked events {unacked_events} exceed "
                f"{max_unacked_events}"
            )
    else:
        blockers.append("missing EventBus consumed/ACK counter evidence")

    ingestion = _module(health, "data-ingestion-service")
    persistence = ingestion.get("canonical_persistence", {})
    if not isinstance(persistence, dict):
        persistence = {}
    _record_latency_distribution(
        blockers,
        notes,
        "canonical persistence queue",
        persistence.get("queue_wait"),
        millisecond_suffix=True,
    )
    _record_latency_distribution(
        blockers,
        notes,
        "canonical persistence batch",
        persistence.get("batch_write"),
        millisecond_suffix=True,
    )
    _check_latency(
        blockers,
        notes,
        "canonical persistence queue",
        persistence.get("queue_wait"),
        max_persistence_queue_p95,
    )
    _check_latency(
        blockers,
        notes,
        "canonical persistence batch",
        persistence.get("batch_write"),
        max_persistence_batch_p95,
    )
    table_latency = persistence.get("table_write_latency", {})
    if not isinstance(table_latency, dict):
        table_latency = {}
    for table_name, table_stats in table_latency.items():
        _record_latency_distribution(
            blockers,
            notes,
            f"persistence {table_name}",
            table_stats,
            millisecond_suffix=True,
        )
    repository_insert_latency = persistence.get("repository_insert_round_trip", {})
    if isinstance(repository_insert_latency, dict):
        for table_name, table_stats in repository_insert_latency.items():
            if (
                isinstance(table_stats, dict)
                and int(table_stats.get("count", 0) or 0) > 0
            ):
                _record_latency_distribution(
                    blockers,
                    notes,
                    f"repository insert {table_name}",
                    table_stats,
                    millisecond_suffix=True,
                )
                if int(table_stats.get("count", 0) or 0) > 1:
                    try:
                        context_reuse = int(
                            table_stats.get("insert_context_reuse_count", 0) or 0
                        )
                        context_misses = int(
                            table_stats.get("insert_context_cache_misses", 0) or 0
                        )
                        context_creation = table_stats.get(
                            "insert_context_creation", {}
                        )
                        context_creation_count = int(
                            context_creation.get("count", 0) or 0
                        )
                    except (AttributeError, TypeError, ValueError):
                        context_reuse = context_misses = context_creation_count = 0
                    if (
                        context_reuse < 1
                        or context_misses < 1
                        or context_creation_count < 1
                    ):
                        blockers.append(
                            f"repository insert {table_name} did not demonstrate "
                            "reusable ClickHouse insert-context setup"
                        )
                    else:
                        notes.append(
                            f"repository insert {table_name} context_reuse={context_reuse} "
                            f"context_creations={context_creation_count}"
                        )
    _check_latency(
        blockers,
        notes,
        "event-version persistence",
        table_latency.get("market_event_versions"),
        max_event_version_persist_p95,
    )
    _check_latency(
        blockers,
        notes,
        "trade persistence",
        table_latency.get("trade_ticks"),
        max_trade_persist_p95,
    )
    _check_latency(
        blockers,
        notes,
        "order-book persistence",
        table_latency.get("order_book_snapshots"),
        max_book_persist_p95,
    )
    if require_clickhouse_server_latency:
        _check_clickhouse_server_latency(persistence, blockers, notes)

    if require_ws_receive_telemetry:
        _check_ws_receive_telemetry(ingestion, blockers, notes)

    analytics_persistence = _module(health, "market-os-persistence")
    analytics_tables = analytics_persistence.get("table_write_latency", {})
    if not isinstance(analytics_tables, dict):
        analytics_tables = {}
    for table_name, table_stats in analytics_tables.items():
        _record_latency_distribution(
            blockers,
            notes,
            f"analytics {table_name}",
            table_stats,
            millisecond_suffix=True,
        )
    _check_latency(
        blockers,
        notes,
        "analytics persistence",
        analytics_tables.get("live_analytics_events"),
        max_analytics_persist_p95,
    )

    traces = e2e.get("recent_traces", [])
    by_topic: dict[str, list[float]] = {"market.book.snapshot": [], "market.trade": []}
    if isinstance(traces, list):
        for trace in traces:
            if not isinstance(trace, dict):
                continue
            topic = trace.get("topic")
            latency = trace.get("latency_ms")
            if topic in by_topic and isinstance(latency, (int, float)):
                by_topic[topic].append(float(latency))
    for topic, threshold, label in (
        ("market.book.snapshot", max_book_handler_p95, "book-handler"),
        ("market.trade", max_trade_handler_p95, "trade-handler"),
    ):
        values = by_topic[topic]
        p50 = _percentile(values, 0.50)
        p95 = _percentile(values, 0.95)
        p99 = _percentile(values, 0.99)
        if p50 is None or p95 is None or p99 is None:
            blockers.append(f"missing recent {label} p50/p95/p99/max latency samples")
        else:
            maximum = max(values)
            notes.append(
                f"{label}_recent p50={p50:.1f}ms p95={p95:.1f}ms "
                f"p99={p99:.1f}ms max={maximum:.1f}ms samples={len(values)}"
            )
            if p95 > threshold:
                blockers.append(f"{label} p95 {p95:.1f}ms exceeds {threshold:.1f}ms")

    scanner = _module(health, "opportunity-scanner")
    scan_runtime = scanner.get("scan_runtime", {})
    symbol_execution = (
        scan_runtime.get("symbol_execution", {})
        if isinstance(scan_runtime, dict)
        else {}
    )
    minimum_scanner_samples = int(
        os.getenv("AITOS_ACCEPTANCE_MIN_SCANNER_SAMPLES", "20")
    )
    max_scanner_p95 = float(os.getenv("AITOS_ACCEPTANCE_MAX_SCANNER_P95_MS", "4500"))
    max_scanner_p99 = float(os.getenv("AITOS_ACCEPTANCE_MAX_SCANNER_P99_MS", "5000"))
    max_scanner_max = float(os.getenv("AITOS_ACCEPTANCE_MAX_SCANNER_MAX_MS", "5000"))
    if not isinstance(scan_runtime, dict) or not isinstance(symbol_execution, dict):
        blockers.append("missing scanner symbol-execution latency telemetry")
    else:
        _record_latency_distribution(
            blockers,
            notes,
            "scanner symbol execution",
            symbol_execution,
            millisecond_suffix=True,
        )
        count = symbol_execution.get("count")
        if not isinstance(count, (int, float)) or count < minimum_scanner_samples:
            blockers.append(
                f"insufficient scanner execution samples: {count!r} "
                f"(minimum {minimum_scanner_samples})"
            )
        _check_latency(
            blockers,
            notes,
            "scanner symbol execution",
            symbol_execution,
            max_scanner_p95,
        )
        _check_latency(
            blockers,
            notes,
            "scanner symbol execution",
            symbol_execution,
            max_scanner_p99,
            metric="p99_ms",
        )
        _check_latency(
            blockers,
            notes,
            "scanner symbol execution",
            symbol_execution,
            max_scanner_max,
            metric="max_ms",
        )
        configured_timeout = scan_runtime.get("configured_timeout_seconds")
        if not isinstance(configured_timeout, (int, float)) or configured_timeout <= 0:
            blockers.append("missing positive scanner analysis deadline")
        elif float(configured_timeout) * 1000.0 > max_scanner_max:
            blockers.append(
                "scanner analysis deadline exceeds the configured runtime "
                f"acceptance maximum: {configured_timeout}s"
            )

    return blockers, notes


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--health", required=True, type=Path)
    parser.add_argument("--diagnostics", required=True, type=Path)
    parser.add_argument("--runtime-log", required=True, type=Path)
    parser.add_argument("--http-status", default="200")
    parser.add_argument(
        "--cpu-profile",
        type=Path,
        help="Optional cProfile artifact produced with AITOS_CPU_PROFILE_PATH",
    )
    parser.add_argument("--cpu-profile-top", type=int, default=25)
    parser.add_argument("--scanner-worker-profile-dir", type=Path)
    parser.add_argument("--require-cpu-profile", action="store_true")
    parser.add_argument("--require-scanner-worker-profile", action="store_true")
    parser.add_argument("--require-clickhouse-server-latency", action="store_true")
    parser.add_argument("--require-ws-receive-telemetry", action="store_true")
    parser.add_argument("--require-shared-decode", action="store_true")
    parser.add_argument("--ntp-synchronized", default="unknown")
    parser.add_argument("--require-ntp-sync", action="store_true")
    parser.add_argument("--runtime-callgraph", type=Path)
    parser.add_argument("--require-runtime-callgraph", action="store_true")
    parser.add_argument(
        "--redis-container",
        default=os.getenv("AITOS_REDIS_CONTAINER", "aitos-redis"),
        help="Docker container name of the Redis instance to query",
    )
    parser.add_argument(
        "--redis-password",
        default=os.getenv("REDISCLI_AUTH", os.getenv("AITOS_REDIS_PASSWORD", "")),
        help="Redis password (also via REDISCLI_AUTH / AITOS_REDIS_PASSWORD)",
    )
    args = parser.parse_args()
    try:
        health = json.loads(args.health.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"BLOCKER: cannot read health JSON: {exc}")
        return 2
    if not isinstance(health, dict):
        print("BLOCKER: health response is not a JSON object")
        return 2
    diagnostics = _records(args.diagnostics, "paper signal diagnostics")
    runtime_events = _records(args.runtime_log)
    redis_groups, redis_error = _redis_group_metrics(
        container=args.redis_container, password=args.redis_password or None
    )
    blockers, notes = evaluate(
        health,
        diagnostics,
        runtime_events,
        redis_groups,
        http_status=str(args.http_status),
        stack_summary=_stack_summary(args.runtime_log),
        require_clickhouse_server_latency=args.require_clickhouse_server_latency,
        require_ws_receive_telemetry=args.require_ws_receive_telemetry,
        require_ntp_sync=args.require_ntp_sync,
        ntp_synchronized=args.ntp_synchronized,
        require_shared_decode=args.require_shared_decode,
    )
    if redis_error:
        blockers.append(f"Redis consumer-group telemetry unavailable: {redis_error}")
    print("=== Market-data runtime acceptance gate ===")
    if args.cpu_profile is None:
        if args.require_cpu_profile:
            blockers.append("main runtime CPU profile is required but was not supplied")
    else:
        try:
            profile = _cpu_profile_summary(args.cpu_profile, args.cpu_profile_top)
        except (OSError, pstats.StatsError, ValueError) as exc:
            blockers.append(f"CPU profile could not be read: {exc}")
        else:
            print("CPU PROFILE: " + json.dumps(profile, sort_keys=True))
            if args.require_cpu_profile:
                if profile["total_calls"] <= 0 or profile["total_cpu_seconds"] <= 0:
                    blockers.append(
                        "main runtime CPU profile contains no measured CPU work"
                    )
                metadata = profile.get("window_metadata")
                if not isinstance(metadata, dict):
                    blockers.append(
                        "main runtime CPU profile is missing bounded-window metadata"
                    )
                elif float(metadata.get("profile_duration_seconds", 0)) < 5:
                    blockers.append(
                        "main runtime CPU profile window captured fewer than 5 seconds"
                    )
    if args.runtime_callgraph is None:
        if args.require_runtime_callgraph:
            blockers.append("runtime callgraph is required but was not supplied")
    else:
        try:
            runtime_graph = _runtime_callgraph_summary(args.runtime_callgraph)
        except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
            blockers.append(f"runtime callgraph could not be read: {exc}")
        else:
            print("RUNTIME CALLGRAPH: " + json.dumps(runtime_graph, sort_keys=True))
            if args.require_runtime_callgraph:
                if runtime_graph["unique_edge_count"] <= 0:
                    blockers.append("runtime callgraph contains no dynamic call edges")
                if runtime_graph["capture_duration_seconds"] <= 0:
                    blockers.append(
                        "runtime callgraph has no measured capture duration"
                    )
                if not runtime_graph["snapshot"]:
                    blockers.append(
                        "runtime callgraph was not flushed during the running process"
                    )
    if args.scanner_worker_profile_dir is None:
        if args.require_scanner_worker_profile:
            blockers.append("scanner worker CPU profile directory is required")
    else:
        try:
            worker_profile = _scanner_worker_cpu_profile_summary(
                args.scanner_worker_profile_dir, args.cpu_profile_top
            )
        except (OSError, pstats.StatsError, ValueError) as exc:
            blockers.append(f"scanner worker CPU profile could not be read: {exc}")
        else:
            print(
                "SCANNER WORKER CPU PROFILE: "
                + json.dumps(worker_profile, sort_keys=True)
            )
            if args.require_scanner_worker_profile and (
                worker_profile["sample_count"] <= 0
                or worker_profile.get("total_calls", 0) <= 0
                or worker_profile.get("total_cpu_seconds", 0) <= 0
                or not worker_profile.get("top_functions")
            ):
                blockers.append(
                    "scanner worker CPU profile contains no measured worker CPU functions"
                )
    for note in notes:
        print(f"OBSERVATION: {note}")
    for blocker in blockers:
        print(f"BLOCKER: {blocker}")
    if blockers:
        print(f"FAIL: {len(blockers)} market-data acceptance blocker(s)")
        return 1
    print("PASS: market-data freshness, transport and latency acceptance gates passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
