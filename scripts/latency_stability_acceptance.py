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


def _container_snapshot(names: 