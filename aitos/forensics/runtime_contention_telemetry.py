"""Runtime contention telemetry for Redis, event-loop scheduling, and persistence.

Observational only. This module intentionally does not change concurrency, CPU
limits, retries, ordering, or freshness policy. It adds measurements needed to
decide whether the next bottleneck is application code, Redis, or CPU quota.
"""

from __future__ import annotations

import asyncio
import faulthandler
import os
import threading
import time
from collections import deque
from dataclasses import replace
from functools import wraps
from typing import Any

_INSTALLED = False
REDIS_SERVER_INFO_TIMEOUT_SECONDS = 0.5
# Stack dumps are opt-in: faulthandler's delayed dump timer is process-global,
# so enabling it by default creates avoidable cross-watchdog interference.
EVENT_LOOP_STALL_TRACE_SECONDS = 0.0
_STALL_TRACE_TIMER_LOCK = threading.Lock()


def _logger():
    from aitos.logging_setup import get_logger

    return get_logger("aitos.forensics.contention")


def _cgroup_cpu() -> dict[str, int] | None:
    for path in ("/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/cpu/cpu.stat"):
        try:
            values: dict[str, int] = {}
            with open(path, encoding="utf-8") as handle:
                for line in handle:
                    parts = line.split()
                    if len(parts) == 2:
                        try:
                            values[parts[0]] = int(parts[1])
                        except ValueError:
                            pass
            return values or None
        except OSError:
            continue
    return None


def _cgroup_memory() -> dict[str, int] | None:
    for path in (
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ):
        try:
            with open(path, encoding="utf-8") as handle:
                return {"current_bytes": int(handle.read().strip())}
        except (OSError, ValueError):
            continue
    return None


def _record(bucket: dict[str, Any], elapsed_ms: float) -> None:
    bucket["count"] += 1
    bucket["total_ms"] += elapsed_ms
    bucket["max_ms"] = max(bucket["max_ms"], elapsed_ms)
    bucket["min_ms"] = (
        elapsed_ms if bucket["min_ms"] is None else min(bucket["min_ms"], elapsed_ms)
    )
    bucket["over_100ms"] += elapsed_ms >= 100
    bucket["over_1000ms"] += elapsed_ms >= 1000
    bucket["samples_ms"].append(elapsed_ms)


def _bucket() -> dict[str, Any]:
    return {
        "count": 0,
        "total_ms": 0.0,
        "max_ms": 0.0,
        "min_ms": None,
        "over_100ms": 0,
        "over_1000ms": 0,
        "samples_ms": deque(maxlen=2048),
    }


def _format(bucket: dict[str, Any]) -> dict[str, Any]:
    count = int(bucket["count"])
    samples = sorted(bucket.get("samples_ms", ()))

    def percentile(fraction: float) -> float | None:
        if not samples:
            return None
        index = max(
            0,
            min(len(samples) - 1, int((len(samples) - 1) * fraction + 0.999999)),
        )
        return round(samples[index], 3)

    out = {key: value for key, value in bucket.items() if key != "samples_ms"}
    out["avg_ms"] = round(bucket["total_ms"] / count, 3) if count else 0.0
    out["total_ms"] = round(bucket["total_ms"], 3)
    out["max_ms"] = round(bucket["max_ms"], 3)
    out["p50_ms"] = percentile(0.50)
    out["p95_ms"] = percentile(0.95)
    out["p99_ms"] = percentile(0.99)
    out["percentile_sample_count"] = len(samples)
    if bucket["min_ms"] is not None:
        out["min_ms"] = round(bucket["min_ms"], 3)
    return out


def _start_watchdog(event_bus: Any) -> None:
    task = getattr(event_bus, "_contention_watchdog_task", None)
    if task is not None and not task.done():
        return
    event_bus._contention_watchdog_task = asyncio.create_task(
        _watchdog(event_bus), name="aitos-event-loop-contention-watchdog"
    )


def _stall_trace_timeout_seconds() -> float:
    try:
        return max(
            0.0,
            float(
                os.getenv(
                    "AITOS_EVENT_LOOP_STALL_TRACE_SECONDS",
                    str(EVENT_LOOP_STALL_TRACE_SECONDS),
                )
            ),
        )
    except ValueError:
        return EVENT_LOOP_STALL_TRACE_SECONDS


async def _watchdog(event_bus: Any) -> None:
    loop = asyncio.get_running_loop()
    interval = 0.5
    stall_timeout = _stall_trace_timeout_seconds()
    expected = loop.time() + interval
    trace_timer_owned = False
    try:
        while True:
            if stall_timeout > 0 and _STALL_TRACE_TIMER_LOCK.acquire(blocking=False):
                try:
                    # faulthandler's delayed timer is process-global. Only one
                    # EventBus watchdog may own it at a time; other instances
                    # continue collecting loop-lag metrics without touching it.
                    faulthandler.dump_traceback_later(stall_timeout, repeat=False)
                    trace_timer_owned = True
                except Exception:
                    _STALL_TRACE_TIMER_LOCK.release()
                    raise
            await asyncio.sleep(interval)
            if trace_timer_owned:
                try:
                    faulthandler.cancel_dump_traceback_later()
                finally:
                    _STALL_TRACE_TIMER_LOCK.release()
                    trace_timer_owned = False
            now = loop.time()
            lag_ms = max(0.0, (now - expected) * 1000)
            expected = now + interval
            stats = getattr(event_bus, "_contention_loop", _bucket())
            event_bus._contention_loop = stats
            _record(stats, lag_ms)
            event_bus._contention_last = {
                "lag_ms": round(lag_ms, 3),
                "at_ms": round(time.time() * 1000, 3),
                "cgroup_cpu": _cgroup_cpu(),
            }
            if lag_ms >= 100:
                gate = getattr(event_bus, "_contention_lag_log_gate", None)
                if gate is None:
                    from aitos.logging_setup import IntervalLogGate

                    gate = IntervalLogGate(5.0)
                    event_bus._contention_lag_log_gate = gate
                allowed, suppressed = gate.allow()
                if allowed:
                    payload = dict(event_bus._contention_last)
                    if suppressed:
                        payload["suppressed_since_last"] = suppressed
                    _logger().warning(
                        "event-loop scheduling lag",
                        extra={"aitos_extra": payload},
                    )
    finally:
        if trace_timer_owned:
            try:
                faulthandler.cancel_dump_traceback_later()
            finally:
                _STALL_TRACE_TIMER_LOCK.release()


def install() -> None:
    global _INSTALLED
    if _INSTALLED:
        return
    _INSTALLED = True
    try:
        from aitos.eventbus.redis_bus import EventBus
    except Exception:
        return
    _install_eventbus(EventBus)
    _install_repository()


async def _read_redis_server_info(
    redis: Any, timeout_seconds: float = REDIS_SERVER_INFO_TIMEOUT_SECONDS
) -> dict[str, Any]:
    """Read Redis server diagnostics in one bounded INFO round-trip."""
    info = await asyncio.wait_for(redis.info(), timeout=timeout_seconds)
    keys = (
        "redis_version",
        "hz",
        "uptime_in_seconds",
        "instantaneous_ops_per_sec",
        "instantaneous_input_kbps",
        "instantaneous_output_kbps",
        "rejected_connections",
        "blocked_clients",
        "connected_clients",
    )
    result = {key: info[key] for key in keys if key in info}
    commandstats: dict[str, dict[str, Any]] = {}
    for command in ("xadd", "xreadgroup", "xack", "ping", "info"):
        raw_stats = info.get(f"cmdstat_{command}")
        if not isinstance(raw_stats, dict):
            continue
        stats = {
            key: raw_stats[key]
            for key in (
                "calls",
                "usec",
                "usec_per_call",
                "rejected_calls",
                "failed_calls",
            )
            if key in raw_stats
        }
        if "usec_per_call" in stats:
            stats["average_server_execution_ms"] = round(
                float(stats["usec_per_call"]) / 1000.0, 3
            )
        if stats:
            commandstats[command] = stats
    if commandstats:
        result["commandstats"] = commandstats
    return result


def _add_interval_commandstats(event_bus: Any, server: dict[str, Any]) -> None:
    """Calculate Redis server execution averages over the latest health interval."""
    commandstats = server.get("commandstats")
    if not isinstance(commandstats, dict) or not commandstats:
        return
    previous = getattr(event_bus, "_contention_commandstats_previous", {})
    current: dict[str, dict[str, int]] = {}
    for command, stats in commandstats.items():
        if not isinstance(stats, dict):
            continue
        try:
            calls = int(stats.get("calls", 0))
            usec = int(stats.get("usec", 0))
        except (TypeError, ValueError):
            continue
        prior = previous.get(command)
        if prior and calls >= prior.get("calls", 0) and usec >= prior.get("usec", 0):
            delta_calls = calls - prior.get("calls", 0)
            delta_usec = usec - prior.get("usec", 0)
            if delta_calls > 0:
                stats["interval_calls"] = delta_calls
                stats["interval_server_execution_total_ms"] = round(
                    delta_usec / 1000.0, 3
                )
                stats["interval_average_server_execution_ms"] = round(
                    delta_usec / delta_calls / 1000.0, 3
                )
        current[command] = {"calls": calls, "usec": usec}
    event_bus._contention_commandstats_previous = current


def _redis_pool_snapshot(redis: Any) -> dict[str, Any]:
    """Expose bounded, non-secret Redis pool occupancy diagnostics."""
    pool = getattr(redis, "connection_pool", None)
    if pool is None:
        return {}
    available = getattr(pool, "_available_connections", ())
    in_use = getattr(pool, "_in_use_connections", ())
    return {
        "pool_type": type(pool).__name__,
        "blocking": "Blocking" in type(pool).__name__,
        "max_connections": getattr(pool, "max_connections", None),
        "created_connections": getattr(pool, "_created_connections", None),
        "available_connections": len(available or ()),
        "in_use_connections": len(in_use or ()),
    }


def _install_redis_pool_telemetry(event_bus: Any) -> None:
    """Measure connection acquisition separately from Redis command execution."""
    redis = getattr(event_bus, "_redis", None)
    pool = getattr(redis, "connection_pool", None)
    if pool is None or not callable(getattr(pool, "get_connection", None)):
        return

    existing = getattr(pool, "_aitos_contention_stats", None)
    if existing is not None:
        event_bus._contention_pool_acquire = existing
        return

    stats = _bucket()
    stats["errors"] = 0
    stats["pool_exhaustion_errors"] = 0
    original_get_connection = pool.get_connection

    @wraps(original_get_connection)
    async def measured_get_connection(*args: Any, **kwargs: Any):
        started = time.perf_counter()
        try:
            return await original_get_connection(*args, **kwargs)
        except Exception as exc:
            stats["errors"] += 1
            message = str(exc).lower()
            if "too many connections" in message or "max_connections" in message:
                stats["pool_exhaustion_errors"] += 1
            raise
        finally:
            _record(stats, (time.perf_counter() - started) * 1000.0)

    try:
        pool.get_connection = measured_get_connection
        pool._aitos_contention_stats = stats
        event_bus._contention_pool_acquire = stats
    except Exception as exc:
        _logger().warning(
            "Redis pool acquisition telemetry could not be installed",
            extra={
                "aitos_extra": {
                    "error_type": type(exc).__name__,
                    "pool_type": type(pool).__name__,
                }
            },
        )


def _install_eventbus(cls: type[Any]) -> None:
    if getattr(cls, "_contention_telemetry_installed", False):
        return
    cls._contention_telemetry_installed = True
    original_init = cls.__init__
    original_initialize = cls.initialize
    original_shutdown = cls.shutdown
    original_health = cls.health_check

    @wraps(original_init)
    def init(self: Any, *args: Any, **kwargs: Any) -> None:
        original_init(self, *args, **kwargs)
        self._contention_loop = _bucket()
        self._contention_last = None
        self._contention_server = {}
        self._contention_commandstats_previous = {}
        self._contention_server_recent = deque(maxlen=20)
        self._contention_pool_acquire = _bucket()
        self._contention_watchdog_task = None

    @wraps(original_initialize)
    async def initialize(self: Any, *args: Any, **kwargs: Any):
        result = await original_initialize(self, *args, **kwargs)
        _install_redis_pool_telemetry(self)
        _start_watchdog(self)
        return result

    @wraps(original_health)
    async def health(self: Any, *args: Any, **kwargs: Any):
        status = await original_health(self, *args, **kwargs)
        details = dict(status.details)
        redis = getattr(self, "_redis", None)
        server: dict[str, Any] = {}
        if (
            redis is not None
            and getattr(status.status, "value", status.status) == "healthy"
        ):
            try:
                server = await _read_redis_server_info(redis)
            except Exception as exc:
                server["error"] = f"{type(exc).__name__}: {exc}"
        elif redis is not None:
            # Preserve the last successful server-side sample without adding
            # more Redis round-trips when the primary ping is unhealthy.
            server = dict(getattr(self, "_contention_server", {}) or {})
            server["probe_skipped"] = "event_bus_health_unhealthy"
        _add_interval_commandstats(self, server)
        self._contention_server = server
        self._contention_server_recent.append(
            {"at_ms": round(time.time() * 1000, 3), **server}
        )
        details["runtime_contention"] = {
            "event_loop": _format(self._contention_loop),
            "event_loop_last": self._contention_last,
            "redis_server": server,
            "redis_server_recent": list(self._contention_server_recent),
            "redis_pool": _redis_pool_snapshot(redis),
            "redis_pool_acquire": _format(self._contention_pool_acquire),
            "cgroup_cpu": _cgroup_cpu(),
            "cgroup_memory": _cgroup_memory(),
            "stall_trace_timeout_seconds": _stall_trace_timeout_seconds(),
        }
        return replace(status, details=details)

    @wraps(original_shutdown)
    async def shutdown(self: Any, *args: Any, **kwargs: Any):
        task = getattr(self, "_contention_watchdog_task", None)
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self._contention_watchdog_task = None
        return await original_shutdown(self, *args, **kwargs)

    cls.__init__ = init
    cls.shutdown = shutdown
    cls.initialize = initialize
    cls.health_check = health


def _install_repository() -> None:
    try:
        from aitos.data.repository import MarketDataRepository
    except Exception:
        return
    cls = MarketDataRepository
    if getattr(cls, "_contention_batch_telemetry_installed", False):
        return
    cls._contention_batch_telemetry_installed = True
    original_init = cls.__init__
    original_health = cls.health_check

    @wraps(original_init)
    def init(self: Any, *args: Any, **kwargs: Any) -> None:
        original_init(self, *args, **kwargs)
        self._contention_batch_stats = {}

    def wrap(name: str, original: Any):
        @wraps(original)
        async def wrapped(self: Any, *args: Any, **kwargs: Any):
            started = time.perf_counter()
            count = (
                len(args[0]) if args and isinstance(args[0], (list, tuple)) else None
            )
            try:
                return await original(self, *args, **kwargs)
            finally:
                elapsed = (time.perf_counter() - started) * 1000
                bucket = self._contention_batch_stats.setdefault(name, _bucket())
                _record(bucket, elapsed)
                if count is not None:
                    bucket["rows"] = bucket.get("rows", 0) + count
                if elapsed >= 100:
                    _logger().warning(
                        "clickhouse batch write latency",
                        extra={
                            "aitos_extra": {
                                "operation": name,
                                "latency_ms": round(elapsed, 3),
                                "rows": count,
                                "cgroup_cpu": _cgroup_cpu(),
                            }
                        },
                    )

        return wrapped

    @wraps(original_health)
    async def health(self: Any, *args: Any, **kwargs: Any):
        status = await original_health(self, *args, **kwargs)
        details = dict(status.details)
        details.setdefault("runtime_contention", {})["clickhouse_batches"] = {
            name: _format(stats)
            for name, stats in getattr(self, "_contention_batch_stats", {}).items()
        }
        return replace(status, details=details)

    cls.__init__ = init
    cls.health_check = health
    for name in ("save_trade_ticks", "save_order_book_snapshots"):
        original = getattr(cls, name, None)
        if original is not None:
            setattr(cls, name, wrap(name, original))


__all__ = ["install"]
