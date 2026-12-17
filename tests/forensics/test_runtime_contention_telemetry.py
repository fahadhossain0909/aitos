"""Percentile and bounded Redis diagnostics tests for runtime contention telemetry."""

import asyncio
from types import SimpleNamespace

import pytest

from aitos.forensics import runtime_contention_telemetry as telemetry
from aitos.forensics.runtime_contention_telemetry import (
    _add_interval_commandstats,
    _bucket,
    _format,
    _install_redis_pool_telemetry,
    _read_redis_server_info,
    _record,
    _redis_pool_snapshot,
    _stall_trace_timeout_seconds,
    _watchdog,
)


def test_runtime_contention_reports_recent_percentiles_without_samples_payload():
    bucket = _bucket()
    for sample in range(1, 101):
        _record(bucket, float(sample))

    result = _format(bucket)

    assert result["p50_ms"] == 51.0
    assert result["p95_ms"] == 96.0
    assert result["p99_ms"] == 100.0
    assert result["percentile_sample_count"] == 100
    assert "samples_ms" not in result


def test_runtime_contention_empty_percentiles_are_explicit():
    result = _format(_bucket())

    assert result["p95_ms"] is None
    assert result["p99_ms"] is None
    assert result["percentile_sample_count"] == 0


@pytest.mark.asyncio
async def test_redis_server_diagnostics_use_one_bounded_info_call():
    class FakeRedis:
        def __init__(self):
            self.calls = 0

        async def info(self):
            self.calls += 1
            return {
                "redis_version": "7.2.17",
                "instantaneous_ops_per_sec": 123,
                "connected_clients": 9,
                "cmdstat_xadd": {
                    "calls": 10,
                    "usec": 500,
                    "usec_per_call": 50,
                    "rejected_calls": 0,
                },
                "cmdstat_xreadgroup": {
                    "calls": 4,
                    "usec": 1000,
                    "usec_per_call": 250,
                },
            }

    redis = FakeRedis()
    result = await _read_redis_server_info(redis, timeout_seconds=0.1)

    assert redis.calls == 1
    assert result == {
        "redis_version": "7.2.17",
        "instantaneous_ops_per_sec": 123,
        "connected_clients": 9,
        "commandstats": {
            "xadd": {
                "calls": 10,
                "usec": 500,
                "usec_per_call": 50,
                "rejected_calls": 0,
                "average_server_execution_ms": 0.05,
            },
            "xreadgroup": {
                "calls": 4,
                "usec": 1000,
                "usec_per_call": 250,
                "average_server_execution_ms": 0.25,
            },
        },
    }


@pytest.mark.asyncio
async def test_redis_server_diagnostics_timeout_is_bounded():
    class SlowRedis:
        async def info(self):
            await asyncio.sleep(0.05)
            return {}

    with pytest.raises(asyncio.TimeoutError):
        await _read_redis_server_info(SlowRedis(), timeout_seconds=0.001)


def test_redis_commandstats_reports_interval_server_execution_time():
    class FakeEventBus:
        _contention_commandstats_previous = {"xadd": {"calls": 100, "usec": 5000}}

    event_bus = FakeEventBus()
    server = {
        "commandstats": {
            "xadd": {
                "calls": 120,
                "usec": 6500,
                "usec_per_call": 54.16,
            }
        }
    }

    _add_interval_commandstats(event_bus, server)

    stats = server["commandstats"]["xadd"]
    assert stats["interval_calls"] == 20
    assert stats["interval_server_execution_total_ms"] == 1.5
    assert stats["interval_average_server_execution_ms"] == 0.075


@pytest.mark.asyncio
async def test_redis_pool_acquisition_latency_and_occupancy_are_measured():
    class FakePool:
        max_connections = 4
        _created_connections = 3
        _available_connections = [object(), object()]
        _in_use_connections = {object()}

        async def get_connection(self, command_name=None, *keys, **options):
            await asyncio.sleep(0.005)
            return object()

    class FakeRedis:
        def __init__(self, pool):
            self.connection_pool = pool

    class FakeEventBus:
        def __init__(self, redis):
            self._redis = redis

    pool = FakePool()
    event_bus = FakeEventBus(FakeRedis(pool))
    _install_redis_pool_telemetry(event_bus)

    connection = await pool.get_connection("PING")

    assert connection is not None
    stats = event_bus._contention_pool_acquire
    assert stats["count"] == 1
    assert stats["max_ms"] >= 1.0
    assert stats["errors"] == 0
    assert _redis_pool_snapshot(event_bus._redis) == {
        "pool_type": "FakePool",
        "blocking": False,
        "max_connections": 4,
        "created_connections": 3,
        "available_connections": 2,
        "in_use_connections": 1,
    }


@pytest.mark.asyncio
async def test_redis_pool_exhaustion_is_counted_and_exception_is_preserved():
    class ExhaustedPool:
        max_connections = 1
        _available_connections = []
        _in_use_connections = {object()}

        async def get_connection(self, command_name=None, *keys, **options):
            raise ConnectionError("Too many connections")

    class FakeRedis:
        def __init__(self, pool):
            self.connection_pool = pool

    class FakeEventBus:
        def __init__(self, redis):
            self._redis = redis

    pool = ExhaustedPool()
    event_bus = FakeEventBus(FakeRedis(pool))
    _install_redis_pool_telemetry(event_bus)

    with pytest.raises(ConnectionError, match="Too many connections"):
        await pool.get_connection("XADD")

    stats = event_bus._contention_pool_acquire
    assert stats["errors"] == 1
    assert stats["pool_exhaustion_errors"] == 1
    assert stats["count"] == 1


def test_redis_pool_telemetry_installation_is_idempotent():
    class FakePool:
        max_connections = 2

        async def get_connection(self, command_name=None, *keys, **options):
            return object()

    class FakeRedis:
        def __init__(self, pool):
            self.connection_pool = pool

    class FakeEventBus:
        def __init__(self, redis):
            self._redis = redis

    pool = FakePool()
    event_bus = FakeEventBus(FakeRedis(pool))

    _install_redis_pool_telemetry(event_bus)
    installed_method = pool.get_connection
    _install_redis_pool_telemetry(event_bus)

    assert pool.get_connection is installed_method


def test_stall_trace_is_opt_in_and_rejects_invalid_configuration(monkeypatch):
    monkeypatch.delenv("AITOS_EVENT_LOOP_STALL_TRACE_SECONDS", raising=False)
    assert _stall_trace_timeout_seconds() == 0.0

    monkeypatch.setenv("AITOS_EVENT_LOOP_STALL_TRACE_SECONDS", "5")
    assert _stall_trace_timeout_seconds() == 5.0

    monkeypatch.setenv("AITOS_EVENT_LOOP_STALL_TRACE_SECONDS", "invalid")
    assert _stall_trace_timeout_seconds() == 0.0


@pytest.mark.asyncio
async def test_process_global_stall_trace_timer_has_single_watchdog_owner(monkeypatch):
    class FakeFaultHandler:
        def __init__(self):
            self.active = 0
            self.max_active = 0

        def dump_traceback_later(self, timeout, repeat=False):
            assert timeout == 5.0
            assert repeat is False
            self.active += 1
            self.max_active = max(self.max_active, self.active)

        def cancel_dump_traceback_later(self):
            self.active -= 1

    fake = FakeFaultHandler()
    monkeypatch.setattr(telemetry, "faulthandler", fake)
    monkeypatch.setattr(telemetry, "_stall_trace_timeout_seconds", lambda: 5.0)
    buses = [SimpleNamespace() for _ in range(3)]

    tasks = [asyncio.create_task(_watchdog(bus)) for bus in buses]
    await asyncio.sleep(0.05)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    assert fake.max_active == 1
    assert fake.active == 0
