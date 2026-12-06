"""Percentile and bounded Redis diagnostics tests for runtime contention telemetry."""

import asyncio

import pytest

from aitos.forensics.runtime_contention_telemetry import (
    _bucket,
    _format,
    _add_interval_commandstats,
    _read_redis_server_info,
    _record,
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
        _contention_commandstats_previous = {
            "xadd": {"calls": 100, "usec": 5000}
        }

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
