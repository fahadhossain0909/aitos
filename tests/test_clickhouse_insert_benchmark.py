from datetime import datetime
from threading import Barrier

from scripts import benchmark_clickhouse_concurrent_load as concurrent_benchmark
from scripts.benchmark_clickhouse_insert_modes import (
    _batch_ranges,
    _insert_worker,
    _make_batch,
    _parse_int_list,
    _percentile,
    _server_async_flush_summary,
    _summary,
)


def test_percentile_interpolates_between_observations():
    assert _percentile([10.0, 20.0, 30.0, 40.0], 0.5) == 25.0
    assert _percentile([], 0.95) == 0.0


def test_latency_summary_reports_tail_and_sample_count():
    result = _summary([1.0, 2.0, 3.0, 100.0])
    assert result["samples"] == 4
    assert result["p50_ms"] == 2.5
    assert result["max_ms"] == 100.0
    assert result["p99_ms"] > result["p50_ms"]


def test_benchmark_batches_have_unique_ids_and_valid_market_payloads():
    rows = _make_batch(100, 3)
    assert [row[0] for row in rows] == [100, 101, 102]
    assert [row[1] for row in rows] == ["BTCUSDT", "LTCUSDT", "BTCUSDT"]
    assert [row[2] for row in rows] == ["depth", "trade", "trade"]
    assert all(isinstance(row[3], datetime) for row in rows)
    assert all(row[3].tzinfo is None for row in rows)
    assert all(row[4] > 0 and row[5] > 0 for row in rows)
    assert '"sequence":100' in rows[0][6]
    assert '"event_type":"depth"' in rows[0][6]


def test_benchmark_batch_is_deterministic_except_for_timestamp():
    first = _make_batch(7, 2)
    second = _make_batch(7, 2)
    assert [row[:3] + row[4:] for row in first] == [row[:3] + row[4:] for row in second]


def test_concurrent_benchmark_runs_both_insert_modes_at_the_same_time(monkeypatch):
    rendezvous = Barrier(2, timeout=2)
    calls = []

    def fake_run_mode(config, table, **kwargs):
        rendezvous.wait()
        calls.append((table, kwargs["async_insert"]))
        return {
            "mode": (
                "durable_async_insert"
                if kwargs["async_insert"]
                else "client_bulk_insert"
            )
        }

    monkeypatch.setattr(concurrent_benchmark, "_run_mode", fake_run_mode)
    result = concurrent_benchmark._run_concurrent(
        {},
        "bulk_table",
        "async_table",
        rounds=2,
        batch_size=10,
        workers=1,
        timeout=1.0,
    )

    assert set(calls) == {("bulk_table", False), ("async_table", True)}
    assert set(result) == {"client_bulk_insert", "durable_async_insert"}


def test_client_host_resource_snapshot_is_explicitly_optional():
    snapshot = concurrent_benchmark._read_client_host_resources()
    assert isinstance(snapshot, dict)
    assert all(key.startswith("client_") for key in snapshot)


def test_resource_counter_deltas_are_calculated_per_elapsed_second():
    samples = [
        {
            "elapsed_seconds": 1.0,
            "server_system_events_cumulative": {
                "DiskReadBytes": 100,
                "DiskWriteBytes": 200,
                "UserTimeMicroseconds": 10000,
                "SystemTimeMicroseconds": 5000,
                "OSReadBytes": 1000,
                "OSWriteBytes": 2000,
                "ReadBufferFromFileDescriptorReadBytes": 3000,
                "WriteBufferFromFileDescriptorWriteBytes": 4000,
            },
        },
        {
            "elapsed_seconds": 3.0,
            "server_system_events_cumulative": {
                "DiskReadBytes": 500,
                "DiskWriteBytes": 600,
                "UserTimeMicroseconds": 30000,
                "SystemTimeMicroseconds": 15000,
                "OSReadBytes": 3000,
                "OSWriteBytes": 6000,
                "ReadBufferFromFileDescriptorReadBytes": 9000,
                "WriteBufferFromFileDescriptorWriteBytes": 12000,
            },
        },
        {
            "elapsed_seconds": 5.0,
            "server_system_events_cumulative": {
                "DiskReadBytes": 900,
                "DiskWriteBytes": 1000,
                "UserTimeMicroseconds": 50000,
                "SystemTimeMicroseconds": 25000,
                "OSReadBytes": 5000,
                "OSWriteBytes": 10000,
                "ReadBufferFromFileDescriptorReadBytes": 15000,
                "WriteBufferFromFileDescriptorWriteBytes": 20000,
            },
        },
    ]

    concurrent_benchmark._add_counter_deltas(samples)

    assert samples[0].get("server_system_events_delta") is None
    assert samples[1]["server_system_events_delta"]["DiskReadBytes"] == {
        "delta": 400.0,
        "per_second": 200.0,
    }
    assert samples[2]["server_system_events_delta"]["DiskReadBytes"] == {
        "delta": 400.0,
        "per_second": 200.0,
    }
    assert samples[1]["server_cpu_cores_used"] == 0.015
    assert samples[1]["server_disk_io_rates"] == {
        "read_bytes_per_second": 200.0,
        "write_bytes_per_second": 200.0,
        "os_read_bytes_per_second": 1000.0,
        "os_write_bytes_per_second": 2000.0,
        "file_read_bytes_per_second": 3000.0,
        "file_write_bytes_per_second": 4000.0,
    }


def test_resource_report_summarizes_metrics_and_caps_timeline_points():
    samples = []
    for index in range(60):
        samples.append(
            {
                "elapsed_seconds": float(index),
                "server_cpu_cores_used": index / 10,
                "server_disk_io_rates": {
                    "os_write_bytes_per_second": index * 100.0,
                    "file_write_bytes_per_second": index * 200.0,
                },
                "server_system_metrics": {
                    "MemoryTracking": index * 1000,
                    "AsynchronousInsertQueueSize": index % 3,
                    "PendingAsyncInsert": index % 2,
                    "PartsActive": 10 + index,
                },
                "server_active_merges": (
                    [{"table": "benchmark"}] if index % 10 == 0 else []
                ),
                "server_disks": [{"free_bytes": 100000 - index * 100}],
                "client_host": {
                    "client_loadavg": [str(index), "0", "0"],
                    "client_memory_bytes": {"MemAvailable": 8000000 - index * 1000},
                },
            }
        )

    summary = concurrent_benchmark._resource_summary(samples)
    reported = concurrent_benchmark._reported_resource_samples(samples)

    assert len(reported) <= 24
    assert reported[0]["elapsed_seconds"] == 0.0
    assert reported[-1]["elapsed_seconds"] == 59.0
    assert summary["server_cpu_cores_used"]["max"] == 5.9
    assert summary["server_disk_free_bytes"]["min"] == 94100.0
    assert summary["server_active_merge_count"]["max"] == 1.0
    assert (
        concurrent_benchmark._compact_resource_sample(samples[-1])[
            "server_parts_active"
        ]
        == 69
    )


def test_batch_sweep_uses_exact_rows_and_partial_final_batch():
    assert _batch_ranges(1050, 500) == [(0, 500), (500, 500), (1000, 50)]


def test_batch_and_flush_window_cli_lists_are_parsed():
    assert _parse_int_list("100, 500,1000") == [100, 500, 1000]


def test_durable_async_insert_uses_selected_flush_window(monkeypatch):
    captured = {}

    class FakeClient:
        def insert(self, table, rows, *, column_names, settings):
            captured.update(
                {
                    "table": table,
                    "rows": rows,
                    "column_names": column_names,
                    "settings": settings,
                }
            )

    monkeypatch.setattr(
        "scripts.benchmark_clickhouse_insert_modes._worker_client",
        lambda _config: FakeClient(),
    )
    count, latency = _insert_worker(
        {},
        "benchmark_table",
        0,
        2,
        async_insert=True,
        flush_window_ms=250,
        log_comment="aitos-test:async",
    )

    assert count == 2
    assert latency >= 0
    assert captured["settings"] == {
        "log_comment": "aitos-test:async",
        "async_insert": 1,
        "wait_for_async_insert": 1,
        "async_insert_use_adaptive_busy_timeout": 1,
        "async_insert_busy_timeout_ms": 250,
    }


def test_async_flush_audit_correlates_source_and_flush_query_ids():
    calls = []

    class FakeClient:
        def query(self, sql, *, parameters):
            calls.append((sql, parameters))
            if len(calls) == 1:
                return type(
                    "Result",
                    (),
                    {
                        "result_rows": [
                            (3, 0, 1050, 12.5, 20.0, 3, 2, ["flush-1", "flush-2"])
                        ]
                    },
                )()
            return type(
                "Result",
                (),
                {"result_rows": [(2, 4.5, 8.0, 0)]},
            )()

    result = _server_async_flush_summary(
        FakeClient(),
        "default",
        "aitos_latency_async_test",
        "aitos_latency_benchmark:test:0:async",
    )

    assert len(calls) == 2
    assert "query_id IN" in calls[0][0]
    assert "log_comment = {log_comment:String}" in calls[0][0]
    assert "flush_query_id" in calls[1][0]
    assert calls[0][1] == {
        "database": "default",
        "table": "aitos_latency_async_test",
        "log_comment": "aitos_latency_benchmark:test:0:async",
    }
    assert result == {
        "flushes": 3,
        "failures": 0,
        "rows_flushed": 1050,
        "p95_flush_ms": 12.5,
        "max_flush_ms": 20.0,
        "correlated_source_queries": 3,
        "distinct_flush_queries": 2,
        "flush_query_ids": ["flush-1", "flush-2"],
        "flush_queries": 2,
        "p95_flush_query_ms": 4.5,
        "max_flush_query_ms": 8.0,
        "flush_query_errors": 0,
    }


def test_async_flush_audit_fails_when_no_source_query_is_correlated():
    class FakeClient:
        def query(self, _sql, *, parameters):
            return type("Result", (), {"result_rows": [(0, 0, 0, 0, 0, 0, 0, [])]})()

    import pytest

    with pytest.raises(RuntimeError, match="no correlated flushes"):
        _server_async_flush_summary(
            FakeClient(), "default", "benchmark_table", "missing-correlation"
        )


def test_async_flush_audit_rejects_missing_flush_query_ids():
    class FakeClient:
        def query(self, _sql, *, parameters):
            return type(
                "Result",
                (),
                {"result_rows": [(1, 0, 100, 1.0, 1.0, 1, 0, [])]},
            )()

    import pytest

    with pytest.raises(RuntimeError, match="no flush_query_id values"):
        _server_async_flush_summary(
            FakeClient(), "default", "benchmark_table", "benchmark-correlation"
        )


def test_async_flush_audit_rejects_missing_flush_query_log_rows():
    class FakeClient:
        def query(self, _sql, *, parameters):
            if "groupUniqArray(flush_query_id)" in _sql:
                return type(
                    "Result",
                    (),
                    {"result_rows": [(1, 0, 100, 1.0, 1.0, 1, 1, ["flush-1"])]},
                )()
            return type("Result", (), {"result_rows": [(0, 0, 0, 0)]})()

    import pytest

    with pytest.raises(RuntimeError, match="query_log has no flush-query records"):
        _server_async_flush_summary(
            FakeClient(), "default", "benchmark_table", "benchmark-correlation"
        )
