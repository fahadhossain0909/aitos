"""Concurrent ClickHouse insert benchmark with time-aligned resource samples.

Runs client-bulk and durable async inserts at the same time against isolated
temporary MergeTree tables. Samples ClickHouse server metrics during the shared
load window so insert latency can be compared with merges, background pools,
memory and asynchronous insert pressure. The optional /proc snapshot describes
the benchmark client host, not necessarily the ClickHouse server.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

from scripts.benchmark_clickhouse_insert_modes import (
    _client_config,
    _new_client,
    _percentile,
    _run_mode,
)


def _read_client_host_resources() -> dict[str, Any]:
    """Best-effort Linux client-host snapshot; never mislabel it as server data."""
    result: dict[str, Any] = {}
    try:
        with open("/proc/loadavg", encoding="utf-8") as handle:
            result["client_loadavg"] = handle.read().strip().split()[:3]
    except OSError:
        pass
    try:
        memory: dict[str, int] = {}
        with open("/proc/meminfo", encoding="utf-8") as handle:
            for line in handle:
                key, _, raw = line.partition(":")
                if key in {"MemTotal", "MemAvailable", "SwapTotal", "SwapFree"}:
                    memory[key] = int(raw.strip().split()[0]) * 1024
        result["client_memory_bytes"] = memory
    except (OSError, ValueError, IndexError):
        pass
    return result


def _sample_server_resources(
    config: dict[str, Any],
    stop: threading.Event,
    samples: list[dict[str, Any]],
    interval: float,
    workload_started: float,
) -> None:
    """Collect server-side metrics on an independent connection during inserts."""
    client = None
    try:
        client = _new_client(config)
        while not stop.is_set():
            sampled_monotonic = time.monotonic()
            sample: dict[str, Any] = {
                "sampled_at": datetime.now(timezone.utc).isoformat(),
                "elapsed_seconds": round(
                    max(0.0, sampled_monotonic - workload_started), 3
                ),
                "client_host": _read_client_host_resources(),
            }
            try:
                rows = client.query(
                    "SELECT metric, value FROM system.metrics "
                    "WHERE metric ILIKE '%Merge%' OR metric ILIKE '%Insert%' "
                    "OR metric ILIKE '%Background%' OR metric ILIKE '%Memory%' "
                    "OR metric ILIKE '%Part%' OR metric ILIKE '%CPU%' "
                    "OR metric ILIKE '%IO%' ORDER BY metric"
                ).result_rows
                sample["server_system_metrics"] = {
                    str(name): value for name, value in rows
                }
            except Exception as exc:
                sample["server_metrics_error"] = str(exc)[:240]
            try:
                rows = client.query(
                    "SELECT event, value FROM system.events "
                    "WHERE event ILIKE '%Merge%' OR event ILIKE '%Insert%' "
                    "OR event ILIKE '%Disk%' OR event ILIKE '%Memory%' "
                    "OR event ILIKE '%CPU%' OR event ILIKE '%TimeMicroseconds%' "
                    "OR event ILIKE '%ReadBytes%' OR event ILIKE '%WriteBytes%' "
                    "ORDER BY event"
                ).result_rows
                sample["server_system_events_cumulative"] = {
                    str(name): value for name, value in rows
                }
            except Exception as exc:
                sample["server_events_error"] = str(exc)[:240]
            try:
                rows = client.query(
                    "SELECT database, table, elapsed, progress, num_parts, "
                    "rows_read, rows_written, bytes_read_uncompressed, "
                    "bytes_written_uncompressed, memory_usage "
                    "FROM system.merges WHERE database = currentDatabase()"
                ).result_rows
                sample["server_active_merges"] = [
                    {
                        "database": row[0],
                        "table": row[1],
                        "elapsed_seconds": row[2],
                        "progress": row[3],
                        "parts": row[4],
                        "rows_read": row[5],
                        "rows_written": row[6],
                        "bytes_read_uncompressed": row[7],
                        "bytes_written_uncompressed": row[8],
                        "memory_bytes": row[9],
                    }
                    for row in rows
                ]
            except Exception as exc:
                sample["server_merges_error"] = str(exc)[:240]
            try:
                rows = client.query(
                    "SELECT name, path, total_space, free_space, unreserved_space "
                    "FROM system.disks ORDER BY name"
                ).result_rows
                sample["server_disks"] = [
                    {
                        "name": row[0],
                        "path": row[1],
                        "total_bytes": row[2],
                        "free_bytes": row[3],
                        "unreserved_bytes": row[4],
                    }
                    for row in rows
                ]
            except Exception as exc:
                sample["server_disks_error"] = str(exc)[:240]
            samples.append(sample)
            remaining = max(0.0, interval - (time.monotonic() - sampled_monotonic))
            stop.wait(remaining)
    except Exception as exc:
        samples.append(
            {
                "sampled_at": datetime.now(timezone.utc).isoformat(),
                "elapsed_seconds": round(
                    max(0.0, time.monotonic() - workload_started), 3
                ),
                "sampler_error": str(exc)[:300],
            }
        )
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


def _add_counter_deltas(samples: list[dict[str, Any]]) -> None:
    """Attach per-sample rates to cumulative ClickHouse system.events counters."""
    previous: dict[str, tuple[float, float]] = {}
    for sample in samples:
        elapsed = float(sample.get("elapsed_seconds", 0.0))
        counters = sample.get("server_system_events_cumulative", {})
        if not isinstance(counters, dict):
            continue
        deltas: dict[str, dict[str, float]] = {}
        for name, raw_value in counters.items():
            try:
                value = float(raw_value)
            except (TypeError, ValueError):
                continue
            prior = previous.get(name)
            if prior is not None:
                prior_elapsed, prior_value = prior
                elapsed_delta = elapsed - prior_elapsed
                if elapsed_delta > 0 and value >= prior_value:
                    delta = value - prior_value
                    deltas[name] = {
                        "delta": round(delta, 3),
                        "per_second": round(delta / elapsed_delta, 3),
                    }
            previous[name] = (elapsed, value)
        if deltas:
            sample["server_system_events_delta"] = deltas
            user_cpu = deltas.get("UserTimeMicroseconds", {}).get("per_second")
            system_cpu = deltas.get("SystemTimeMicroseconds", {}).get("per_second")
            if user_cpu is not None and system_cpu is not None:
                sample["server_cpu_cores_used"] = round(
                    (user_cpu + system_cpu) / 1_000_000.0, 4
                )
            disk_io = {}
            for event, key in (
                ("DiskReadBytes", "read_bytes_per_second"),
                ("DiskWriteBytes", "write_bytes_per_second"),
                ("DiskReadElapsedMicroseconds", "read_elapsed_us_per_second"),
                ("DiskWriteElapsedMicroseconds", "write_elapsed_us_per_second"),
                ("OSReadBytes", "os_read_bytes_per_second"),
                ("OSWriteBytes", "os_write_bytes_per_second"),
                (
                    "ReadBufferFromFileDescriptorReadBytes",
                    "file_read_bytes_per_second",
                ),
                (
                    "WriteBufferFromFileDescriptorWriteBytes",
                    "file_write_bytes_per_second",
                ),
            ):
                rate = deltas.get(event, {}).get("per_second")
                if rate is not None:
                    disk_io[key] = rate
            if disk_io:
                sample["server_disk_io_rates"] = disk_io


def _run_concurrent(
    config: dict[str, Any],
    bulk_table: str,
    async_table: str,
    *,
    rounds: int,
    batch_size: int,
    workers: int,
    timeout: float,
) -> dict[str, Any]:
    """Run both insert modes concurrently, not as isolated sequential trials."""
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="ch-mode") as executor:
        bulk_future = executor.submit(
            _run_mode,
            config,
            bulk_table,
            rounds=rounds,
            batch_size=batch_size,
            workers=workers,
            async_insert=False,
            timeout=timeout,
        )
        async_future = executor.submit(
            _run_mode,
            config,
            async_table,
            rounds=rounds,
            batch_size=batch_size,
            workers=workers,
            async_insert=True,
            timeout=timeout,
        )
        return {
            "client_bulk_insert": bulk_future.result(),
            "durable_async_insert": async_future.result(),
        }



def _distribution(values: list[float]) -> dict[str, Any]:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        return {"samples": 0}
    return {
        "samples": len(ordered),
        "min": round(ordered[0], 3),
        "p50": round(_percentile(ordered, 0.50), 3),
        "p95": round(_percentile(ordered, 0.95), 3),
        "p99": round(_percentile(ordered, 0.99), 3),
        "max": round(ordered[-1], 3),
        "mean": round(statistics.fmean(ordered), 3),
    }


def _resource_summary(samples: list[dict[str, Any]]) -> dict[str, Any]:
    series: dict[str, list[float]] = {
        "server_cpu_cores_used": [],
        "server_os_read_bytes_per_second": [],
        "server_os_write_bytes_per_second": [],
        "server_file_read_bytes_per_second": [],
        "server_file_write_bytes_per_second": [],
        "server_read_elapsed_us_per_second": [],
        "server_write_elapsed_us_per_second": [],
        "server_memory_tracking_bytes": [],
        "server_async_insert_queue_size": [],
        "server_pending_async_insert": [],
        "server_active_merge_count": [],
        "server_parts_active": [],
        "server_disk_free_bytes": [],
        "client_loadavg_1m": [],
        "client_memory_available_bytes": [],
    }
    for sample in samples:
        if sample.get("server_cpu_cores_used") is not None:
            series["server_cpu_cores_used"].append(
                float(sample["server_cpu_cores_used"])
            )
        rates = sample.get("server_disk_io_rates", {})
        for source, target in (
            ("os_read_bytes_per_second", "server_os_read_bytes_per_second"),
            ("os_write_bytes_per_second", "server_os_write_bytes_per_second"),
            ("file_read_bytes_per_second", "server_file_read_bytes_per_second"),
            ("file_write_bytes_per_second", "server_file_write_bytes_per_second"),
            ("read_elapsed_us_per_second", "server_read_elapsed_us_per_second"),
            ("write_elapsed_us_per_second", "server_write_elapsed_us_per_second"),
        ):
            if rates.get(source) is not None:
                series[target].append(float(rates[source]))
        metrics = sample.get("server_system_metrics", {})
        for source, target in (
            ("MemoryTracking", "server_memory_tracking_bytes"),
            ("AsynchronousInsertQueueSize", "server_async_insert_queue_size"),
            ("PendingAsyncInsert", "server_pending_async_insert"),
            ("PartsActive", "server_parts_active"),
        ):
            if metrics.get(source) is not None:
                series[target].append(float(metrics[source]))
        series["server_active_merge_count"].append(
            float(len(sample.get("server_active_merges", ())))
        )
        disks = sample.get("server_disks", ())
        if disks:
            series["server_disk_free_bytes"].append(
                float(min(disk["free_bytes"] for disk in disks))
            )
        client = sample.get("client_host", {})
        loadavg = client.get("client_loadavg", ())
        if loadavg:
            try:
                series["client_loadavg_1m"].append(float(loadavg[0]))
            except (TypeError, ValueError):
                pass
        memory = client.get("client_memory_bytes", {})
        if memory.get("MemAvailable") is not None:
            series["client_memory_available_bytes"].append(
                float(memory["MemAvailable"])
            )
    return {
        name: _distribution(values)
        for name, values in series.items()
        if values
    }


def _compact_resource_sample(sample: dict[str, Any]) -> dict[str, Any]:
    metrics = sample.get("server_system_metrics", {})
    disks = sample.get("server_disks", ())
    client = sample.get("client_host", {})
    loadavg = client.get("client_loadavg", ())
    memory = client.get("client_memory_bytes", {})
    compact = {
        "elapsed_seconds": sample.get("elapsed_seconds"),
        "server_cpu_cores_used": sample.get("server_cpu_cores_used"),
        "server_disk_io_rates": sample.get("server_disk_io_rates", {}),
        "server_memory_tracking_bytes": metrics.get("MemoryTracking"),
        "server_async_insert_queue_size": metrics.get(
            "AsynchronousInsertQueueSize"
        ),
        "server_pending_async_insert": metrics.get("PendingAsyncInsert"),
        "server_active_merge_count": len(sample.get("server_active_merges", ())),
        "server_parts_active": metrics.get("PartsActive"),
        "server_disk_free_bytes": (
            min(disk["free_bytes"] for disk in disks) if disks else None
        ),
        "client_loadavg_1m": loadavg[0] if loadavg else None,
        "client_memory_available_bytes": memory.get("MemAvailable"),
    }
    return {
        key: value
        for key, value in compact.items()
        if value is not None and value != {}
    }


def _reported_resource_samples(
    samples: list[dict[str, Any]], *, max_points: int = 24
) -> list[dict[str, Any]]:
    if len(samples) <= max_points:
        selected = samples
    else:
        stride = max(1, math.ceil((len(samples) - 1) / (max_points - 1)))
        selected = samples[::stride]
        if selected[-1] is not samples[-1]:
            selected.append(samples[-1])
    return [_compact_resource_sample(sample) for sample in selected]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-ddl", action="store_true")
    parser.add_argument("--secure", action="store_true")
    parser.add_argument("--rows", type=int, default=50000)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--workers-per-mode", type=int, default=2)
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--sample-interval", type=float, default=1.0)
    parser.add_argument(
        "--include-raw-samples",
        action="store_true",
        help="include every unfiltered resource sample in the JSON report",
    )
    args = parser.parse_args()

    if not args.allow_ddl:
        parser.error("refusing to create benchmark tables without --allow-ddl")
    if min(args.rows, args.batch_size, args.workers_per_mode, args.rounds) < 1:
        parser.error("rows, batch-size, workers-per-mode and rounds must be positive")
    if args.sample_interval <= 0:
        parser.error("--sample-interval must be positive")
    if args.batch_size * args.rounds < args.rows:
        parser.error("--batch-size * --rounds must cover at least --rows")

    config = _client_config(args)
    client = _new_client(config)
    suffix = uuid.uuid4().hex[:12]
    bulk_table = f"aitos_latency_concurrent_bulk_{suffix}"
    async_table = f"aitos_latency_concurrent_async_{suffix}"
    create_sql = """
        CREATE TABLE {table}
        (
            sequence_id UInt64,
            symbol LowCardinality(String),
            event_time DateTime64(3, 'UTC'),
            price Float64,
            quantity Float64,
            payload String
        )
        ENGINE = MergeTree
        ORDER BY (symbol, event_time, sequence_id)
    """
    tables = [bulk_table, async_table]
    stop = threading.Event()
    samples: list[dict[str, Any]] = []
    workload_started = time.monotonic()
    sampler = threading.Thread(
        target=_sample_server_resources,
        args=(config, stop, samples, args.sample_interval, workload_started),
        name="clickhouse-resource-sampler",
        daemon=True,
    )
    try:
        for table in tables:
            client.command(create_sql.format(table=table))
        rounds = max(args.rounds, (args.rows + args.batch_size - 1) // args.batch_size)
        workload_started = time.monotonic()
        sampler.start()
        results = _run_concurrent(
            config,
            bulk_table,
            async_table,
            rounds=rounds,
            batch_size=args.batch_size,
            workers=args.workers_per_mode,
            timeout=args.timeout,
        )
        elapsed = time.monotonic() - workload_started
        stop.set()
        sampler.join(timeout=max(5.0, args.sample_interval * 2))
        _add_counter_deltas(samples)
        expected = rounds * args.batch_size
        verified = {
            "client_bulk_insert": int(
                client.query(f"SELECT count() FROM {bulk_table}").result_rows[0][0]
            ),
            "durable_async_insert": int(
                client.query(f"SELECT count() FROM {async_table}").result_rows[0][0]
            ),
        }
        report = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "server_version": client.server_version,
            "database": config["database"],
            "workload": {
                "mode": "concurrent_bulk_and_durable_async",
                "workers_per_mode": args.workers_per_mode,
                "total_insert_workers": args.workers_per_mode * 2,
                "batch_size": args.batch_size,
                "rounds_per_mode": rounds,
                "expected_rows_per_mode": expected,
                "elapsed_seconds": round(elapsed, 4),
            },
            "verified_rows": verified,
            "results": results,
            "resource_sampling": {
                "interval_seconds": args.sample_interval,
                "sample_count": len(samples),
                "reported_sample_count": (
                    len(samples)
                    if args.include_raw_samples
                    else len(_reported_resource_samples(samples))
                ),
                "summary": _resource_summary(samples),
                "samples": (
                    samples
                    if args.include_raw_samples
                    else _reported_resource_samples(samples)
                ),
                "raw_samples_included": args.include_raw_samples,
                "correlation_note": (
                    "Samples share the concurrent workload time window. "
                    "system.metrics are ClickHouse-server gauges; system.events "
                    "include cumulative counters with per-sample rates; system.merges "
                    "and system.disks are server snapshots; /proc data is benchmark-client-host "
                    "context and must not be interpreted as server CPU or memory."
                ),
            },
            "durability": {
                "async_insert": 1,
                "wait_for_async_insert": 1,
                "busy_timeout_ms": 100,
            },
        }
        print(json.dumps(report, indent=2, sort_keys=True, default=str))
        if any(count != expected for count in verified.values()):
            raise RuntimeError(
                "row-count verification failed; concurrent benchmark is invalid"
            )
    finally:
        stop.set()
        if sampler.is_alive():
            sampler.join(timeout=5)
        for table in tables:
            try:
                client.command(f"DROP TABLE IF EXISTS {table}")
            except Exception:
                pass
        client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
