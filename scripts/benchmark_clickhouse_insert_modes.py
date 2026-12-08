#!/usr/bin/env python3
"""Sweep ClickHouse bulk/async insert modes across batch sizes and flush windows.

This is an opt-in staging/research utility. It creates uniquely named MergeTree
tables and drops them on exit. No production table is read or modified.
Require --allow-ddl to make the side effect explicit.

Example:
  CLICKHOUSE_HOST=127.0.0.1 CLICKHOUSE_PORT=8123 \
    python scripts/benchmark_clickhouse_insert_modes.py \
    --allow-ddl --rows 100000 --batch-sizes 100,500,1000 \
    --flush-windows-ms 50,100,250,500 --workers 4

The async mode uses async_insert=1 AND wait_for_async_insert=1. It therefore
measures commit-confirmed insert latency, not fire-and-forget enqueue latency.
Each worker owns its own ClickHouse client. The payload is a synthetic mixed
BTCUSDT/LTCUSDT trade/depth profile; it is not a substitute for replaying
captured exchange events. Compare runs on the same host, schema, payload,
worker count and resource limits.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from itertools import product
from typing import Any

_THREAD_CLIENT = threading.local()


def _percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = (len(ordered) - 1) * percentile
    lower = int(index)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = index - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def _summary(values: list[float]) -> dict[str, float | int]:
    return {
        "samples": len(values),
        "p50_ms": round(_percentile(values, 0.50), 3),
        "p95_ms": round(_percentile(values, 0.95), 3),
        "p99_ms": round(_percentile(values, 0.99), 3),
        "max_ms": round(max(values, default=0.0), 3),
        "mean_ms": round(statistics.fmean(values), 3) if values else 0.0,
    }


def _parse_int_list(value: str) -> list[int]:
    try:
        values = [int(part.strip()) for part in value.split(",") if part.strip()]
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected comma-separated integers") from exc
    if not values or any(item < 1 for item in values):
        raise argparse.ArgumentTypeError("all values must be positive integers")
    return values


def _batch_ranges(rows: int, batch_size: int) -> list[tuple[int, int]]:
    return [
        (start, min(batch_size, rows - start))
        for start in range(0, rows, batch_size)
    ]


def _client_config(args: argparse.Namespace) -> dict[str, Any]:
    host = os.getenv("CLICKHOUSE_HOST")
    if not host:
        raise SystemExit("CLICKHOUSE_HOST is required")
    return {
        "host": host,
        "port": int(os.getenv("CLICKHOUSE_PORT", "8443" if args.secure else "8123")),
        "username": os.getenv("CLICKHOUSE_USERNAME", "default"),
        "password": os.getenv("CLICKHOUSE_PASSWORD", ""),
        "database": os.getenv("CLICKHOUSE_DATABASE", "default"),
        "secure": args.secure,
        "connect_timeout": args.timeout,
        "send_receive_timeout": args.timeout,
    }


def _new_client(config: dict[str, Any]):
    try:
        import clickhouse_connect
    except ImportError as exc:
        raise SystemExit(
            "clickhouse-connect is required; install the project's runtime dependencies"
        ) from exc
    return clickhouse_connect.get_client(**config)


def _worker_client(config: dict[str, Any]):
    client = getattr(_THREAD_CLIENT, "client", None)
    if client is None:
        client = _new_client(config)
        _THREAD_CLIENT.client = client
    return client


def _make_batch(start: int, count: int) -> list[tuple[Any, ...]]:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for offset in range(count):
        sequence = start + offset
        symbol = "BTCUSDT" if sequence % 2 == 0 else "LTCUSDT"
        event_type = "depth" if sequence % 5 == 0 else "trade"
        base_price = 50000.0 if symbol == "BTCUSDT" else 80.0
        price = base_price + (sequence % 10000) / 100.0
        quantity = 0.001 + (sequence % 100) / 10000.0
        payload = {
            "sequence": sequence,
            "source": "synthetic-latency-benchmark",
            "event_type": event_type,
            "bids": [[price - 0.1, quantity]] if event_type == "depth" else [],
            "asks": [[price + 0.1, quantity]] if event_type == "depth" else [],
        }
        rows.append(
            (
                sequence,
                symbol,
                event_type,
                now,
                price,
                quantity,
                json.dumps(payload, separators=(",", ":")),
            )
        )
    return rows


def _insert_worker(
    config: dict[str, Any],
    table: str,
    start: int,
    count: int,
    *,
    async_insert: bool,
    flush_window_ms: int,
) -> tuple[int, float]:
    client = _worker_client(config)
    rows = _make_batch(start, count)
    settings = (
        {
            "async_insert": 1,
            "wait_for_async_insert": 1,
            "async_insert_busy_timeout_ms": flush_window_ms,
        }
        if async_insert
        else {}
    )
    started = time.perf_counter()
    client.insert(
        table,
        rows,
        column_names=[
            "sequence_id",
            "symbol",
            "event_type",
            "event_time",
            "price",
            "quantity",
            "payload",
        ],
        settings=settings,
    )
    return len(rows), (time.perf_counter() - started) * 1000.0


def _run_mode(
    config: dict[str, Any],
    table: str,
    *,
    rows: int,
    batch_size: int,
    workers: int,
    async_insert: bool,
    flush_window_ms: int,
) -> dict[str, Any]:
    latencies: list[float] = []
    inserted = 0
    batches = _batch_ranges(rows, batch_size)
    wall_started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(
                _insert_worker,
                config,
                table,
                start,
                count,
                async_insert=async_insert,
                flush_window_ms=flush_window_ms,
            )
            for start, count in batches
        ]
        for future in as_completed(futures):
            count, latency_ms = future.result()
            inserted += count
            latencies.append(latency_ms)
    wall_seconds = max(time.perf_counter() - wall_started, 1e-9)
    return {
        "mode": "durable_async_insert" if async_insert else "client_bulk_insert",
        "rows_acknowledged": inserted,
        "batch_count": len(batches),
        "latency": _summary(latencies),
        "wall_time_seconds": round(wall_seconds, 4),
        "throughput_rows_per_second": round(inserted / wall_seconds, 2),
        "flush_window_ms": flush_window_ms if async_insert else None,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-ddl", action="store_true")
    parser.add_argument("--secure", action="store_true")
    parser.add_argument("--rows", type=int, default=50000)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--batch-sizes", type=_parse_int_list)
    parser.add_argument("--flush-windows-ms", type=_parse_int_list)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()

    if not args.allow_ddl:
        parser.error("refusing to create benchmark tables without --allow-ddl")
    if min(args.rows, args.batch_size, args.workers, args.rounds) < 1:
        parser.error("rows, batch-size, workers and rounds must all be positive")
    if args.timeout <= 0:
        parser.error("timeout must be positive")

    batch_sizes = args.batch_sizes or [args.batch_size]
    flush_windows = args.flush_windows_ms or [100]
    if any(value < 1 for value in batch_sizes + flush_windows):
        parser.error("batch sizes and flush windows must be positive")

    config = _client_config(args)
    client = _new_client(config)
    suffix = uuid.uuid4().hex[:12]
    create_sql = """
        CREATE TABLE {table}
        (
            sequence_id UInt64,
            symbol LowCardinality(String),
            event_type LowCardinality(String),
            event_time DateTime64(3, 'UTC'),
            price Float64,
            quantity Float64,
            payload String
        )
        ENGINE = MergeTree
        ORDER BY (symbol, event_time, sequence_id)
    """
    results = []
    try:
        for index, (batch_size, flush_window_ms) in enumerate(
            product(batch_sizes, flush_windows)
        ):
            rows = max(args.rows, args.rounds * batch_size)
            bulk_table = f"aitos_latency_bulk_{suffix}_{index}"
            async_table = f"aitos_latency_async_{suffix}_{index}"
            tables = [bulk_table, async_table]
            try:
                for table in tables:
                    client.command(create_sql.format(table=table))
                bulk = _run_mode(
                    config,
                    bulk_table,
                    rows=rows,
                    batch_size=batch_size,
                    workers=args.workers,
                    async_insert=False,
                    flush_window_ms=flush_window_ms,
                )
                async_result = _run_mode(
                    config,
                    async_table,
                    rows=rows,
                    batch_size=batch_size,
                    workers=args.workers,
                    async_insert=True,
                    flush_window_ms=flush_window_ms,
                )
                bulk_count = int(
                    client.query(f"SELECT count() FROM {bulk_table}").result_rows[0][0]
                )
                async_count = int(
                    client.query(f"SELECT count() FROM {async_table}").result_rows[0][0]
                )
                result = {
                    "batch_size": batch_size,
                    "flush_window_ms": flush_window_ms,
                    "workers": args.workers,
                    "expected_rows_per_mode": rows,
                    "verified_rows": {
                        "client_bulk_insert": bulk_count,
                        "durable_async_insert": async_count,
                    },
                    "results": [bulk, async_result],
                }
                results.append(result)
                if bulk_count != rows or async_count != rows:
                    raise RuntimeError(
                        "row-count verification failed; benchmark results are invalid"
                    )
            finally:
                for table in tables:
                    try:
                        client.command(f"DROP TABLE IF EXISTS {table}")
                    except Exception:
                        pass
        report = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "server_version": client.server_version,
            "database": config["database"],
            "payload_profile": "synthetic_mixed_trade_depth",
            "symbols": ["BTCUSDT", "LTCUSDT"],
            "workers": args.workers,
            "batch_sizes": batch_sizes,
            "flush_windows_ms": flush_windows,
            "durability": {
                "async_insert": 1,
                "wait_for_async_insert": 1,
            },
            "results": results,
        }
        print(json.dumps(report, indent=2, sort_keys=True))
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
