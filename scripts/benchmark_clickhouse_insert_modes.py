#!/usr/bin/env python3
"""Benchmark ClickHouse client bulk inserts against durable async inserts.

This is an opt-in staging/research utility. It creates two uniquely named
MergeTree tables and drops them on exit. No production table is read or
modified. Require --allow-ddl to make the side effect explicit.

Example:
  CLICKHOUSE_HOST=127.0.0.1 CLICKHOUSE_PORT=8123 \
    python scripts/benchmark_clickhouse_insert_modes.py \
    --allow-ddl --rows 100000 --batch-size 500 --workers 4 --rounds 10

The async mode uses async_insert=1 AND wait_for_async_insert=1. It therefore
measures commit-confirmed insert latency, not fire-and-forget enqueue latency.
Each worker owns its own ClickHouse client to avoid sharing a client across
threads. Compare runs on the same host, schema, payload, worker count and
resource limits; this is a benchmark, not a production tuning switch.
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
        rows.append(
            (
                sequence,
                "BTCUSDT" if sequence % 2 == 0 else "ETHUSDT",
                now,
                50000.0 + (sequence % 10000) / 100.0,
                0.001 + (sequence % 100) / 10000.0,
                json.dumps(
                    {"sequence": sequence, "source": "latency-benchmark"},
                    separators=(",", ":"),
                ),
            )
        )
    return rows


def _insert_worker(
    config: dict[str, Any],
    table: str,
    batch_number: int,
    batch_size: int,
    *,
    async_insert: bool,
    timeout: float,
) -> tuple[int, float]:
    client = _worker_client(config)
    rows = _make_batch(batch_number * batch_size, batch_size)
    settings = (
        {
            "async_insert": 1,
            "wait_for_async_insert": 1,
            "async_insert_busy_timeout_ms": 100,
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
    rounds: int,
    batch_size: int,
    workers: int,
    async_insert: bool,
    timeout: float,
) -> dict[str, Any]:
    latencies: list[float] = []
    inserted = 0
    wall_started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(
                _insert_worker,
                config,
                table,
                batch_number,
                batch_size,
                async_insert=async_insert,
                timeout=timeout,
            )
            for batch_number in range(rounds)
        ]
        for future in as_completed(futures):
            count, latency_ms = future.result()
            inserted += count
            latencies.append(latency_ms)
    wall_seconds = max(time.perf_counter() - wall_started, 1e-9)
    return {
        "mode": "durable_async_insert" if async_insert else "client_bulk_insert",
        "rows_acknowledged": inserted,
        "latency": _summary(latencies),
        "wall_time_seconds": round(wall_seconds, 4),
        "throughput_rows_per_second": round(inserted / wall_seconds, 2),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-ddl", action="store_true")
    parser.add_argument("--secure", action="store_true")
    parser.add_argument("--rows", type=int, default=50000)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()

    if not args.allow_ddl:
        parser.error("refusing to create benchmark tables without --allow-ddl")
    if min(args.rows, args.batch_size, args.workers, args.rounds) < 1:
        parser.error("rows, batch-size, workers and rounds must all be positive")
    if args.batch_size * args.rounds < args.rows:
        parser.error("--batch-size * --rounds must cover at least --rows")

    config = _client_config(args)
    client = _new_client(config)
    suffix = uuid.uuid4().hex[:12]
    bulk_table = f"aitos_latency_bulk_{suffix}"
    async_table = f"aitos_latency_async_{suffix}"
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
    try:
        for table in tables:
            client.command(create_sql.format(table=table))
        rounds = max(args.rounds, (args.rows + args.batch_size - 1) // args.batch_size)
        bulk = _run_mode(
            config,
            bulk_table,
            rounds=rounds,
            batch_size=args.batch_size,
            workers=args.workers,
            async_insert=False,
            timeout=args.timeout,
        )
        async_result = _run_mode(
            config,
            async_table,
            rounds=rounds,
            batch_size=args.batch_size,
            workers=args.workers,
            async_insert=True,
            timeout=args.timeout,
        )
        bulk_count = int(
            client.query(f"SELECT count() FROM {bulk_table}").result_rows[0][0]
        )
        async_count = int(
            client.query(f"SELECT count() FROM {async_table}").result_rows[0][0]
        )
        expected = rounds * args.batch_size
        result = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "server_version": client.server_version,
            "database": config["database"],
            "workers": args.workers,
            "batch_size": args.batch_size,
            "rounds_per_mode": rounds,
            "expected_rows_per_mode": expected,
            "verified_rows": {
                "client_bulk_insert": bulk_count,
                "durable_async_insert": async_count,
            },
            "results": [bulk, async_result],
            "durability": {
                "async_insert": 1,
                "wait_for_async_insert": 1,
                "busy_timeout_ms": 100,
            },
        }
        print(json.dumps(result, indent=2, sort_keys=True))
        if bulk_count != expected or async_count != expected:
            raise RuntimeError(
                "row-count verification failed; benchmark results are invalid"
            )
    finally:
        for table in tables:
            try:
                client.command(f"DROP TABLE IF EXISTS {table}")
            except Exception:
                pass
        client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
