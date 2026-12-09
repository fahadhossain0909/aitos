#!/usr/bin/env python3
"""Replay captured BTC/LTC exchange events through isolated ClickHouse tables.

This is a paper/research-only storage workload. It never writes production
AITOS tables. It requires a complete capture and explicit --allow-ddl consent.
The benchmark preserves captured payloads and event-time ordering, then
measures durable bulk/async inserts, server query/flush latency, MergeTree
parts/merge cost and disk headroom.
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
from pathlib import Path
from typing import Any

_THREAD_CLIENT = threading.local()


def _timestamp(value: Any) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("captured event timestamps must include a timezone")
    return parsed.astimezone(timezone.utc).replace(tzinfo=None)


def _capture_rows(report: dict[str, Any]) -> list[tuple[Any, ...]]:
    if report.get("complete_for_replay") is not True:
        raise ValueError("capture is not complete_for_replay; refusing partial replay")
    symbols = report.get("symbols")
    if not isinstance(symbols, dict) or not {"BTCUSDT", "LTCUSDT"}.issubset(symbols):
        raise ValueError("capture must contain both BTCUSDT and LTCUSDT")
    events: list[tuple[datetime, str, str, float, float, dict[str, Any]]] = []
    for symbol in ("BTCUSDT", "LTCUSDT"):
        capture = symbols[symbol]
        if capture.get("complete_for_replay") is not True:
            raise ValueError(f"{symbol} capture is incomplete")
        sources = {
            "trade": capture.get("trade_ticks") or [],
            "depth": capture.get("depth_events") or [],
            "kline": capture.get("klines") or [],
        }
        if any(not rows for rows in sources.values()):
            raise ValueError(f"{symbol} requires trade, depth and kline events")
        seed = capture.get("book_seed")
        if not isinstance(seed, dict):
            raise ValueError(f"{symbol} requires its pre-window order-book seed")
        seed_payload = {
            "last_update_id": int(seed["last_update_id"]),
            "bids": seed.get("bids") or [],
            "asks": seed.get("asks") or [],
        }
        seed_levels = []
        for side in (seed_payload["bids"], seed_payload["asks"]):
            for level in side:
                if isinstance(level, dict):
                    seed_levels.append(
                        (float(level.get("price", 0)), float(level.get("quantity", 0)))
                    )
                elif len(level) >= 2:
                    seed_levels.append((float(level[0]), float(level[1])))
        seed_price = (
            statistics.fmean([item[0] for item in seed_levels]) if seed_levels else 0.0
        )
        seed_quantity = sum(item[1] for item in seed_levels)
        events.append(
            (
                _timestamp(seed["time"]),
                symbol,
                "book_snapshot",
                seed_price,
                seed_quantity,
                seed_payload,
            )
        )
        for trade in sources["trade"]:
            payload = dict(trade)
            events.append(
                (
                    _timestamp(trade["time"]),
                    symbol,
                    "trade",
                    float(trade["price"]),
                    float(trade["quantity"]),
                    payload,
                )
            )
        for depth in sources["depth"]:
            payload = dict(depth.get("payload") or {})
            payload.setdefault("final_update_id", int(depth["final_update_id"]))
            payload.setdefault("previous_update_id", int(depth["previous_update_id"]))
            bids = payload.get("b") or payload.get("bids") or []
            asks = payload.get("a") or payload.get("asks") or []
            levels = []
            for side in (bids, asks):
                for level in side:
                    if isinstance(level, dict):
                        levels.append(
                            (
                                float(level.get("price", 0)),
                                float(level.get("quantity", 0)),
                            )
                        )
                    elif len(level) >= 2:
                        levels.append((float(level[0]), float(level[1])))
            price = statistics.fmean([item[0] for item in levels]) if levels else 0.0
            quantity = sum(item[1] for item in levels)
            events.append(
                (
                    _timestamp(depth["event_time"]),
                    symbol,
                    "book_delta",
                    price,
                    quantity,
                    payload,
                )
            )
        for kline in sources["kline"]:
            payload = dict(kline)
            events.append(
                (
                    _timestamp(kline["time"]),
                    symbol,
                    "kline",
                    float(kline["close"]),
                    float(kline["volume"]),
                    payload,
                )
            )
    events.sort(key=lambda item: (item[0], item[1], item[2]))
    return [
        (
            index,
            symbol,
            event_type,
            event_time,
            price,
            quantity,
            json.dumps(payload, separators=(",", ":"), sort_keys=True),
        )
        for index, (
            event_time,
            symbol,
            event_type,
            price,
            quantity,
            payload,
        ) in enumerate(events)
    ]


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * fraction + 0.5))
    return round(ordered[index], 3)


def _summary(values: list[float]) -> dict[str, Any]:
    return {
        "samples": len(values),
        "p50_ms": _percentile(values, 0.50),
        "p95_ms": _percentile(values, 0.95),
        "p99_ms": _percentile(values, 0.99),
        "max_ms": round(max(values), 3) if values else None,
        "mean_ms": round(statistics.fmean(values), 3) if values else None,
    }


def _chunks(rows: list[tuple[Any, ...]], size: int) -> list[list[tuple[Any, ...]]]:
    if size < 1:
        raise ValueError("batch size must be positive")
    return [rows[index : index + size] for index in range(0, len(rows), size)]


def _config(args: argparse.Namespace) -> dict[str, Any]:
    host = os.getenv("CLICKHOUSE_HOST")
    if not host:
        raise SystemExit("CLICKHOUSE_HOST is required")
    return {
        "host": host,
        "port": int(os.getenv("CLICKHOUSE_PORT", "8443" if args.secure else "8123")),
        "username": os.getenv(
            "CLICKHOUSE_USERNAME", os.getenv("CLICKHOUSE_USER", "default")
        ),
        "password": os.getenv("CLICKHOUSE_PASSWORD", ""),
        "database": os.getenv("CLICKHOUSE_DATABASE", "aitos"),
        "secure": args.secure,
        "connect_timeout": args.timeout,
        "send_receive_timeout": args.timeout,
    }


def _client(config: dict[str, Any]):
    import clickhouse_connect

    return clickhouse_connect.get_client(**config)


def _worker_client(config: dict[str, Any]):
    client = getattr(_THREAD_CLIENT, "client", None)
    if client is None:
        client = _client(config)
        _THREAD_CLIENT.client = client
    return client


def _insert_batch(config, table, batch, *, async_insert, flush_window_ms, log_comment):
    client = _worker_client(config)
    settings = {"log_comment": log_comment}
    if async_insert:
        settings.update(
            {
                "async_insert": 1,
                "wait_for_async_insert": 1,
                "async_insert_busy_timeout_ms": flush_window_ms,
            }
        )
    started = time.perf_counter()
    client.insert(
        table,
        batch,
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
    return len(batch), (time.perf_counter() - started) * 1000.0


def _run_mode(
    config,
    table,
    rows,
    *,
    batch_size,
    workers,
    async_insert,
    flush_window_ms,
    log_comment,
):
    batches = _chunks(rows, batch_size)
    started = time.perf_counter()
    latencies = []
    acknowledged = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [
            pool.submit(
                _insert_batch,
                config,
                table,
                batch,
                async_insert=async_insert,
                flush_window_ms=flush_window_ms,
                log_comment=log_comment,
            )
            for batch in batches
        ]
        for future in as_completed(futures):
            count, latency = future.result()
            acknowledged += count
            latencies.append(latency)
    wall_seconds = max(time.perf_counter() - started, 1e-9)
    return {
        "mode": "durable_async_insert" if async_insert else "client_bulk_insert",
        "rows_acknowledged": acknowledged,
        "batch_count": len(batches),
        "batch_latency": _summary(latencies),
        "wall_time_seconds": round(wall_seconds, 4),
        "throughput_rows_per_second": round(acknowledged / wall_seconds, 2),
        "flush_window_ms": flush_window_ms if async_insert else None,
    }


def _query_log_summary(client, log_comment):
    row = client.query(
        """
        SELECT count(), quantile(0.50)(query_duration_ms),
               quantile(0.95)(query_duration_ms), quantile(0.99)(query_duration_ms),
               max(query_duration_ms), countIf(exception_code != 0),
               sum(written_rows), sum(written_bytes)
        FROM system.query_log
        WHERE type = 'QueryFinish' AND query_kind = 'Insert'
          AND log_comment = {log_comment:String}
        """,
        parameters={"log_comment": log_comment},
    ).result_rows[0]
    if int(row[0]) == 0:
        raise RuntimeError(f"no ClickHouse query_log rows for {log_comment}")
    return {
        "insert_queries": int(row[0]),
        "p50_query_ms": round(float(row[1] or 0), 3),
        "p95_query_ms": round(float(row[2] or 0), 3),
        "p99_query_ms": round(float(row[3] or 0), 3),
        "max_query_ms": round(float(row[4] or 0), 3),
        "exceptions": int(row[5]),
        "written_rows": int(row[6] or 0),
        "written_bytes": int(row[7] or 0),
    }


def _async_flush_summary(client, database, table, log_comment):
    row = client.query(
        """
        SELECT count(), countIf(status != 'Ok'), sum(rows),
               quantile(0.95)(dateDiff('microsecond', event_time_microseconds, flush_time_microseconds)) / 1000,
               max(dateDiff('microsecond', event_time_microseconds, flush_time_microseconds)) / 1000,
               uniqExact(query_id), uniqExact(flush_query_id), groupUniqArray(flush_query_id)
        FROM system.asynchronous_insert_log
        WHERE database = {database:String} AND `table` = {table:String}
          AND query_id IN (
              SELECT query_id FROM system.query_log
              WHERE type = 'QueryFinish' AND query_kind = 'Insert'
                AND log_comment = {log_comment:String}
          )
        """,
        parameters={"database": database, "table": table, "log_comment": log_comment},
    ).result_rows[0]
    if int(row[0]) == 0 or not row[7]:
        raise RuntimeError(f"no correlated asynchronous flush rows for {table}")
    flush = client.query(
        """
        SELECT count(), quantile(0.95)(query_duration_ms), max(query_duration_ms),
               countIf(exception_code != 0)
        FROM system.query_log
        WHERE type = 'QueryFinish' AND query_id IN
        (
            SELECT DISTINCT flush_query_id FROM system.asynchronous_insert_log
            WHERE database = {database:String} AND `table` = {table:String}
              AND query_id IN (
                  SELECT query_id FROM system.query_log
                  WHERE type = 'QueryFinish' AND query_kind = 'Insert'
                    AND log_comment = {log_comment:String}
              )
        )
        """,
        parameters={"database": database, "table": table, "log_comment": log_comment},
    ).result_rows[0]
    if int(flush[0]) == 0:
        raise RuntimeError(f"no flush query_log rows for {table}")
    return {
        "flushes": int(row[0]),
        "failures": int(row[1]),
        "rows_flushed": int(row[2] or 0),
        "p95_flush_ms": round(float(row[3] or 0), 3),
        "max_flush_ms": round(float(row[4] or 0), 3),
        "source_query_count": int(row[5]),
        "flush_query_count": int(row[6]),
        "flush_query_ids": [str(value) for value in row[7]],
        "flush_query_log_rows": int(flush[0]),
        "p95_flush_query_ms": round(float(flush[1] or 0), 3),
        "max_flush_query_ms": round(float(flush[2] or 0), 3),
        "flush_query_errors": int(flush[3]),
    }


def _disk_snapshot(client):
    rows = client.query(
        "SELECT name, path, total_space, free_space FROM system.disks"
    ).result_rows
    return [
        {
            "name": str(row[0]),
            "path": str(row[1]),
            "total_bytes": int(row[2]),
            "free_bytes": int(row[3]),
        }
        for row in rows
    ]


def _table_snapshot(client, database, table):
    row = client.query(
        """
        SELECT count(), sum(rows), sum(bytes_on_disk)
        FROM system.parts
        WHERE database = {database:String} AND table = {table:String} AND active
        """,
        parameters={"database": database, "table": table},
    ).result_rows[0]
    return {
        "active_parts": int(row[0]),
        "rows": int(row[1] or 0),
        "bytes_on_disk": int(row[2] or 0),
    }


def run(args):
    report = json.loads(args.capture.read_text(encoding="utf-8"))
    rows = _capture_rows(report)
    config = _config(args)
    client = _client(config)
    suffix = uuid.uuid4().hex[:12]
    tables = {
        "bulk": f"aitos_capture_bulk_{suffix}",
        "async": f"aitos_capture_async_{suffix}",
    }
    create_sql = """
        CREATE TABLE {table} (
            sequence_id UInt64, symbol LowCardinality(String),
            event_type LowCardinality(String), event_time DateTime64(3, 'UTC'),
            price Float64, quantity Float64, payload String
        ) ENGINE = MergeTree ORDER BY (symbol, event_time, sequence_id)
    """
    results = {}
    disk_before = _disk_snapshot(client)
    min_free_before = min(
        (item["free_bytes"] for item in disk_before), default=0
    )
    min_free_before_gib = min_free_before / (1024**3)
    if min_free_before_gib < args.minimum_free_disk_gb:
        client.close()
        raise RuntimeError(
            f"preflight disk headroom {min_free_before_gib:.2f} GiB is below "
            f"configured {args.minimum_free_disk_gb:.2f} GiB safety floor; "
            "refusing to create benchmark tables"
        )
    try:
        for mode, table in tables.items():
            client.command(create_sql.format(table=table))
            comment = f"aitos_capture_replay:{suffix}:{mode}"
            result = _run_mode(
                config,
                table,
                rows,
                batch_size=args.batch_size,
                workers=args.workers,
                async_insert=mode == "async",
                flush_window_ms=args.flush_window_ms,
                log_comment=comment,
            )
            client.command("SYSTEM FLUSH LOGS")
            actual_rows = int(
                client.query(f"SELECT count() FROM {table}").result_rows[0][0]
            )
            if actual_rows != len(rows) or result["rows_acknowledged"] != len(rows):
                raise RuntimeError(
                    f"{mode} row-count mismatch: expected {len(rows)}, got {actual_rows}"
                )
            result["verified_rows"] = actual_rows
            result["server_query_log"] = _query_log_summary(client, comment)
            if mode == "async":
                result["server_async_flush"] = _async_flush_summary(
                    client, config["database"], table, comment
                )
            result["parts_before_merge"] = _table_snapshot(
                client, config["database"], table
            )
            merge_started = time.perf_counter()
            client.command(f"OPTIMIZE TABLE {table} FINAL")
            result["forced_merge_seconds"] = round(
                time.perf_counter() - merge_started, 4
            )
            result["parts_after_merge"] = _table_snapshot(
                client, config["database"], table
            )
            results[mode] = result
        disk_after = _disk_snapshot(client)
        min_free_after = min(
            (item["free_bytes"] for item in disk_after), default=0
        )
        min_free_after_gib = min_free_after / (1024**3)
        if min_free_after_gib < args.minimum_free_disk_gb:
            raise RuntimeError(
                f"post-run disk headroom {min_free_after_gib:.2f} GiB is below "
                f"configured {args.minimum_free_disk_gb:.2f} GiB safety floor"
            )
        return {
            "schema_version": 1,
            "capture_type": report.get("capture_type"),
            "symbols": sorted(report["symbols"]),
            "source_counts": {
                symbol: report["symbols"][symbol]["counts"]
                for symbol in sorted(report["symbols"])
            },
            "replayed_rows_per_mode": len(rows),
            "batch_size": args.batch_size,
            "workers": args.workers,
            "flush_window_ms": args.flush_window_ms,
            "results": results,
            "disk_before": disk_before,
            "disk_after": disk_after,
            "disk_pressure": {
                "minimum_free_before_bytes": min_free_before,
                "minimum_free_after_bytes": min_free_after,
                "minimum_free_before_gib": round(min_free_before_gib, 3),
                "minimum_free_after_gib": round(min_free_after_gib, 3),
                "minimum_free_bytes_delta": min_free_after - min_free_before,
            },
            "disk_safety_floor_gib": args.minimum_free_disk_gb,
            "complete": True,
        }
    finally:
        for table in tables.values():
            try:
                client.command(f"DROP TABLE IF EXISTS {table}")
            except Exception:
                pass
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", required=True, type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--allow-ddl", action="store_true")
    parser.add_argument("--secure", action="store_true")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--flush-window-ms", type=int, default=100)
    parser.add_argument("--minimum-free-disk-gb", type=float, default=5.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()
    if not args.allow_ddl:
        parser.error("refusing to create isolated benchmark tables without --allow-ddl")
    if min(args.batch_size, args.workers, args.flush_window_ms) < 1:
        parser.error("batch-size, workers and flush-window-ms must be positive")
    if args.minimum_free_disk_gb < 0 or args.timeout <= 0:
        parser.error("disk safety floor must be non-negative and timeout positive")
    result = run(args)
    output = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(output, encoding="utf-8")
    print(output, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
