"""Capture time-aligned real market data for deterministic latency/feature replay.

The capture is read-only. It requires an existing ClickHouse history window and
fails closed when a symbol lacks trade, depth, kline, or pre-window book-seed
data, or when the persisted depth sequence contains a gap.
"""

from __future__ import annotations

import argparse
import asyncio
import calendar
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("capture timestamps must include a timezone")
    return parsed.astimezone(timezone.utc)


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    return value


def _rows(result: Any) -> list[tuple[Any, ...]]:
    return list(getattr(result, "result_rows", ()) or ())


def _as_utc_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"unsupported market-data timestamp: {value!r}")
    if parsed.tzinfo is None:
        raise ValueError("market-data timestamps must include a timezone")
    return parsed.astimezone(timezone.utc)


def _next_kline_time(previous: datetime, timeframe: str) -> datetime:
    value = timeframe.strip()
    if len(value) < 2 or not value[:-1].isdigit():
        raise ValueError(f"unsupported kline timeframe: {timeframe!r}")
    amount = int(value[:-1])
    if amount < 1:
        raise ValueError(f"unsupported kline timeframe: {timeframe!r}")
    unit = value[-1]
    if unit == "M":
        month_index = previous.year * 12 + previous.month - 1 + amount
        year, month_zero = divmod(month_index, 12)
        month = month_zero + 1
        day = min(previous.day, calendar.monthrange(year, month)[1])
        return previous.replace(year=year, month=month, day=day)
    units = {
        "s": timedelta(seconds=amount),
        "m": timedelta(minutes=amount),
        "h": timedelta(hours=amount),
        "d": timedelta(days=amount),
        "w": timedelta(weeks=amount),
    }
    if unit not in units:
        raise ValueError(f"unsupported kline timeframe: {timeframe!r}")
    return previous + units[unit]


def _build_symbol_capture(
    symbol: str,
    start: datetime,
    end: datetime,
    timeframe: str,
    trade_rows: list[tuple[Any, ...]],
    depth_rows: list[tuple[Any, ...]],
    kline_rows: list[tuple[Any, ...]],
    seed_rows: list[tuple[Any, ...]],
    limit: int,
) -> dict[str, Any]:
    trades = [
        {
            "time": _json_value(row[0]),
            "trade_id": int(row[1]),
            "price": float(row[2]),
            "quantity": float(row[3]),
            "side": str(row[4]),
            "is_buyer_maker": bool(row[5]),
        }
        for row in trade_rows
    ]
    depth = [
        {
            "event_time": _json_value(row[0]),
            "final_update_id": int(row[1]),
            "previous_update_id": int(row[2]),
            "payload": json.loads(row[3]) if isinstance(row[3], str) else row[3],
        }
        for row in depth_rows
    ]
    klines = [
        {
            "time": _json_value(row[0]),
            "open": float(row[1]),
            "high": float(row[2]),
            "low": float(row[3]),
            "close": float(row[4]),
            "volume": float(row[5]),
            "quote_volume": float(row[6]),
            "trades_count": int(row[7]),
            "taker_buy_volume": float(row[8]),
            "taker_buy_quote_volume": float(row[9]),
        }
        for row in kline_rows
    ]
    seed = None
    if seed_rows:
        row = seed_rows[0]
        seed = {
            "time": _json_value(row[0]),
            "bids": json.loads(row[1]) if isinstance(row[1], str) else row[1],
            "asks": json.loads(row[2]) if isinstance(row[2], str) else row[2],
            "last_update_id": int(row[3]),
        }

    sequence_gaps = []
    previous_id = seed["last_update_id"] if seed else None
    for index, event in enumerate(depth):
        if previous_id is not None and event["previous_update_id"] != previous_id:
            sequence_gaps.append(
                {
                    "index": index,
                    "expected_previous_update_id": previous_id,
                    "actual_previous_update_id": event["previous_update_id"],
                    "final_update_id": event["final_update_id"],
                }
            )
        previous_id = event["final_update_id"]

    missing_sources = [
        name
        for name, present in (
            ("trade_ticks", bool(trades)),
            ("depth_events", bool(depth)),
            ("market_ohlcv", bool(klines)),
            ("pre_window_order_book_seed", seed is not None),
        )
        if not present
    ]
    kline_gaps = []
    kline_times = [_as_utc_datetime(row["time"]) for row in klines]
    for index, (previous, current) in enumerate(zip(kline_times, kline_times[1:])):
        expected = _next_kline_time(previous, timeframe)
        if current != expected:
            kline_gaps.append(
                {
                    "index": index + 1,
                    "previous_time": previous.isoformat(),
                    "current_time": current.isoformat(),
                    "expected_next_time": expected.isoformat(),
                    "actual_delta_seconds": (current - previous).total_seconds(),
                }
            )
    misaligned_sources = []
    seed_time = _as_utc_datetime(seed["time"]) if seed is not None else None
    for source_name, source_rows, time_index in (
        ("trade_ticks", trades, "time"),
        ("depth_events", depth, "event_time"),
        ("market_ohlcv", klines, "time"),
    ):
        for index, row in enumerate(source_rows):
            source_time = _as_utc_datetime(row[time_index])
            # Depth replay must include the contiguous warmup between the
            # pre-window snapshot and the requested window start. Those rows
            # are required to reconstruct the book at window start; they are
            # not out-of-window contamination. All depth rows must still be
            # strictly newer than the seed and no later than the capture end.
            if source_name == "depth_events" and seed_time is not None:
                aligned = seed_time < source_time <= end
            else:
                aligned = start <= source_time <= end
            if not aligned:
                misaligned_sources.append(
                    {
                        "source": source_name,
                        "index": index,
                        "source_time": source_time.isoformat(),
                    }
                )
    if seed is not None and _as_utc_datetime(seed["time"]) >= start:
        misaligned_sources.append(
            {
                "source": "pre_window_order_book_seed",
                "index": 0,
                "source_time": _as_utc_datetime(seed["time"]).isoformat(),
            }
        )
    truncated_sources = [
        name
        for name, count in (
            ("trade_ticks", len(trades)),
            ("depth_events", len(depth)),
            ("market_ohlcv", len(klines)),
        )
        if count >= limit
    ]
    return {
        "symbol": symbol,
        "window": {"start": start.isoformat(), "end": end.isoformat()},
        "timeframe": timeframe,
        "counts": {
            "trade_ticks": len(trades),
            "depth_events": len(depth),
            "klines": len(klines),
            "book_seed": 1 if seed else 0,
        },
        "missing_sources": missing_sources,
        "truncated_sources": truncated_sources,
        "depth_sequence_gaps": sequence_gaps,
        "kline_gaps": kline_gaps,
        "misaligned_sources": misaligned_sources,
        "complete_for_replay": (
            not missing_sources
            and not truncated_sources
            and not sequence_gaps
            and not kline_gaps
            and not misaligned_sources
        ),
        "book_seed": seed,
        "trade_ticks": trades,
        "depth_events": depth,
        "klines": klines,
    }


async def capture(
    client: Any,
    *,
    symbols: list[str],
    start: datetime,
    end: datetime,
    timeframe: str,
    limit: int,
) -> dict[str, Any]:
    if start.tzinfo is None or end.tzinfo is None or start >= end:
        raise ValueError("capture window must be timezone-aware and start before end")
    captures = {}
    for raw_symbol in symbols:
        symbol = raw_symbol.strip().upper()
        if not symbol:
            continue
        parameters = {
            "symbol": symbol,
            "start": start,
            "end": end,
            "timeframe": timeframe,
            "limit": int(limit),
        }
        trade_result, kline_result, seed_result = await asyncio.gather(
            client.query(
                """
                SELECT time, trade_id, price, quantity, side, is_buyer_maker
                FROM trade_ticks
                WHERE symbol = {symbol:String}
                  AND time >= {start:DateTime64(3, 'UTC')}
                  AND time <= {end:DateTime64(3, 'UTC')}
                ORDER BY time, trade_id
                LIMIT {limit:UInt32}
                """,
                parameters=parameters,
            ),
            client.query(
                """
                SELECT
                    event_time,
                    JSONExtractFloat(payload_json, 'open'),
                    JSONExtractFloat(payload_json, 'high'),
                    JSONExtractFloat(payload_json, 'low'),
                    JSONExtractFloat(payload_json, 'close'),
                    JSONExtractFloat(payload_json, 'volume'),
                    JSONExtractFloat(payload_json, 'quote_volume'),
                    JSONExtractUInt(payload_json, 'trades_count'),
                    JSONExtractFloat(payload_json, 'taker_buy_volume'),
                    JSONExtractFloat(payload_json, 'taker_buy_quote_volume')
                FROM
                (
                    SELECT
                        event_id,
                        argMax(event_time, event_revision) AS event_time,
                        argMax(payload_json, event_revision) AS payload_json
                    FROM market_event_versions
                    WHERE symbol = {symbol:String}
                      AND event_type = 'kline'
                      AND source = 'websocket'
                      AND JSONExtractString(payload_json, 'timeframe') = {timeframe:String}
                      AND event_time >= {start:DateTime64(3, 'UTC')}
                      AND event_time <= {end:DateTime64(3, 'UTC')}
                    GROUP BY event_id
                )
                WHERE JSONExtractBool(payload_json, 'is_closed')
                ORDER BY event_time
                LIMIT {limit:UInt32}
                """,
                parameters=parameters,
            ),
            client.query(
                """
                SELECT time, bid_levels, ask_levels, last_update_id
                FROM order_book_snapshots
                WHERE symbol = {symbol:String}
                  AND time < {start:DateTime64(3, 'UTC')}
                ORDER BY time DESC
                LIMIT 1
                """,
                parameters=parameters,
            ),
        )
        seed_rows = _rows(seed_result)
        depth_parameters = {
            **parameters,
            "start": seed_rows[0][0] if seed_rows else start,
        }
        depth_result = await client.query(
            """
            SELECT event_time, final_update_id, previous_update_id, payload_json
            FROM depth_events
            WHERE symbol = {symbol:String}
              AND event_time > {start:DateTime64(3, 'UTC')}
              AND event_time <= {end:DateTime64(3, 'UTC')}
            ORDER BY event_time, final_update_id
            LIMIT {limit:UInt32}
            """,
            parameters=depth_parameters,
        )
        captures[symbol] = _build_symbol_capture(
            symbol,
            start,
            end,
            timeframe,
            _rows(trade_result),
            _rows(depth_result),
            _rows(kline_result),
            seed_rows,
            limit,
        )
    return {
        "schema_version": 1,
        "capture_type": "read_only_clickhouse_latency_replay",
        "complete_for_replay": bool(captures)
        and all(item["complete_for_replay"] for item in captures.values()),
        "symbols": captures,
    }


async def _main(args: argparse.Namespace) -> int:
    import clickhouse_connect

    client = await clickhouse_connect.get_async_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DATABASE", "aitos"),
        secure=os.getenv("CLICKHOUSE_SECURE", "false").lower() == "true",
    )
    try:
        report = await capture(
            client,
            symbols=args.symbols,
            start=_parse_time(args.start),
            end=_parse_time(args.end),
            timeframe=args.timeframe,
            limit=args.limit,
        )
    finally:
        await client.close()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(report, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )
    print(
        "PASS: replay capture complete"
        if report["complete_for_replay"]
        else "BLOCKED: replay capture is incomplete; inspect missing sources or sequence gaps"
    )
    return 0 if report["complete_for_replay"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols", nargs="+", default=["BTCUSDT", "LTCUSDT"])
    parser.add_argument("--start", required=True, help="Timezone-aware ISO-8601")
    parser.add_argument("--end", required=True, help="Timezone-aware ISO-8601")
    parser.add_argument("--timeframe", default="1m")
    parser.add_argument("--limit", type=int, default=100_000)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    try:
        return asyncio.run(_main(args))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
