#!/usr/bin/env python3
"""Microbenchmark stdlib JSON against the configured AITOS JSON codec."""

from __future__ import annotations

import json
import statistics
import time

from aitos.core.json_codec import USING_ORJSON
from aitos.core.json_codec import dumps as fast_dumps
from aitos.core.json_codec import loads as fast_loads


def _measure(label, operation, iterations: int = 3000) -> dict[str, float]:
    for _ in range(100):
        operation()
    samples = []
    started = time.perf_counter()
    for _ in range(iterations):
        tick = time.perf_counter_ns()
        operation()
        samples.append((time.perf_counter_ns() - tick) / 1000.0)
    elapsed = time.perf_counter() - started
    ordered = sorted(samples)
    return {
        "ops_per_second": round(iterations / max(elapsed, 1e-9), 1),
        "p50_us": round(statistics.median(ordered), 2),
        "p95_us": round(ordered[int((len(ordered) - 1) * 0.95)], 2),
        "p99_us": round(ordered[int((len(ordered) - 1) * 0.99)], 2),
    }


def main() -> None:
    ticker = [
        {
            "s": f"SYMBOL{index}USDT",
            "c": str(100 + index / 10),
            "v": str(100000 + index),
            "q": str(10000000 + index * 10),
            "P": str(index / 100),
            "E": 1798695000000 + index,
        }
        for index in range(200)
    ]
    book = {
        "symbol": "BTCUSDT",
        "last_update_id": 1798695000000,
        "bids": [
            {
                "price": f"{87000 - index * 0.1:.1f}",
                "quantity": f"{1 + index / 100:.4f}",
            }
            for index in range(100)
        ],
        "asks": [
            {
                "price": f"{87000 + index * 0.1:.1f}",
                "quantity": f"{1 + index / 100:.4f}",
            }
            for index in range(100)
        ],
    }
    payloads = {"all_ticker_snapshot": ticker, "order_book_snapshot": book}

    print(f"orjson_loads_backend={USING_ORJSON}; dumps_backend=stdlib")
    for name, payload in payloads.items():
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        results = {
            "stdlib_loads": _measure(f"{name}-stdlib-loads", lambda: json.loads(raw)),
            "aitos_loads": _measure(f"{name}-aitos-loads", lambda: fast_loads(raw)),
            "stdlib_dumps_compact": _measure(
                f"{name}-stdlib-dumps-compact",
                lambda: json.dumps(payload, separators=(",", ":")),
            ),
            "aitos_dumps_compact": _measure(
                f"{name}-aitos-dumps-compact",
                lambda: fast_dumps(payload, separators=(",", ":")),
            ),
        }
        print(json.dumps({"payload": name, "results": results}, sort_keys=True))


if __name__ == "__main__":
    main()
