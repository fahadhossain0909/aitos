#!/usr/bin/env python3
"""CPU scaling benchmark for the scanner feature workload.

Runs the same deterministic feature computation inline (one core) and through
the bounded scanner process pool, reporting latency and throughput. Worker
sizing comes from ``aitos.compute.cpu_allocation`` (affinity + cgroup quota
aware), so run it under different container CPU limits to observe scaling:

    docker run --rm --cpus 2 -v "$PWD:/app" -w /app aitos-audit:9fa17b1 \
        python benchmarks/cpu_scaling_benchmark.py --tasks 32 --repeats 3

This is a benchmark harness, not a CI performance assertion. Compare runs on
the same host and image; never infer a production latency win from one run.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
from datetime import datetime, timedelta, timezone

from aitos.intelligence.scanner_cpu import (
    _SCANNER_CPU_WORKERS,
    compute_scanner_market_features,
    resolve_cpu_allocation,
    run_scanner_cpu,
    shutdown_scanner_cpu_executor,
    warm_scanner_cpu_executor,
)
from aitos.models.market import Kline, TradeSide, TradeTick


def build_klines(count: int = 120) -> list[Kline]:
    start = datetime.now(timezone.utc) - timedelta(minutes=count)
    return [
        Kline(
            symbol="BTCUSDT",
            timeframe="1m",
            open_time=start + timedelta(minutes=index),
            close_time=start + timedelta(minutes=index + 1),
            open=100.0 + index * 0.1,
            high=100.5 + index * 0.1,
            low=99.5 + index * 0.1,
            close=100.2 + index * 0.1,
            volume=10.0 + index,
            quote_volume=1000.0 + index * 10,
            trades_count=100 + index,
            taker_buy_volume=5.0 + index,
            taker_buy_quote_volume=500.0 + index,
        )
        for index in range(count)
    ]


def build_trades(count: int = 120) -> list[TradeTick]:
    start = datetime.now(timezone.utc) - timedelta(seconds=count)
    return [
        TradeTick(
            symbol="BTCUSDT",
            trade_id=index,
            price=100.0 + (index % 7) * 0.1,
            quantity=0.01 + (index % 3) * 0.005,
            side=TradeSide.BUY if index % 2 else TradeSide.SELL,
            is_buyer_maker=index % 2 == 0,
            timestamp=start + timedelta(milliseconds=index * 100),
        )
        for index in range(count)
    ]


async def _run_kernel() -> float:
    return await run_scanner_cpu(_busy_kernel)


async def measure(mode: str, tasks: int, repeats: int, klines, trades) -> dict:
    samples_ms: list[float] = []
    lag_samples: list[float] = []
    for _ in range(repeats):
        stop = asyncio.Event()
        probe = asyncio.create_task(_probe_loop(stop, lag_samples))
        started = time.perf_counter()
        if mode == "inline":
            for _ in range(tasks):
                compute_scanner_market_features(klines, trades, 100)
        elif mode == "kernel-inline":
            for _ in range(tasks):
                _busy_kernel()
        elif mode == "kernel-pool":
            await asyncio.gather(*(_run_kernel() for _ in range(tasks)))
        else:
            await asyncio.gather(
                *(
                    run_scanner_cpu(
                        compute_scanner_market_features, klines, trades, 100
                    )
                    for _ in range(tasks)
                )
            )
        samples_ms.append((time.perf_counter() - started) * 1000.0)
        stop.set()
        await probe
    ordered = sorted(samples_ms)
    ordered_lag = sorted(lag_samples) or [0.0]
    return {
        "mode": mode,
        "tasks": tasks,
        "repeats": repeats,
        "p50_ms": round(statistics.median(ordered), 2),
        "p95_ms": round(ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))], 2),
        "max_ms": round(ordered[-1], 2),
        "throughput_tasks_per_s": round(
            tasks / (statistics.median(ordered) / 1000.0), 2
        ),
        "loop_lag_p95_ms": (
            round(ordered_lag[int(len(ordered_lag) * 0.95) - 1], 2)
            if len(ordered_lag) > 1
            else round(ordered_lag[0], 2)
        ),
        "loop_lag_max_ms": round(ordered_lag[-1], 2),
    }


async def _probe_loop(stop: asyncio.Event, samples: list[float]) -> None:
    """Sample event-loop scheduling lag while a workload runs.

    Deadline-based: even when synchronous work blocks the loop, the next
    wake-up records the full overshoot instead of exiting unmeasured.
    """
    interval = 0.005
    loop = asyncio.get_running_loop()
    expected = loop.time() + interval
    while True:
        await asyncio.sleep(max(0.0, expected - loop.time()))
        now = loop.time()
        samples.append(max(0.0, (now - expected) * 1000.0))
        expected = now + interval
        if stop.is_set():
            break


def _busy_kernel(iterations: int = 400_000) -> float:
    """Deterministic pure-Python CPU kernel used to measure pool scaling."""
    value = 0.0
    for index in range(iterations):
        value += (index % 7) * 0.5
    return value


async def main_async(args) -> list[dict]:
    allocation = resolve_cpu_allocation()
    capacity = {
        **allocation.health_snapshot(),
        "scanner_pool_workers": _SCANNER_CPU_WORKERS,
    }
    # Measure steady-state throughput: worker spawn/import cost is startup
    # cost, not scaling behavior, and would otherwise dominate the first run.
    await warm_scanner_cpu_executor()
    klines, trades = build_klines(), build_trades()
    results = []
    for mode in args.modes:
        results.append(await measure(mode, args.tasks, args.repeats, klines, trades))
    await asyncio.to_thread(shutdown_scanner_cpu_executor)
    return [{**capacity, **result} for result in results]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--tasks", type=int, default=32)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--modes", nargs="+", default=["inline", "pool"])
    args = parser.parse_args()
    for row in asyncio.run(main_async(args)):
        print(json.dumps(row, sort_keys=True))


if __name__ == "__main__":
    main()
