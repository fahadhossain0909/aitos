"""Exact-equality checks between deterministic replay and the pooled live path.

The paper runtime computes scanner/AMT/footprint feature bundles in a bounded
CPU process pool; replay computes them inline. Under identical inputs and
configuration, every discrete decision derived from those bundles must match
exactly. Float aggregates are compared with tight tolerance only where the
pool crosses a serialization boundary.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from aitos.intelligence.scanner_cpu import (
    compute_amt_footprint_features,
    compute_scanner_market_features,
    run_scanner_cpu,
    shutdown_scanner_cpu_executor,
    warm_scanner_cpu_executor,
)
from aitos.models.market import Kline, TradeSide, TradeTick

_FIXTURE = (
    Path(__file__).resolve().parents[1]
    / "fixtures"
    / "market_data"
    / "binance_btcusdt_trade_tail_2026-12-08.json"
)


def _captured_inputs() -> tuple[list[TradeTick], list[Kline]]:
    capture = json.loads(_FIXTURE.read_text(encoding="utf-8"))
    trades = [TradeTick.from_dict(event) for event in capture["events"]]
    # Aggregate captured trade prices into deterministic 1m bars for indicators.
    buckets: dict[int, list[float]] = {}
    first_minute = int(trades[0].timestamp.timestamp() // 60) * 60
    for trade in trades:
        minute = int(trade.timestamp.timestamp() // 60) * 60
        buckets.setdefault(minute, []).append(trade.price)
    klines = []
    for minute in sorted(buckets):
        prices = buckets[minute]
        open_time = datetime.fromtimestamp(minute, tz=timezone.utc)
        klines.append(
            Kline(
                symbol="BTCUSDT",
                timeframe="1m",
                open_time=open_time,
                close_time=open_time + timedelta(minutes=1),
                open=prices[0],
                high=max(prices),
                low=min(prices),
                close=prices[-1],
                volume=sum(
                    abs(trade.quantity)
                    for trade in trades
                    if int(trade.timestamp.timestamp() // 60) * 60 == minute
                ),
                quote_volume=0.0,
                trades_count=len(prices),
                taker_buy_volume=0.0,
                taker_buy_quote_volume=0.0,
            )
        )
    return trades, klines


def _amt_discrete(context, signals) -> tuple:
    return (
        str(context.state),
        str(context.day_type),
        str(context.value_migration),
        str(context.open_location),
        str(signals.bias),
    )


@pytest.mark.asyncio
async def test_pooled_live_feature_bundle_equals_deterministic_replay():
    trades, klines = _captured_inputs()
    inline = compute_scanner_market_features(klines, trades, 500)
    await warm_scanner_cpu_executor()
    try:
        pooled = await run_scanner_cpu(
            compute_scanner_market_features, klines, trades, 500
        )
    finally:
        await asyncio.to_thread(shutdown_scanner_cpu_executor)

    # Discrete classification must be exactly equal (no tolerance).
    assert str(inline[2]) == str(pooled[2])  # market regime
    assert inline[3] == pooled[3]  # market structure
    assert inline[4].direction == pooled[4].direction  # order-flow direction
    assert inline[4].trade_count == pooled[4].trade_count
    assert inline[4].delta == pytest.approx(pooled[4].delta, abs=1e-12)
    assert inline[5] == pytest.approx(pooled[5], abs=1e-12)  # candle CVD


@pytest.mark.asyncio
async def test_pooled_live_amt_and_footprint_equals_deterministic_replay():
    trades, klines = _captured_inputs()
    kwargs = (
        trades,
        klines,
        None,
        None,
        0.1,
        0.7,
        30,
        1.5,
        1.0,
        None,
    )
    inline_amt, inline_signals = compute_amt_footprint_features(*kwargs)
    await warm_scanner_cpu_executor()
    try:
        pooled_amt, pooled_signals = await run_scanner_cpu(
            compute_amt_footprint_features, *kwargs
        )
    finally:
        await asyncio.to_thread(shutdown_scanner_cpu_executor)

    assert _amt_discrete(inline_amt, inline_signals) == _amt_discrete(
        pooled_amt, pooled_signals
    )
    assert inline_signals == pooled_signals
    assert inline_amt.profile.poc == pytest.approx(pooled_amt.profile.poc, abs=1e-9)
    assert inline_amt.profile.vah == pytest.approx(pooled_amt.profile.vah, abs=1e-9)
    assert inline_amt.profile.val == pytest.approx(pooled_amt.profile.val, abs=1e-9)
