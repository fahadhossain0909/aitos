from __future__ import annotations

import json
from pathlib import Path

import pytest

from aitos.intelligence.order_flow_engine import OrderFlowEngine
from aitos.models.market import TradeTick


_FIXTURE = (
    Path(__file__).resolve().parents[1]
    / "fixtures"
    / "market_data"
    / "binance_btcusdt_trade_tail_2026-12-08.json"
)


def _captured_trades():
    capture = json.loads(_FIXTURE.read_text(encoding="utf-8"))
    assert capture["capture_metadata"]["sample_kind"] == "bounded_persisted_tail"
    events = capture["events"]
    assert len({event["trade_id"] for event in events}) == len(events)
    assert events == sorted(
        events, key=lambda event: (event["timestamp"], event["trade_id"])
    )
    return capture, [TradeTick.from_dict(event) for event in events]


def _assert_golden(features, golden):
    assert features.trade_count == golden["trade_count"]
    assert features.buy_volume == pytest.approx(golden["buy_volume"], abs=1e-12)
    assert features.sell_volume == pytest.approx(golden["sell_volume"], abs=1e-12)
    assert features.delta == pytest.approx(golden["delta"], abs=1e-12)
    assert features.cvd == pytest.approx(golden["cvd"], abs=1e-12)
    assert features.buy_ratio == pytest.approx(golden["buy_ratio"], abs=1e-12)
    assert features.aggression == pytest.approx(golden["aggression"], abs=1e-12)
    assert features.imbalance == pytest.approx(golden["imbalance"], abs=1e-12)
    assert features.vwap == pytest.approx(golden["vwap"], abs=1e-9)
    assert features.last_price == pytest.approx(golden["last_price"], abs=1e-12)
    assert features.direction == golden["direction"]


def _reference_order_flow(trades):
    buy_volume = sum(
        abs(trade.quantity)
        for trade in trades
        if not trade.is_buyer_maker and trade.side.value != "sell"
    )
    sell_volume = sum(
        abs(trade.quantity)
        for trade in trades
        if trade.is_buyer_maker or trade.side.value == "sell"
    )
    total_volume = buy_volume + sell_volume
    delta = buy_volume - sell_volume
    buy_ratio = buy_volume / total_volume if total_volume else 0.5
    aggression = round(abs(delta) / total_volume, 4) if total_volume else 0.0
    return {
        "trade_count": len(trades),
        "buy_volume": buy_volume,
        "sell_volume": sell_volume,
        "delta": delta,
        "cvd": delta,
        "buy_ratio": buy_ratio,
        "aggression": aggression,
        "imbalance": round(aggression * 10.0, 2),
        "vwap": (
            sum(trade.price * abs(trade.quantity) for trade in trades) / total_volume
            if total_volume
            else 0.0
        ),
        "last_price": trades[-1].price if trades else 0.0,
        "direction": (
            "long" if buy_ratio > 0.55 else "short" if buy_ratio < 0.45 else "neutral"
        ),
    }


def test_captured_binance_trade_tail_matches_order_flow_golden():
    capture, trades = _captured_trades()

    features = OrderFlowEngine(max_trades=500).ingest_many(trades)

    _assert_golden(features, capture["golden"])


def test_live_incremental_and_batch_replay_are_equivalent_on_captured_trades():
    capture, trades = _captured_trades()
    batch_features = OrderFlowEngine(max_trades=500).ingest_many(trades)
    live_engine = OrderFlowEngine(max_trades=500)
    for trade in trades:
        live_engine.ingest(trade)

    _assert_golden(batch_features, capture["golden"])
    _assert_golden(live_engine.snapshot(), capture["golden"])


def test_optimized_order_flow_matches_independent_reference_on_captured_window():
    _capture, trades = _captured_trades()
    reference = _reference_order_flow(trades)
    optimized = OrderFlowEngine(max_trades=500).ingest_many(trades)

    for field in (
        "buy_volume",
        "sell_volume",
        "delta",
        "cvd",
        "buy_ratio",
        "aggression",
        "imbalance",
        "vwap",
        "last_price",
    ):
        assert getattr(optimized, field) == pytest.approx(
            reference[field], abs=1e-9
        )
    assert optimized.trade_count == reference["trade_count"]
    assert optimized.direction == reference["direction"]


def test_rolling_window_eviction_matches_reference_on_captured_trades():
    _capture, trades = _captured_trades()
    window = trades[-5:]
    reference = _reference_order_flow(window)
    optimized = OrderFlowEngine(max_trades=5).ingest_many(trades)

    assert optimized.trade_count == 5
    assert optimized.delta == pytest.approx(reference["delta"], abs=1e-12)
    assert optimized.cvd == pytest.approx(reference["cvd"], abs=1e-12)
    assert optimized.buy_volume == pytest.approx(reference["buy_volume"], abs=1e-12)
    assert optimized.sell_volume == pytest.approx(reference["sell_volume"], abs=1e-12)
    assert optimized.direction == reference["direction"]
