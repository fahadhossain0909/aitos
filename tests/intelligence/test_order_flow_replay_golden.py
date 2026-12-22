from __future__ import annotations

import json
from dataclasses import replace
from datetime import timedelta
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


def _unique_repeated_trades(trades, count):
    """Repeat fixture values as distinct, ordered exchange trade events."""
    first_timestamp = trades[0].timestamp
    first_trade_id = max(trade.trade_id for trade in trades) + 1
    return [
        replace(
            trades[index % len(trades)],
            trade_id=first_trade_id + index,
            timestamp=first_timestamp + timedelta(microseconds=index),
        )
        for index in range(count)
    ]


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
        assert getattr(optimized, field) == pytest.approx(reference[field], abs=1e-9)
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


def test_authoritative_rebuild_recovers_after_trade_sequence_gap():
    _capture, trades = _captured_trades()
    recovered = trades[::2]
    engine = OrderFlowEngine(max_trades=500)

    features = engine.rebuild(recovered)
    reference = _reference_order_flow(recovered)

    assert features.trade_count == len(recovered)
    for field in (
        "buy_volume",
        "sell_volume",
        "delta",
        "cvd",
        "buy_ratio",
        "aggression",
        "imbalance",
        "vwap",
    ):
        assert getattr(features, field) == pytest.approx(reference[field], abs=1e-9)


def test_trade_correction_rebuilds_all_rolling_aggregates():
    _capture, trades = _captured_trades()
    engine = OrderFlowEngine(max_trades=500)
    engine.ingest_many(trades)
    original = trades[-3]
    replacement = replace(
        original,
        quantity=original.quantity * 1.75,
    )
    corrected = list(trades)
    corrected[-3] = replacement

    assert engine.replace_trade(original.trade_id, replacement)
    reference = _reference_order_flow(corrected)
    features = engine.snapshot()

    for field in (
        "buy_volume",
        "sell_volume",
        "delta",
        "cvd",
        "buy_ratio",
        "aggression",
        "imbalance",
        "vwap",
    ):
        assert getattr(features, field) == pytest.approx(reference[field], abs=1e-9)
    missing_trade = replace(replacement, trade_id=-1)
    assert not engine.replace_trade(-1, missing_trade)


def test_periodic_reconciliation_repairs_rolling_numeric_drift():
    _capture, trades = _captured_trades()
    repeated = _unique_repeated_trades(trades, 2050)
    engine = OrderFlowEngine(max_trades=100)
    engine.ingest_many(repeated)
    engine._cvd += 123.0
    engine._buy_volume += 61.5
    engine._notional_volume += 999.0

    features = engine.reconcile()
    reference = _reference_order_flow(repeated[-100:])

    for field in (
        "buy_volume",
        "sell_volume",
        "delta",
        "cvd",
        "buy_ratio",
        "aggression",
        "imbalance",
        "vwap",
    ):
        assert getattr(features, field) == pytest.approx(reference[field], abs=1e-9)


def test_rolling_window_automatically_reconciles_after_bounded_update_count():
    _capture, trades = _captured_trades()
    repeated = _unique_repeated_trades(trades, 2050)
    engine = OrderFlowEngine(max_trades=100)

    features = engine.ingest_many(repeated)
    reference = _reference_order_flow(repeated[-100:])

    assert engine._updates_since_reconcile == 2
    assert features.cvd == pytest.approx(reference["cvd"], abs=1e-9)
    assert features.vwap == pytest.approx(reference["vwap"], abs=1e-9)

def test_exact_duplicate_trade_delivery_is_idempotent():
    _capture, trades = _captured_trades()
    engine = OrderFlowEngine(max_trades=500)
    expected = engine.ingest_many(trades)
    actual = engine.ingest_many([trades[-1], trades[-1]])

    assert actual == expected
    assert len(engine.trades) == len(trades)


def test_conflicting_duplicate_trade_requires_explicit_correction():
    _capture, trades = _captured_trades()
    engine = OrderFlowEngine(max_trades=500)
    engine.ingest_many(trades)
    conflicting = replace(trades[-1], quantity=trades[-1].quantity * 2)

    with pytest.raises(ValueError, match="conflicting duplicate trade_id"):
        engine.ingest(conflicting)


def test_late_and_out_of_order_trade_batch_replay_is_canonical():
    _capture, trades = _captured_trades()
    shuffled = [trades[index] for index in (4, 1, 3, 0, 2, 5, 7, 6, 9, 8, 11, 10)]
    engine = OrderFlowEngine(max_trades=500)

    replayed = engine.replay(shuffled)
    reference = _reference_order_flow(trades)

    assert engine.trades == tuple(trades)
    assert replayed.trade_count == reference["trade_count"]
    assert replayed.cvd == pytest.approx(reference["cvd"], abs=1e-12)
    assert replayed.vwap == pytest.approx(reference["vwap"], abs=1e-9)
    assert replayed.direction == reference["direction"]


def test_replay_deduplicates_exact_retransmissions_before_ordering():
    _capture, trades = _captured_trades()
    retransmitted = [trades[3], trades[0], trades[3], *trades[1:]]
    engine = OrderFlowEngine(max_trades=500)

    features = engine.replay(retransmitted)
    reference = _reference_order_flow(trades)

    assert features.trade_count == len(trades)
    assert features.cvd == pytest.approx(reference["cvd"], abs=1e-12)
    assert features.direction == reference["direction"]


def test_replay_rejects_conflicting_versions_of_same_trade_id():
    _capture, trades = _captured_trades()
    conflicting = replace(trades[4], price=trades[4].price + 0.1)
    engine = OrderFlowEngine(max_trades=500)

    with pytest.raises(ValueError, match="conflicting duplicate trade_id"):
        engine.replay([*trades, conflicting])

