from datetime import datetime, timezone

import pytest

from aitos.intelligence.order_flow_engine import OrderFlowEngine
from aitos.models.market import TradeSide, TradeTick


def trade(i, price, qty, side, maker=False):
    return TradeTick(
        symbol="BTCUSDT",
        trade_id=i,
        price=price,
        quantity=qty,
        side=side,
        is_buyer_maker=maker,
        timestamp=datetime.now(timezone.utc),
    )


def test_live_and_batch_paths_produce_same_features():
    trades = [
        trade(1, 100.0, 2.0, TradeSide.BUY),
        trade(2, 101.0, 1.0, TradeSide.SELL, maker=True),
        trade(3, 102.0, 3.0, TradeSide.BUY),
    ]
    live = OrderFlowEngine()
    for t in trades:
        live.ingest(t)
    batch = OrderFlowEngine()
    batch.ingest_many(trades)
    assert live.features() == batch.features()


def test_delta_cvd_and_direction():
    engine = OrderFlowEngine()
    engine.ingest(trade(1, 100, 4, TradeSide.BUY))
    engine.ingest(trade(2, 100, 1, TradeSide.SELL, maker=True))
    f = engine.features()
    assert f.delta == 3
    assert f.cvd == 3
    assert f.direction == "long"
    assert f.buy_ratio == 0.8


def test_empty_engine_is_neutral():
    f = OrderFlowEngine().features()
    assert f.trade_count == 0
    assert f.direction == "neutral"
    assert f.imbalance == 5.0


def test_window_is_bounded():
    engine = OrderFlowEngine(max_trades=2)
    engine.ingest(trade(1, 100, 1, TradeSide.BUY))
    engine.ingest(trade(2, 101, 1, TradeSide.BUY))
    engine.ingest(trade(3, 102, 1, TradeSide.SELL, maker=True))
    assert engine.features().trade_count == 2


def test_cvd_is_bounded_to_the_same_window_as_rolling_trades():
    engine = OrderFlowEngine(max_trades=2)
    engine.ingest(trade(1, 100.0, 1.0, TradeSide.BUY))
    engine.ingest(trade(2, 100.0, 1.0, TradeSide.BUY))
    engine.ingest(trade(3, 100.0, 1.0, TradeSide.SELL, maker=True))
    assert len(engine.trades) == 2
    assert engine.snapshot().cvd == 0.0


def test_ingest_many_computes_features_once_for_the_whole_batch(monkeypatch):
    engine = OrderFlowEngine(max_trades=5000)
    calls = 0
    original = engine.features

    def counted_features():
        nonlocal calls
        calls += 1
        return original()

    monkeypatch.setattr(engine, "features", counted_features)
    batch = [
        trade(
            index,
            100.0 + (index % 11) * 0.1,
            0.01 + (index % 7) * 0.005,
            TradeSide.BUY if index % 2 else TradeSide.SELL,
            maker=index % 2 == 0,
        )
        for index in range(5000)
    ]

    result = engine.ingest_many(batch)

    assert calls == 1
    assert result.trade_count == 5000


def test_incremental_rolling_aggregates_match_reference_window_after_eviction():
    from aitos.intelligence.order_flow import (
        aggression_ratio,
        buy_volume_ratio,
        delta,
        imbalance_score,
    )

    engine = OrderFlowEngine(max_trades=17)
    inputs = [
        trade(
            index,
            100.0 + (index % 5) * 0.25,
            0.001 * (index + 1),
            TradeSide.BUY if index % 3 else TradeSide.SELL,
            maker=index % 3 == 0,
        )
        for index in range(100)
    ]
    for current in inputs:
        engine.ingest(current)
        window = engine.trades
        features = engine.features()
        buy = sum(
            abs(item.quantity) for item in window if OrderFlowEngine._signed(item) > 0
        )
        sell = sum(
            abs(item.quantity) for item in window if OrderFlowEngine._signed(item) < 0
        )
        total = buy + sell

        assert features.buy_volume == pytest.approx(buy, rel=1e-10, abs=1e-12)
        assert features.sell_volume == pytest.approx(sell, rel=1e-10, abs=1e-12)
        assert features.delta == pytest.approx(delta(window), rel=1e-10, abs=1e-12)
        assert features.buy_ratio == pytest.approx(
            buy_volume_ratio(window), rel=1e-10, abs=1e-12
        )
        assert features.aggression == pytest.approx(
            aggression_ratio(window), rel=1e-10, abs=1e-12
        )
        assert features.imbalance == pytest.approx(
            imbalance_score(window), rel=1e-10, abs=1e-12
        )
        expected_vwap = (
            sum(item.price * abs(item.quantity) for item in window) / total
            if total
            else window[-1].price
        )
        assert features.vwap == pytest.approx(expected_vwap, rel=1e-10, abs=1e-12)



def test_duplicate_trade_delivery_is_idempotent():
    event = trade(10, 100.0, 2.0, TradeSide.BUY)
    engine = OrderFlowEngine()

    first = engine.ingest(event)
    duplicate = engine.ingest(event)

    assert duplicate == first
    assert engine.trades == (event,)
    assert engine.snapshot().trade_count == 1


def test_conflicting_duplicate_requires_explicit_correction():
    from dataclasses import replace

    engine = OrderFlowEngine()
    original = trade(11, 100.0, 2.0, TradeSide.BUY)
    engine.ingest(original)

    with pytest.raises(ValueError, match="conflicting duplicate"):
        engine.ingest(replace(original, quantity=3.0))


def test_live_incremental_ingest_rejects_late_out_of_order_event():
    from datetime import timedelta

    start = datetime.now(timezone.utc)
    first = TradeTick(
        symbol="BTCUSDT",
        trade_id=20,
        price=100.0,
        quantity=1.0,
        side=TradeSide.BUY,
        timestamp=start,
    )
    third = TradeTick(
        symbol="BTCUSDT",
        trade_id=22,
        price=102.0,
        quantity=1.0,
        side=TradeSide.BUY,
        timestamp=start + timedelta(seconds=2),
    )
    late = TradeTick(
        symbol="BTCUSDT",
        trade_id=21,
        price=101.0,
        quantity=1.0,
        side=TradeSide.SELL,
        is_buyer_maker=True,
        timestamp=start + timedelta(seconds=1),
    )
    engine = OrderFlowEngine()
    engine.ingest(first)
    engine.ingest(third)

    with pytest.raises(ValueError, match="out-of-order"):
        engine.ingest(late)


def test_replay_sorts_late_events_and_deduplicates_identical_deliveries():
    from datetime import timedelta

    start = datetime.now(timezone.utc)
    ordered = [
        TradeTick(
            symbol="BTCUSDT",
            trade_id=index,
            price=100.0 + index,
            quantity=0.1 * index,
            side=TradeSide.BUY if index != 2 else TradeSide.SELL,
            is_buyer_maker=index == 2,
            timestamp=start + timedelta(seconds=index),
        )
        for index in (1, 2, 3)
    ]
    replay = OrderFlowEngine()
    replayed = replay.replay([ordered[2], ordered[0], ordered[1], ordered[1]])
    reference = OrderFlowEngine()
    expected = reference.replay(ordered)

    assert replay.trades == tuple(ordered)
    assert replayed == expected
    assert replayed.trade_count == 3


def test_source_correction_replay_matches_fresh_authoritative_rebuild():
    from dataclasses import replace

    events = [
        trade(31, 100.0, 1.0, TradeSide.BUY),
        trade(32, 101.0, 2.0, TradeSide.SELL, maker=True),
        trade(33, 102.0, 1.5, TradeSide.BUY),
    ]
    corrected = replace(events[1], price=100.5, quantity=2.5)
    incremental = OrderFlowEngine()
    incremental.replay(events)

    assert incremental.replace_trade(32, corrected) is True

    reference = OrderFlowEngine()
    expected = reference.replay([events[0], corrected, events[2]])
    assert incremental.trades == (events[0], corrected, events[2])
    assert incremental.snapshot() == expected
    assert incremental.replace_trade(999, trade(999, 1.0, 1.0, TradeSide.BUY)) is False
