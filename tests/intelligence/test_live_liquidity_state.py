"""Tests for bounded structural liquidity snapshots in live state."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from aitos.intelligence.liquidity_intelligence import (
    LiquidityLevel,
    LiquiditySide,
    LiquiditySource,
)
from aitos.intelligence.live_state import LiveMarketStateStore


def _pool(level_id: str, symbol: str, price: float, strength: float) -> LiquidityLevel:
    return LiquidityLevel(
        level_id=level_id,
        symbol=symbol,
        side=LiquiditySide.SELL_SIDE,
        price=price,
        source=LiquiditySource.EQUAL_LOWS,
        timeframe="15m",
        strength=strength,
        touch_count=2,
    )


def test_live_state_stores_bounded_levels_and_filters_other_symbols():
    store = LiveMarketStateStore(max_liquidity_levels=1)
    selected = store.update_liquidity_levels(
        "BTCUSDT",
        [
            _pool("weak", "BTCUSDT", 99000.0, 40.0),
            _pool("strong", "BTCUSDT", 98500.0, 90.0),
            _pool("other", "ETHUSDT", 3000.0, 99.0),
        ],
    )
    snapshot = store.snapshot_model("BTCUSDT")
    assert [level.level_id for level in selected] == ["strong"]
    assert snapshot.liquidity_levels == selected


def test_live_state_expires_stale_structural_liquidity_levels():
    store = LiveMarketStateStore(liquidity_level_max_age_seconds=60)
    store.update_liquidity_levels(
        "BTCUSDT",
        [_pool("stale", "BTCUSDT", 99000.0, 80.0)],
        updated_at=datetime.now(timezone.utc) - timedelta(minutes=2),
    )
    assert store.snapshot_model("BTCUSDT").liquidity_levels == ()


def test_live_state_empty_update_clears_previous_levels():
    store = LiveMarketStateStore()
    store.update_liquidity_levels("BTCUSDT", [_pool("pool", "BTCUSDT", 99000.0, 80.0)])
    store.update_liquidity_levels("BTCUSDT", [])
    assert store.snapshot_model("BTCUSDT").liquidity_levels == ()


def test_live_state_duplicate_and_late_trade_replays_do_not_mutate_cursor():
    from aitos.models.market import TradeSide, TradeTick

    store = LiveMarketStateStore()
    now = datetime.now(timezone.utc)
    current = TradeTick(
        symbol="BTCUSDT",
        trade_id=100,
        price=100.0,
        quantity=2.0,
        side=TradeSide.BUY,
        timestamp=now - timedelta(seconds=1),
    )
    duplicate = current
    late = TradeTick(
        symbol="BTCUSDT",
        trade_id=101,
        price=99.0,
        quantity=5.0,
        side=TradeSide.SELL,
        is_buyer_maker=True,
        timestamp=now - timedelta(seconds=2),
    )

    first = store.on_trade(current)
    assert store.on_trade(duplicate) == first
    assert store.on_trade(late) == first
    assert store.snapshot_model("BTCUSDT").trade_count == 1
    assert store.trades["BTCUSDT"][-1] == current


def test_live_state_explicit_trade_correction_rebuilds_flow_snapshot():
    from aitos.models.market import TradeSide, TradeTick

    store = LiveMarketStateStore()
    now = datetime.now(timezone.utc)
    first = TradeTick(
        symbol="BTCUSDT",
        trade_id=200,
        price=100.0,
        quantity=1.0,
        side=TradeSide.BUY,
        timestamp=now - timedelta(seconds=2),
    )
    corrected = TradeTick(
        symbol="BTCUSDT",
        trade_id=200,
        price=100.5,
        quantity=3.0,
        side=TradeSide.SELL,
        is_buyer_maker=True,
        timestamp=first.timestamp,
    )
    store.on_trade(first)

    assert store.replace_trade("BTCUSDT", 200, corrected) is True
    state = store.snapshot_model("BTCUSDT")
    assert state.trade_count == 1
    assert store.trades["BTCUSDT"][-1] == corrected
    assert state.order_flow is not None
    assert state.order_flow.sell_volume == 3.0
    assert state.order_flow.buy_volume == 0.0
    missing = replace(corrected, trade_id=999)
    assert store.replace_trade("BTCUSDT", 999, missing) is False
    with pytest.raises(ValueError, match="replacement trade_id"):
        store.replace_trade("BTCUSDT", 200, missing)
