from datetime import datetime, timezone

import pytest

from aitos.exchange.orderbook import DepthUpdate, LocalOrderBook, OrderBookSequenceError
from aitos.models.market import OrderBookSnapshot


def snapshot(update_id: int) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=((100.0, 5.0), (99.0, 3.0)),
        asks=((101.0, 4.0), (102.0, 2.0)),
        last_update_id=update_id,
        timestamp=datetime.now(timezone.utc),
    )


def test_first_diff_bridges_rest_snapshot():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    # After seed, _awaiting_first_update is False; first update must have
    # previous_update_id == last_update_id to be accepted.
    result = book.apply(
        DepthUpdate(101, 102, 100, ((100.0, 7.0),), ((101.0, 0.0),), 1000)
    )
    assert result.last_update_id == 102
    assert result.bids[0] == (100.0, 7.0)
    assert result.asks[0] == (102.0, 2.0)


def test_subsequent_update_requires_pu_continuity():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    book.apply(DepthUpdate(101, 102, 100, (), (), 1000))
    book.apply(DepthUpdate(103, 103, 102, ((99.0, 0.0),), (), 1100))
    assert book.last_update_id == 103


def test_gap_is_rejected():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    with pytest.raises(OrderBookSequenceError):
        book.apply(DepthUpdate(105, 106, 104, (), (), 1000))


def test_chain_break_is_rejected():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    book.apply(DepthUpdate(101, 102, 100, (), (), 1000))
    with pytest.raises(OrderBookSequenceError):
        book.apply(DepthUpdate(103, 104, 999, (), (), 1100))


def test_zero_quantity_removes_price_level():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    result = book.apply(DepthUpdate(101, 102, 100, ((100.0, 0.0),), (), 1000))
    assert all(price != 100.0 for price, _ in result.bids)


def test_reduction_expiry_heap_expires_old_replenishment_evidence():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))

    book.apply(DepthUpdate(101, 101, 100, ((100.0, 2.0),), (), 1000))
    result = book.apply(DepthUpdate(102, 102, 101, ((100.0, 5.0),), (), 7000))

    assert result.depth_event["replenishment_qty"] == 0.0
    assert not book._recent_reductions
    assert not book._recent_reduction_expiry_heap


def test_ofi_scale_uses_nearest_price_levels_not_largest_quantities():
    bids = tuple(
        (float(price), 1000.0 if price == 100 else 1.0) for price in range(100, 121)
    )
    asks = tuple(
        (float(price), 1000.0 if price == 141 else 1.0) for price in range(121, 142)
    )
    book = LocalOrderBook("BTCUSDT")
    book.seed(
        OrderBookSnapshot(
            symbol="BTCUSDT",
            bids=bids,
            asks=asks,
            last_update_id=100,
            timestamp=datetime.now(timezone.utc),
        )
    )

    result = book.apply(DepthUpdate(101, 101, 100, (), (), 1000))

    assert result.depth_event["ofi_scale"] == 40.0

def test_best_bid_and_ask_cache_tracks_top_level_additions_and_removals():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))

    book.apply(
        DepthUpdate(
            101,
            101,
            100,
            ((100.5, 2.0),),
            ((100.75, 3.0),),
            1000,
        )
    )
    assert book._best_bid == 100.5
    assert book._best_ask == 100.75

    result = book.apply(
        DepthUpdate(
            102,
            102,
            101,
            ((100.5, 0.0),),
            ((100.75, 0.0),),
            1100,
        )
    )
    assert book._best_bid == 100.0
    assert book._best_ask == 101.0
    assert result.bids[0][0] == 100.0
    assert result.asks[0][0] == 101.0


def test_depth_update_does_not_scan_all_recent_reductions():
    class NoItemsDict(dict):
        def items(self):
            raise AssertionError("hot path must not scan every reduction level")

    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    book._recent_reductions = NoItemsDict()

    result = book.apply(DepthUpdate(101, 101, 100, (), (), 1000))

    assert result.last_update_id == 101

