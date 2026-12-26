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


def test_sequence_gap_recovery_reseeds_and_resumes_contiguous_replay():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    book.apply(DepthUpdate(101, 102, 100, (), (), 1000))

    with pytest.raises(OrderBookSequenceError):
        book.apply(DepthUpdate(103, 104, 999, (), (), 1100))

    book.seed(snapshot(104))
    recovered = book.apply(DepthUpdate(105, 106, 104, ((100.0, 8.0),), (), 1200))

    assert recovered is not None
    assert recovered.last_update_id == 106
    assert recovered.bids[0] == (100.0, 8.0)
    assert book.forensics_snapshot()["sequence_gap_count"] == 1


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


def test_order_book_retains_bounded_top_depth_under_new_tail_prices():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(snapshot(100))
    bids = tuple((float(price), 1.0) for price in range(101, 131))
    asks = tuple((float(price), 1.0) for price in range(102, 132))

    result = book.apply(DepthUpdate(101, 101, 100, bids, asks, 1000))

    assert len(book._bids) <= book._retention_limit
    assert len(book._asks) <= book._retention_limit
    assert len(result.bids) == 20
    assert len(result.asks) == 20
    assert result.bids[0] == (130.0, 1.0)
    assert result.asks[0] == (101.0, 4.0)
    assert book.forensics_snapshot()["pruned_bid_levels"] > 0
    assert book.forensics_snapshot()["pruned_ask_levels"] > 0


def test_truncated_book_requests_rest_rebootstrap_before_depth_becomes_incomplete():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    initial = OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=tuple((float(price), 1.0) for price in range(100, 80, -1)),
        asks=tuple((float(price), 1.0) for price in range(101, 121)),
        last_update_id=100,
        timestamp=datetime.now(timezone.utc),
    )
    book.seed(initial)

    book.apply(
        DepthUpdate(
            101,
            101,
            100,
            tuple((float(price), 1.0) for price in range(80, 71, -1)),
            tuple((float(price), 1.0) for price in range(121, 130)),
            1000,
        )
    )

    assert book._bids_depth_truncated is True
    assert book._asks_depth_truncated is True
    with pytest.raises(OrderBookSequenceError, match="fresh REST bootstrap"):
        book.apply(DepthUpdate(102, 102, 101, ((81.0, 0.0),), (), 1100))
    assert book.forensics_snapshot()["depth_truncations"] == 1


def test_orderbook_apply_exposes_per_stage_thread_cpu_and_wall_timings():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))

    book.apply(DepthUpdate(101, 101, 100, ((100.5, 2.0),), ((101.5, 3.0),), 1000))
    metrics = book.forensics_snapshot()

    for key in (
        "last_apply_seconds",
        "last_apply_thread_cpu_seconds",
        "last_depth_event_seconds",
        "last_depth_event_thread_cpu_seconds",
        "last_bid_update_seconds",
        "last_bid_update_thread_cpu_seconds",
        "last_ask_update_seconds",
        "last_ask_update_thread_cpu_seconds",
        "last_snapshot_call_seconds",
        "last_snapshot_call_thread_cpu_seconds",
        "last_snapshot_seconds",
        "last_snapshot_thread_cpu_seconds",
        "last_bid_sort_seconds",
        "last_bid_sort_thread_cpu_seconds",
        "last_ask_sort_seconds",
        "last_ask_sort_thread_cpu_seconds",
    ):
        assert metrics[key] >= 0.0


def test_duplicate_depth_update_is_ignored_idempotently():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    update = DepthUpdate(101, 102, 100, ((100.0, 7.0),), (), 1000)

    first = book.apply(update)
    duplicate = book.apply(update)

    assert first is not None
    assert duplicate is None
    assert book.last_update_id == 102
    assert book.snapshot().bids[0] == (100.0, 7.0)
    assert book.forensics_snapshot()["stale_updates"] == 1


def test_older_out_of_order_depth_update_is_discarded_without_rollback():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snapshot(100))
    book.apply(DepthUpdate(101, 102, 100, ((100.0, 7.0),), (), 1000))

    stale = book.apply(DepthUpdate(101, 101, 100, ((100.0, 1.0),), (), 900))

    assert stale is None
    assert book.last_update_id == 102
    assert book.snapshot().bids[0] == (100.0, 7.0)
    assert book.forensics_snapshot()["stale_updates"] == 1



def test_deep_rest_snapshot_preserves_top_output_depth_after_tail_pruning():
    bids = tuple((1000.0 - index, 1.0) for index in range(1000))
    asks = tuple((2000.0 + index, 1.0) for index in range(1000))
    book = LocalOrderBook("BTCUSDT", max_levels=1000, output_levels=100)
    book.seed(
        OrderBookSnapshot(
            symbol="BTCUSDT",
            bids=bids,
            asks=asks,
            last_update_id=100,
            timestamp=datetime.now(timezone.utc),
        )
    )

    added = tuple((1001.0 + index, 1.0) for index in range(251))
    snapshot = book.apply(DepthUpdate(101, 101, 100, added, (), 1000))

    assert snapshot is not None
    assert book._bids_depth_truncated is True
    assert len(book._bids) == 1000
    assert len(snapshot.bids) == 100
    assert book.forensics_snapshot()["max_levels"] == 1000
    assert book.forensics_snapshot()["output_levels"] == 100

    # Pruning the REST snapshot tail does not invalidate the published top 100
    # until the retained known levels themselves fall below the requested depth.
    best_levels = tuple((-key, 0.0) for key in book._bid_price_index[:901])
    with pytest.raises(OrderBookSequenceError, match="fresh REST bootstrap"):
        book.apply(DepthUpdate(102, 102, 101, best_levels, (), 1100))


def test_published_depth_can_increase_within_unpruned_retained_snapshot():
    book = LocalOrderBook("BTCUSDT", max_levels=1000, output_levels=100)
    book.seed(
        OrderBookSnapshot(
            symbol="BTCUSDT",
            bids=tuple((1000.0 - index, 1.0) for index in range(1000)),
            asks=tuple((2000.0 + index, 1.0) for index in range(1000)),
            last_update_id=100,
            timestamp=datetime.now(timezone.utc),
        )
    )

    assert book.set_output_levels(500) is False
    assert book.output_levels == 500
    assert len(book.snapshot().bids) == 500
    assert len(book.snapshot().asks) == 500
