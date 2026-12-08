from __future__ import annotations

from datetime import datetime, timezone

import pytest

from aitos.exchange.orderbook import DepthUpdate, LocalOrderBook, OrderBookSequenceError
from aitos.models.market import OrderBookSnapshot


def snap(update_id: int) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=((100.0, 5.0), (99.0, 3.0)),
        asks=((101.0, 4.0), (102.0, 2.0)),
        last_update_id=update_id,
        timestamp=datetime.now(timezone.utc),
    )


def test_stale_update_is_ignored_without_mutating_sequence():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snap(100))
    book.apply(DepthUpdate(101, 102, 100, ((100.0, 7.0),), (), 1000))
    # Stale update (final_update_id <= last_update_id) returns None silently.
    result = book.apply(DepthUpdate(90, 100, 0, ((100.0, 1.0),), (), 900))
    assert result is None
    assert book.last_update_id == 102
    assert book.snapshot().bids[0] == (100.0, 7.0)


def test_valid_multi_update_chain_replays_in_order():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snap(200))
    updates = [
        DepthUpdate(201, 202, 200, ((100.0, 6.0),), (), 1000),
        DepthUpdate(203, 204, 202, ((99.0, 4.0),), (), 1100),
        DepthUpdate(205, 205, 204, ((98.0, 2.0),), (), 1200),
    ]
    for update in updates:
        book.apply(update)
    assert book.last_update_id == 205
    assert (98.0, 2.0) in book.snapshot().bids


def test_pu_is_authoritative_even_when_first_update_id_jumps():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snap(200))
    book.apply(DepthUpdate(201, 202, 200, (), (), 1000))
    # Binance's `pu` links the event to the previously applied event. The
    # first ID may span a range, so continuity must not be rejected solely
    # because U is greater than local+1 when pu is correct.
    result = book.apply(DepthUpdate(203, 205, 202, ((100.0, 6.0),), (), 1100))
    assert result.last_update_id == 205
    assert result.bids[0] == (100.0, 6.0)


def test_gap_requires_resync_before_new_updates_can_be_applied():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snap(300))
    with pytest.raises(OrderBookSequenceError):
        book.apply(DepthUpdate(305, 306, 304, (), (), 1000))
    book.seed(snap(306))
    result = book.apply(DepthUpdate(307, 308, 306, ((100.0, 8.0),), (), 1100))
    assert result.last_update_id == 308
    assert result.bids[0] == (100.0, 8.0)


def test_chain_break_after_reconnect_is_rejected():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snap(400))
    book.apply(DepthUpdate(401, 402, 400, (), (), 1000))
    with pytest.raises(OrderBookSequenceError):
        book.apply(DepthUpdate(403, 404, 123, (), (), 1100))


def test_reseed_clears_old_levels():
    book = LocalOrderBook("BTCUSDT")
    book.seed(snap(500))
    book.apply(DepthUpdate(501, 502, 500, ((98.0, 9.0),), (), 1000))
    book.seed(snap(600))
    result = book.apply(DepthUpdate(601, 602, 600, (), (), 1100))
    assert result.last_update_id == 602
    assert all(price != 98.0 for price, _ in result.bids)


@pytest.mark.asyncio
async def test_websocket_reconnect_invalidates_pre_disconnect_book_state():
    import asyncio

    from aitos.exchange.managed_streams import ManagedOrderBookStream

    class ReconnectThenBlock:
        def __init__(self):
            self.calls = 0
            self.block = asyncio.Event()

        async def __anext__(self):
            self.calls += 1
            if self.calls == 1:
                return None, "__reconnect__"
            await self.block.wait()
            raise StopAsyncIteration

    stream = ManagedOrderBookStream.__new__(ManagedOrderBookStream)
    stream._adapter = object()
    stream._levels = 20
    stream._symbols = ["BTCUSDT"]
    stream._books = {"BTCUSDT": LocalOrderBook("BTCUSDT")}
    stream._books["BTCUSDT"].seed(snap(700))
    stream._bootstrap_retry_at = {"BTCUSDT": 0.0}
    stream._bootstrap_backoff = {"BTCUSDT": 2.0}
    stream._last_frame_timing = {}
    stream._reconnect_started_at_by_symbol = {}
    stream._reconnect_recovery_by_symbol = {}
    stream._reconnect_count = 0
    stream._lock = asyncio.Lock()
    stream._stream_set = ReconnectThenBlock()

    task = asyncio.create_task(stream.__anext__())
    try:
        for _ in range(50):
            if stream._reconnect_count:
                break
            await asyncio.sleep(0.01)
        assert stream._reconnect_count == 1
        assert stream._books == {}
        assert stream._bootstrap_retry_at == {}
        assert stream._bootstrap_backoff == {}
        assert "BTCUSDT" in stream._reconnect_started_at_by_symbol
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def test_orderbook_snapshot_price_index_stays_consistent_after_updates_and_pruning():
    bids = tuple((1000.0 - index, 1.0) for index in range(20))
    asks = tuple((1001.0 + index, 1.0) for index in range(20))
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(
        OrderBookSnapshot(
            symbol="BTCUSDT",
            bids=bids,
            asks=asks,
            last_update_id=800,
            timestamp=datetime.now(timezone.utc),
        )
    )

    bid_updates = tuple((1100.0 + index, 2.0) for index in range(10))
    ask_updates = tuple((900.0 + index, 2.0) for index in range(10))
    snapshot = book.apply(DepthUpdate(801, 801, 800, bid_updates, ask_updates, 1000))

    assert snapshot is not None
    assert snapshot.bids == tuple(
        sorted(book._bids.items(), key=lambda item: item[0], reverse=True)[:20]
    )
    assert snapshot.asks == tuple(
        sorted(book._asks.items(), key=lambda item: item[0])[:20]
    )
    assert len(book._bid_price_index) == len(book._bids)
    assert len(book._ask_price_index) == len(book._asks)
    assert book._bid_price_index == sorted(-price for price in book._bids)
    assert book._ask_price_index == sorted(book._asks)



@pytest.mark.asyncio
async def test_binance_managed_book_reseeds_and_records_recovery_after_reconnect():
    import asyncio

    from aitos.exchange.managed_streams import ManagedOrderBookStream

    class Adapter:
        async def fetch_order_book(self, symbol, limit):
            assert symbol == "BTCUSDT"
            assert limit == 20
            return snap(700)

    class ReconnectThenDiff:
        def __init__(self):
            self.calls = 0

        async def __anext__(self):
            self.calls += 1
            if self.calls == 1:
                return None, "__reconnect__"
            return (
                {
                    "U": 701,
                    "u": 701,
                    "pu": 700,
                    "b": [["100.0", "8.0"]],
                    "a": [],
                    "E": 1_000,
                },
                "btcusdt@depth@100ms",
            )

    stream = ManagedOrderBookStream.__new__(ManagedOrderBookStream)
    stream._adapter = Adapter()
    stream._levels = 20
    stream._symbols = ["BTCUSDT"]
    stream._books = {"BTCUSDT": LocalOrderBook("BTCUSDT")}
    stream._books["BTCUSDT"].seed(snap(650))
    stream._bootstrap_retry_at = {}
    stream._bootstrap_backoff = {}
    stream._last_frame_timing = {}
    stream._reconnect_started_at_by_symbol = {}
    stream._reconnect_recovery_by_symbol = {}
    stream._reconnect_count = 0
    stream._lock = asyncio.Lock()
    stream._stream_set = ReconnectThenDiff()

    recovered = await asyncio.wait_for(stream.__anext__(), timeout=1.0)

    assert recovered.last_update_id == 701
    assert recovered.bids[0] == (100.0, 8.0)
    evidence = stream.forensics_snapshot()
    assert evidence["reconnect_count"] == 1
    assert evidence["reconnect_recovery_by_symbol"]["BTCUSDT"]["count"] == 1
    assert evidence["reconnect_recovery_by_symbol"]["BTCUSDT"]["pending"] is False
