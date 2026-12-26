from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import pytest

from aitos.exchange.managed_streams import ManagedOrderBookStream
from aitos.exchange.orderbook import DepthUpdate, LocalOrderBook
from aitos.market_data.gateway import MarketDataGateway
from aitos.market_data.runtime import CanonicalMarketDataRuntime
from aitos.market_data.venues import MarketType, Venue, VenueCapabilities
from aitos.models.market import OrderBookSnapshot


def _snapshot(update_id: int, levels: int) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=tuple((1000.0 - index, 1.0) for index in range(levels)),
        asks=tuple((1001.0 + index, 1.0) for index in range(levels)),
        last_update_id=update_id,
        timestamp=datetime.now(timezone.utc),
    )


class _DepthAdapter:
    venue = Venue.BINANCE
    market_type = MarketType.USD_M_FUTURES
    capabilities = VenueCapabilities(trades=True, order_book=True)

    def __init__(self, *, fail: bool = False) -> None:
        self.calls: list[tuple[str, int]] = []
        self.fail = fail

    async def fetch_order_book(self, symbol: str, limit: int = 20):
        self.calls.append((symbol, limit))
        if self.fail:
            raise RuntimeError("REST unavailable")
        return _snapshot(500, limit)


def _make_stream(
    adapter: _DepthAdapter, book: LocalOrderBook, levels: int
) -> ManagedOrderBookStream:
    stream = ManagedOrderBookStream.__new__(ManagedOrderBookStream)
    stream._adapter = adapter
    stream._levels = levels
    stream._snapshot_levels = levels
    stream._symbols = ["BTCUSDT"]
    stream._books = {"BTCUSDT": book}
    stream._bootstrap_retry_at = {}
    stream._bootstrap_backoff = {}
    stream._last_frame_timing = {}
    stream._reconnect_started_at_by_symbol = {}
    stream._reconnect_recovery_by_symbol = {}
    stream._reconnect_count = 0
    stream._lock = asyncio.Lock()
    return stream


def test_local_orderbook_depth_reduction_trims_existing_state_and_keeps_sequence():
    book = LocalOrderBook("BTCUSDT", max_levels=100)
    book.seed(_snapshot(100, 100))

    assert book.set_max_levels(20) is False

    assert book.max_levels == 20
    assert len(book._bids) == 20
    assert len(book._asks) == 20
    assert len(book._bid_price_index) == 20
    assert len(book._ask_price_index) == 20
    snapshot = book.snapshot()
    assert snapshot.bids == tuple((1000.0 - i, 1.0) for i in range(20))
    assert snapshot.asks == tuple((1001.0 + i, 1.0) for i in range(20))

    # The continuous diff chain remains usable on the trimmed book.
    snapshot = book.apply(DepthUpdate(101, 101, 100, ((1000.0, 3.0),), (), 1000))
    assert snapshot is not None
    assert snapshot.bids[0] == (1000.0, 3.0)
    assert len(snapshot.bids) == 20


def test_local_orderbook_depth_increase_requires_rebootstrap():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(_snapshot(100, 20))

    assert book.set_max_levels(100) is True

    assert book.max_levels == 100
    empty = LocalOrderBook("ETHUSDT", max_levels=20)
    assert empty.set_max_levels(100) is False


@pytest.mark.asyncio
async def test_managed_stream_depth_reduction_trims_books_without_rest_fetch():
    adapter = _DepthAdapter()
    book = LocalOrderBook("BTCUSDT", max_levels=100)
    book.seed(_snapshot(100, 100))
    stream = _make_stream(adapter, book, levels=100)

    assert await stream.update_levels(20) is True

    assert stream.levels == 20
    assert stream._books["BTCUSDT"] is book
    assert book.max_levels == 100
    assert book.output_levels == 20
    assert len(book._bids) == 100
    assert len(book._asks) == 100
    assert adapter.calls == []
    assert stream.forensics_snapshot()["levels"] == 20
    assert stream.forensics_snapshot()["books"]["BTCUSDT"]["max_levels"] == 100
    assert stream.forensics_snapshot()["books"]["BTCUSDT"]["output_levels"] == 20


@pytest.mark.asyncio
async def test_managed_stream_depth_increase_rebootstraps_at_new_limit():
    adapter = _DepthAdapter()
    old_book = LocalOrderBook("BTCUSDT", max_levels=20)
    old_book.seed(_snapshot(100, 20))
    stream = _make_stream(adapter, old_book, levels=20)

    assert await stream.update_levels(100) is True

    assert adapter.calls == [("BTCUSDT", 100)]
    assert stream.levels == 100
    new_book = stream._books["BTCUSDT"]
    assert new_book is not old_book
    assert new_book.max_levels == 100
    assert len(new_book.snapshot().bids) == 100
    assert len(new_book.snapshot().asks) == 100


@pytest.mark.asyncio
async def test_managed_stream_depth_increase_failure_keeps_prior_depth_and_books():
    adapter = _DepthAdapter(fail=True)
    old_book = LocalOrderBook("BTCUSDT", max_levels=20)
    old_book.seed(_snapshot(100, 20))
    stream = _make_stream(adapter, old_book, levels=20)

    assert await stream.update_levels(100) is False

    assert stream.levels == 20
    assert stream._books["BTCUSDT"] is old_book
    assert old_book.max_levels == 20
    assert len(old_book.snapshot().bids) == 20


class _NoopBus:
    async def publish(self, event):
        return None


class _FakeDepthStream:
    def __init__(self, applied: bool) -> None:
        self.applied = applied
        self.calls: list[int] = []

    async def update_levels(self, levels: int) -> bool:
        self.calls.append(levels)
        return self.applied


def _make_runtime() -> CanonicalMarketDataRuntime:
    adapter = _DepthAdapter()
    gateway = MarketDataGateway(
        venue="binance", market_type="usd_m_futures", publisher=_NoopBus().publish
    )
    return CanonicalMarketDataRuntime(
        adapter=adapter,
        market_bus=_NoopBus(),
        gateway=gateway,
        symbols=["BTCUSDT"],
        orderbook_levels=500,
        orderbook_fallback_levels=100,
    )


@pytest.mark.asyncio
async def test_runtime_depth_update_telemetry_only_advances_after_verified_apply():
    runtime = _make_runtime()
    runtime._stopped = False
    stream = _FakeDepthStream(applied=False)
    runtime._orderbook_stream = stream

    assert await runtime.update_orderbook_levels(100, reason="test") is False
    assert runtime.orderbook_levels == 500
    assert stream.calls == [100]

    stream.applied = True
    assert await runtime.update_orderbook_levels(100, reason="test") is True
    assert runtime.orderbook_levels == 100
    assert runtime.gateway is not None


@pytest.mark.asyncio
async def test_runtime_depth_fallback_is_marked_only_after_verified_apply():
    runtime = _make_runtime()
    runtime._stopped = False
    runtime.gateway.snapshot = lambda: {"queue": {"replaced_oldest": 150}}
    stream = _FakeDepthStream(applied=False)
    runtime._orderbook_stream = stream

    await runtime._adapt_orderbook_depth()
    assert runtime._depth_fallback_applied is False
    assert runtime.orderbook_levels == 500

    stream.applied = True
    await runtime._adapt_orderbook_depth()
    assert runtime._depth_fallback_applied is True
    assert runtime.orderbook_levels == 100


@pytest.mark.asyncio
async def test_managed_stream_bootstraps_deep_book_but_keeps_published_depth_bounded():
    adapter = _DepthAdapter()
    stream = ManagedOrderBookStream.__new__(ManagedOrderBookStream)
    stream._adapter = adapter
    stream._levels = 100
    stream._snapshot_levels = 1000
    stream._symbols = ["BTCUSDT"]
    stream._books = {}
    stream._bootstrap_retry_at = {}
    stream._bootstrap_backoff = {}
    stream._lock = asyncio.Lock()

    book = await stream._bootstrap_book("BTCUSDT")

    assert adapter.calls == [("BTCUSDT", 1000)]
    assert book is not None
    assert book.max_levels == 1000
    assert book.output_levels == 100
    assert len(book.snapshot().bids) == 100
    assert len(book.snapshot().asks) == 100
