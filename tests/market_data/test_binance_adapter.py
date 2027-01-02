from datetime import datetime, timezone

import pytest

from aitos.market_data.binance_adapter import BinanceCanonicalMarketDataAdapter
from aitos.market_data.contracts import MarketEventType, MarketSource
from aitos.models.market import OrderBookSnapshot, TradeTick


class FakeExchange:
    async def fetch_exchange_info(self, symbols=None):
        return ["BTCUSDT"]

    async def stream_trades(self, symbols):
        yield TradeTick(
            symbol=symbols[0],
            price=100.0,
            quantity=1.0,
            timestamp=datetime.now(timezone.utc),
            trade_id=1,
            is_buyer_maker=False,
        )

    async def stream_order_book(self, symbols, levels=20):
        yield OrderBookSnapshot(
            symbol=symbols[0],
            bids=[(99.0, 2.0)],
            asks=[(101.0, 2.0)],
            timestamp=datetime.now(timezone.utc),
            last_update_id=7,
        )

    async def fetch_recent_trades(self, symbol, limit=500):
        return []

    async def fetch_order_book(self, symbol, limit=50):
        return OrderBookSnapshot(
            symbol=symbol,
            bids=[(99.0, 2.0)],
            asks=[(101.0, 2.0)],
            timestamp=datetime.now(timezone.utc),
            last_update_id=8,
        )


@pytest.mark.asyncio
async def test_trade_stream_is_canonical():
    adapter = BinanceCanonicalMarketDataAdapter(FakeExchange())
    event = await anext(adapter.stream_trades(["BTCUSDT"]))
    assert event.event_type is MarketEventType.TRADE
    assert event.source is MarketSource.WEBSOCKET
    assert event.market_type == "usd_m_futures"
    assert event.venue == "binance"


@pytest.mark.asyncio
async def test_book_stream_is_canonical():
    adapter = BinanceCanonicalMarketDataAdapter(FakeExchange())
    stream = adapter.stream_order_books(["BTCUSDT"])

    seed_event = await anext(stream)
    assert seed_event.event_type is MarketEventType.BOOK_SNAPSHOT
    assert seed_event.source is MarketSource.REST

    live_event = await anext(stream)
    assert live_event.event_type is MarketEventType.BOOK_SNAPSHOT
    assert live_event.source is MarketSource.WEBSOCKET


@pytest.mark.asyncio
async def test_rest_recovery_is_explicitly_rest():
    adapter = BinanceCanonicalMarketDataAdapter(FakeExchange())
    event = await adapter.recover_order_book("BTCUSDT")
    assert event.source is MarketSource.REST


def test_managed_orderbook_wrapper_exposes_recovery_diagnostics():
    from aitos.market_data.binance_adapter import _ManagedCanonicalOrderBookStream

    class FakeRawStream:
        def forensics_snapshot(self):
            return {
                "reconnect_count": 2,
                "reconnect_recovery_by_symbol": {
                    "BTCUSDT": {"pending": False, "count": 2}
                },
            }

    adapter = BinanceCanonicalMarketDataAdapter(FakeExchange())
    wrapper = _ManagedCanonicalOrderBookStream(adapter, FakeRawStream())

    diagnostics = wrapper.forensics_snapshot()

    assert diagnostics["reconnect_count"] == 2
    assert diagnostics["reconnect_recovery_by_symbol"]["BTCUSDT"]["pending"] is False


@pytest.mark.asyncio
async def test_managed_orderbook_uses_separate_configured_snapshot_depth(monkeypatch):
    class ManagedExchange(FakeExchange):
        def stream_order_book_managed(self, symbols, levels=20, snapshot_levels=None):
            self.managed_args = (symbols, levels, snapshot_levels)
            return object()

    monkeypatch.setenv("AITOS_LIVE_ORDERBOOK_SNAPSHOT_LEVELS", "1000")
    exchange = ManagedExchange()
    adapter = BinanceCanonicalMarketDataAdapter(exchange)

    await adapter.stream_order_books_managed(["BTCUSDT"], levels=100)

    assert exchange.managed_args == (["BTCUSDT"], 100, 1000)


@pytest.mark.asyncio
async def test_managed_orderbook_rejects_snapshot_depth_below_published_depth(
    monkeypatch,
):
    class ManagedExchange(FakeExchange):
        def stream_order_book_managed(self, symbols, levels=20, snapshot_levels=None):
            raise AssertionError(
                "invalid snapshot depth must fail before stream creation"
            )

    monkeypatch.setenv("AITOS_LIVE_ORDERBOOK_SNAPSHOT_LEVELS", "50")
    adapter = BinanceCanonicalMarketDataAdapter(ManagedExchange())

    with pytest.raises(ValueError, match="between 100 and 1000"):
        await adapter.stream_order_books_managed(["BTCUSDT"], levels=100)
