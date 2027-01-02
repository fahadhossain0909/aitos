import asyncio

import pytest

from aitos.market_data.auxiliary_runtime import BinanceAuxiliaryMarketDataRuntime
from aitos.market_data.gateway import MarketDataGateway


class _NeverEndingAdapter:
    async def _stream(self, *args, **kwargs):
        while True:
            await asyncio.sleep(10)
            yield None

    def stream_all_tickers(self):
        return self._stream()

    def stream_funding(self, symbols):
        return self._stream(symbols)

    def stream_open_interest(self, symbols):
        return self._stream(symbols)

    def stream_liquidations(self):
        return self._stream()

    def stream_instruments(self, symbols):
        return self._stream(symbols)


@pytest.mark.asyncio
async def test_instrument_poller_remains_active_after_symbol_rotation():
    adapter = _NeverEndingAdapter()
    gateway = MarketDataGateway(
        "binance", "usd_m_futures", lambda _event: asyncio.sleep(0)
    )
    runtime = BinanceAuxiliaryMarketDataRuntime(adapter, gateway, ["BTCUSDT"])

    await runtime.start()
    try:
        await asyncio.sleep(0)
        assert await runtime.update_symbols(["BTCUSDT", "ETHUSDT"]) is True
        await asyncio.sleep(0)
        producers = runtime.snapshot()["active_producers"]
        assert "market-data-instrument" in producers
        assert "market-data-funding" in producers
        assert "market-data-open_interest" in producers
    finally:
        await runtime.stop()


class _ManagedFunding:
    def __init__(self, symbols):
        self.symbols = list(symbols)
        self.closed = False

    def __aiter__(self):
        return self._stream()

    async def _stream(self):
        while not self.closed:
            await asyncio.sleep(10)
            yield None

    async def update_symbols(self, symbols):
        self.symbols = list(symbols)
        return True

    async def aclose(self):
        self.closed = True


class _DynamicAdapter(_NeverEndingAdapter):
    def __init__(self):
        self.funding = None

    def stream_funding_managed(self, symbols):
        self.funding = _ManagedFunding(symbols)
        return self.funding

    def stream_open_interest_dynamic(self, symbol_provider):
        return self._stream(symbol_provider)

    def stream_instruments_dynamic(self, symbol_provider):
        return self._stream(symbol_provider)


@pytest.mark.asyncio
async def test_symbol_rotation_updates_managed_feeds_without_restarting_producers():
    adapter = _DynamicAdapter()
    gateway = MarketDataGateway(
        "binance", "usd_m_futures", lambda _event: asyncio.sleep(0)
    )
    runtime = BinanceAuxiliaryMarketDataRuntime(adapter, gateway, ["BTCUSDT"])

    await runtime.start()
    try:
        await asyncio.sleep(0)
        tasks_before = {task.get_name(): task for task in runtime._tasks}
        assert await runtime.update_symbols(["BTCUSDT", "ETHUSDT"]) is True
        await asyncio.sleep(0)

        tasks_after = {task.get_name(): task for task in runtime._tasks}
        assert tasks_after == tasks_before
        assert adapter.funding.symbols == ["BTCUSDT", "ETHUSDT"]
        assert "market-data-instrument" in runtime.snapshot()["active_producers"]
        assert "market-data-open_interest" in runtime.snapshot()["active_producers"]
    finally:
        await runtime.stop()


class _TickerAdapter(_NeverEndingAdapter):
    def __init__(self, events):
        self._events = list(events)

    def stream_all_tickers(self):
        async def _gen():
            for event in self._events:
                yield event
            while True:
                await asyncio.sleep(10)

        return _gen()


def _ticker_event(symbol):
    from datetime import datetime, timezone

    from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource

    return MarketEvent(
        event_type=MarketEventType.TICKER,
        exchange="binance",
        market="usd_m_futures",
        symbol=symbol,
        event_time=datetime.now(timezone.utc),
        payload={"c": "100", "P": "1", "q": "1000", "n": "10", "h": "101", "l": "99"},
        source=MarketSource.WEBSOCKET,
    )


class _BatchTickerAdapter(_NeverEndingAdapter):
    def __init__(self, snapshots):
        self.snapshots = list(snapshots)

    def stream_all_ticker_snapshots(self):
        async def _gen():
            yield self.snapshots
            while True:
                await asyncio.sleep(10)

        return _gen()

    def ticker_event_from_snapshot(self, item):
        return _ticker_event(item["s"])


@pytest.mark.asyncio
async def test_batched_ticker_snapshot_updates_full_universe_and_fans_out_allowlist():
    adapter = _BatchTickerAdapter(
        [
            {"s": "BTCUSDT", "st": 1},
            {"s": "ETHUSDT", "st": 1},
        ]
    )
    published = []
    gateway = MarketDataGateway(
        "binance", "usd_m_futures", lambda event: _record(published, event)
    )
    runtime = BinanceAuxiliaryMarketDataRuntime(adapter, gateway, ["BTCUSDT"])
    batches = []

    async def on_batch(items):
        batches.append([item["s"] for item in items])

    runtime.set_ticker_snapshot_batch_handler(on_batch)
    runtime.set_ticker_publish_symbols(["BTCUSDT"])

    await runtime.start()
    try:
        for _ in range(50):
            await asyncio.sleep(0.01)
            if batches and published:
                break
        assert batches == [["BTCUSDT", "ETHUSDT"]]
        assert [event.symbol for event in published] == ["BTCUSDT"]
        routing = runtime.snapshot()["ticker_routing"]
        assert routing["snapshot_events"] == 2
        assert routing["skipped_publish"] == 1
        assert routing["handler_errors"] == 0
    finally:
        await runtime.stop()


@pytest.mark.asyncio
async def test_ticker_snapshot_handler_bypasses_gateway_for_untracked_symbols():
    adapter = _TickerAdapter([_ticker_event("BTCUSDT"), _ticker_event("ETHUSDT")])
    published = []
    gateway = MarketDataGateway(
        "binance", "usd_m_futures", lambda event: _record(published, event)
    )
    runtime = BinanceAuxiliaryMarketDataRuntime(adapter, gateway, ["BTCUSDT"])
    seen = []

    async def on_snapshot(event):
        seen.append(event.symbol)

    runtime.set_ticker_snapshot_handler(on_snapshot)
    runtime.set_ticker_publish_symbols(["BTCUSDT"])

    await runtime.start()
    try:
        for _ in range(50):
            await asyncio.sleep(0.01)
            if len(seen) >= 2 and published:
                break
        assert seen == ["BTCUSDT", "ETHUSDT"]
        assert [event.symbol for event in published] == ["BTCUSDT"]
        routing = runtime.snapshot()["ticker_routing"]
        assert routing["skipped_publish"] == 1
        assert routing["handler_errors"] == 0
    finally:
        await runtime.stop()


async def _record(published, event):
    published.append(event)


@pytest.mark.asyncio
async def test_ticker_shadow_consumer_mode_preserves_full_universe():
    adapter = _TickerAdapter([_ticker_event("BTCUSDT"), _ticker_event("ETHUSDT")])
    published = []
    gateway = MarketDataGateway(
        "binance", "usd_m_futures", lambda event: _record(published, event)
    )
    runtime = BinanceAuxiliaryMarketDataRuntime(adapter, gateway, ["BTCUSDT"])
    seen = []

    async def on_snapshot(event):
        seen.append(event.symbol)

    runtime.set_ticker_snapshot_handler(on_snapshot)
    runtime.set_ticker_publish_symbols(None)

    await runtime.start()
    try:
        for _ in range(50):
            await asyncio.sleep(0.01)
            if len(seen) >= 2 and len(published) >= 2:
                break
        assert seen == ["BTCUSDT", "ETHUSDT"]
        assert [event.symbol for event in published] == ["BTCUSDT", "ETHUSDT"]
        assert runtime.snapshot()["ticker_routing"]["skipped_publish"] == 0
    finally:
        await runtime.stop()


@pytest.mark.asyncio
async def test_ticker_publish_allowlist_tracks_rotating_symbols_and_keeps_anchors():
    adapter = _TickerAdapter(
        [
            _ticker_event("BTCUSDT"),
            _ticker_event("ETHUSDT"),
            _ticker_event("SOLUSDT"),
        ]
    )
    published = []
    gateway = MarketDataGateway(
        "binance", "usd_m_futures", lambda event: _record(published, event)
    )
    runtime = BinanceAuxiliaryMarketDataRuntime(
        adapter, gateway, ["BTCUSDT", "SOLUSDT"]
    )
    runtime.set_ticker_snapshot_handler(lambda _event: asyncio.sleep(0))
    runtime.set_ticker_publish_symbols(["BTCUSDT"])

    # A staged scanner rotation must publish its current universe to the
    # shadow/other durable consumers, while retaining explicit history anchors.
    await runtime.update_symbols(["ETHUSDT"])
    assert runtime._ticker_publish_symbols == {"BTCUSDT", "ETHUSDT"}

    await runtime.start()
    try:
        for _ in range(50):
            await asyncio.sleep(0.01)
            if len(published) >= 2:
                break
        assert [event.symbol for event in published] == ["BTCUSDT", "ETHUSDT"]
        assert runtime.snapshot()["ticker_routing"]["skipped_publish"] == 1
    finally:
        await runtime.stop()
