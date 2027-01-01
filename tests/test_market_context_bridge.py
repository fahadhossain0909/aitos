import asyncio
from types import SimpleNamespace

import pytest

from aitos.core.contracts import Event
from aitos.eventbus.redis_bus import EventBus
from aitos.trading.lifecycle import TradeLifecycle
from aitos.trading.market_context import (
    CompositeContextProvider,
    LiveStateContextProvider,
    MarketContext,
    handle_position_market_event,
)


class _Provider:
    def get_context(self, symbol: str) -> MarketContext:
        return MarketContext(source=f"test:{symbol}")


class _Lifecycle:
    def __init__(self) -> None:
        self.trade = SimpleNamespace(trade_id="trade-1", symbol="BTCUSDT")
        self.updates: list[tuple[str, float, dict]] = []
        self.market_context_provider = _Provider()

    def get_open_trades(self):
        return [self.trade]

    async def update_price(self, trade_id: str, price: float, **kwargs):
        self.updates.append((trade_id, price, kwargs))

    async def handle_event(self, event: Event):
        return await handle_position_market_event(
            self, self.market_context_provider, event
        )


class _Redis:
    def __init__(self, event: Event) -> None:
        self._event = event
        self._sent = False
        self._lease_values = {}
        self._fence_values = {}

    async def ping(self):
        return True

    async def xgroup_create(self, stream, group, id="0", mkstream=True):
        return True

    async def xlen(self, stream):
        return 0

    async def eval(self, script, numkeys, *args):
        if "redis.call('exists'" in script:
            lease_key, fence_key, owner, _ttl = args
            if lease_key in self._lease_values:
                return 0
            token = self._fence_values.get(fence_key, 0) + 1
            self._fence_values[fence_key] = token
            self._lease_values[lease_key] = f"{owner}:{token}"
            return token
        if "redis.call('pexpire'" in script:
            lease_key, value, _ttl = args
            return int(self._lease_values.get(lease_key) == value)
        if "redis.call('del'" in script:
            lease_key, value = args
            if self._lease_values.get(lease_key) == value:
                del self._lease_values[lease_key]
                return 1
            return 0
        if "return 1 end" in script:
            lease_key, value = args
            return int(self._lease_values.get(lease_key) == value)
        raise AssertionError(f"unrecognized Redis Lua script: {script}")

    async def xreadgroup(self, *, streams, **_kwargs):
        if not self._sent:
            self._sent = True
            stream = next(iter(streams))
            return [(stream, [("1-0", self._event.to_wire())])]
        await asyncio.sleep(0.01)
        return []

    async def xack(self, stream, group, entry_id):
        return 1


@pytest.mark.asyncio
async def test_market_event_updates_matching_open_position():
    lifecycle = _Lifecycle()
    provider = _Provider()
    event = Event(
        topic="market.trade.BTCUSDT",
        payload={"symbol": "BTCUSDT", "price": "65000.25"},
        source_module="test",
    )

    consumed = await handle_position_market_event(lifecycle, provider, event)

    assert consumed is True
    assert len(lifecycle.updates) == 1
    trade_id, price, kwargs = lifecycle.updates[0]
    assert trade_id == "trade-1"
    assert price == 65000.25
    assert kwargs == provider.get_context("BTCUSDT").as_kwargs()


@pytest.mark.asyncio
async def test_non_market_event_is_not_consumed():
    lifecycle = _Lifecycle()
    event = Event(
        topic="trade.position_opened",
        payload={"symbol": "BTCUSDT"},
        source_module="test",
    )

    consumed = await handle_position_market_event(lifecycle, _Provider(), event)

    assert consumed is False
    assert lifecycle.updates == []


@pytest.mark.asyncio
async def test_market_event_for_other_symbol_does_not_touch_position():
    lifecycle = _Lifecycle()
    event = Event(
        topic="market.trade.ETHUSDT",
        payload={"symbol": "ETHUSDT", "price": 3000.0},
        source_module="test",
    )

    consumed = await handle_position_market_event(lifecycle, _Provider(), event)

    assert consumed is True
    assert lifecycle.updates == []


@pytest.mark.asyncio
async def test_trade_lifecycle_handler_uses_canonical_bridge():
    lifecycle = _Lifecycle()
    event = Event(
        topic="market.trade.BTCUSDT",
        payload={"symbol": "BTCUSDT", "price": 65000.25},
        source_module="test",
    )

    await TradeLifecycle.handle_event(lifecycle, event)

    assert lifecycle.updates
    assert lifecycle.updates[0][0] == "trade-1"
    assert lifecycle.updates[0][1] == 65000.25


@pytest.mark.asyncio
async def test_eventbus_binds_canonical_position_handler():
    lifecycle = _Lifecycle()
    event = Event(
        topic="market.trade.BTCUSDT",
        payload={"symbol": "BTCUSDT", "price": 65001.5},
        source_module="test",
    )
    bus = EventBus(_Redis(event))
    await bus.initialize({})
    bus._known_topics.add(event.topic)

    subscription = await bus.subscribe(
        "market.trade.*",
        lifecycle.handle_event,
        group="test-position-monitor",
        start_id="$",
        single_active_group=True,
        serialize_handlers=False,
    )
    try:
        for _ in range(100):
            if lifecycle.updates:
                break
            await asyncio.sleep(0.01)
    finally:
        subscription.cancel()
        await bus.shutdown()

    assert lifecycle.updates
    assert lifecycle.updates[0][0] == "trade-1"
    assert lifecycle.updates[0][1] == 65001.5


def test_live_state_context_exposes_immutable_snapshot_provenance():
    snapshot = SimpleNamespace(
        symbol="BTCUSDT",
        version=42,
        order_flow=object(),
        liquidity_events=(),
        liquidity_levels=(),
        last_trade_event_id="trade-event-42",
        last_book_event_id="book-event-41",
        last_trade_trace_id="trace-trade-42",
        last_book_trace_id="trace-book-41",
        last_trade_source_at="2026-12-08T08:00:00+00:00",
        last_book_source_at="2026-12-08T08:00:01+00:00",
    )

    class Store:
        def snapshot_model(self, symbol):
            assert symbol == "BTCUSDT"
            return snapshot

    context = LiveStateContextProvider(Store()).get_context("BTCUSDT")

    assert context.snapshot_version == 42
    assert context.snapshot_symbol == "BTCUSDT"
    assert context.snapshot_trade_event_id == "trade-event-42"
    assert context.snapshot_book_event_id == "book-event-41"
    assert context.snapshot_trade_trace_id == "trace-trade-42"
    assert context.snapshot_book_trace_id == "trace-book-41"
    assert context.snapshot_trade_source_at == "2026-12-08T08:00:00+00:00"
    assert context.snapshot_book_source_at == "2026-12-08T08:00:01+00:00"
    assert context.source_time_complete is True
    assert "snapshot_version" not in context.as_kwargs()


def test_composite_context_preserves_live_snapshot_provenance():
    live = MarketContext(
        source="live_state",
        snapshot_version=7,
        snapshot_symbol="BTCUSDT",
        snapshot_trade_event_id="trade-7",
        snapshot_book_event_id="book-6",
    )
    context = CompositeContextProvider(
        _Provider(),
        type(
            "LiveProvider",
            (),
            {"get_context": lambda self, _symbol: live},
        )(),
    ).get_context("BTCUSDT")

    assert context.snapshot_version == 7
    assert context.snapshot_symbol == "BTCUSDT"
    assert context.snapshot_trade_event_id == "trade-7"
    assert context.snapshot_book_event_id == "book-6"


@pytest.mark.asyncio
async def test_position_bridge_skips_newer_snapshot_features_for_older_trade_event():
    newer_order_flow = object()
    newer_liquidity = object()

    class VersionedProvider:
        def get_context(self, symbol: str) -> MarketContext:
            assert symbol == "BTCUSDT"
            return MarketContext(
                order_flow=newer_order_flow,
                liquidity_events=(newer_liquidity,),
                source="live_state",
                snapshot_version=9,
                snapshot_symbol="BTCUSDT",
                snapshot_trade_event_id="newer-trade-event",
            )

    lifecycle = _Lifecycle()
    event = Event(
        topic="market.trade.BTCUSDT",
        event_id="older-trade-event",
        payload={"symbol": "BTCUSDT", "price": 65000.25},
        source_module="test",
    )

    consumed = await handle_position_market_event(lifecycle, VersionedProvider(), event)

    assert consumed is True
    assert len(lifecycle.updates) == 1
    _trade_id, price, kwargs = lifecycle.updates[0]
    assert price == 65000.25
    assert kwargs["order_flow"] is None
    assert kwargs["liquidity_events"] == ()
    assert kwargs["liquidity_levels"] == ()


@pytest.mark.asyncio
async def test_kline_bridge_skips_context_when_snapshot_is_newer_than_source_event():
    live_features = object()

    class VersionedProvider:
        def get_context(self, symbol: str) -> MarketContext:
            return MarketContext(
                order_flow=live_features,
                source="live_state",
                snapshot_version=10,
                snapshot_symbol=symbol,
                snapshot_trade_source_at="2026-12-08T10:00:02+00:00",
                snapshot_book_source_at="2026-12-08T10:00:01+00:00",
                source_time_complete=True,
            )

    lifecycle = _Lifecycle()
    event = Event(
        topic="market.kline.BTCUSDT.1m",
        event_id="kline-1",
        payload={
            "symbol": "BTCUSDT",
            "close": 65000.0,
            "event_time": "2026-12-08T10:00:00+00:00",
        },
        source_module="test",
    )

    consumed = await handle_position_market_event(lifecycle, VersionedProvider(), event)

    assert consumed is True
    assert lifecycle.updates[0][1] == 65000.0
    assert lifecycle.updates[0][2]["order_flow"] is None
    assert lifecycle.updates[0][2]["liquidity_events"] == ()


@pytest.mark.asyncio
async def test_kline_bridge_fails_closed_for_unprovenanced_composite_context():
    live_features = object()

    class CompositeProvider:
        def get_context(self, symbol: str) -> MarketContext:
            class UnversionedProvider:
                def get_context(self, _symbol: str) -> MarketContext:
                    return MarketContext(
                        order_flow=live_features, source="historical_composite"
                    )

            provider = CompositeContextProvider(_Provider(), UnversionedProvider())
            return provider.get_context(symbol)

    lifecycle = _Lifecycle()
    event = Event(
        topic="market.kline.BTCUSDT.1m",
        event_id="kline-2",
        payload={
            "symbol": "BTCUSDT",
            "close": 65001.0,
            "event_time": "2026-12-08T10:00:03+00:00",
        },
        source_module="test",
    )

    await handle_position_market_event(lifecycle, CompositeProvider(), event)

    assert lifecycle.updates[0][1] == 65001.0
    assert lifecycle.updates[0][2]["order_flow"] is None


@pytest.mark.asyncio
async def test_kline_bridge_keeps_context_when_source_times_are_aligned():
    live_features = object()

    class VersionedProvider:
        def get_context(self, symbol: str) -> MarketContext:
            return MarketContext(
                order_flow=live_features,
                source="live_state",
                snapshot_version=11,
                snapshot_symbol=symbol,
                snapshot_trade_source_at="2026-12-08T10:00:00+00:00",
                snapshot_book_source_at="2026-12-08T10:00:01+00:00",
                source_time_complete=True,
            )

    lifecycle = _Lifecycle()
    event = Event(
        topic="market.kline.BTCUSDT.1m",
        event_id="kline-3",
        payload={
            "symbol": "BTCUSDT",
            "close": 65002.0,
            "event_time": "2026-12-08T10:00:02+00:00",
        },
        source_module="test",
    )

    await handle_position_market_event(lifecycle, VersionedProvider(), event)

    assert lifecycle.updates[0][1] == 65002.0
    assert lifecycle.updates[0][2]["order_flow"] is live_features


@pytest.mark.asyncio
async def test_kline_bridge_skips_context_when_snapshot_source_time_is_too_old():
    live_features = object()

    class VersionedProvider:
        def get_context(self, symbol: str) -> MarketContext:
            return MarketContext(
                order_flow=live_features,
                source="live_state",
                snapshot_version=12,
                snapshot_symbol=symbol,
                snapshot_trade_source_at="2026-12-08T10:00:00+00:00",
                snapshot_book_source_at="2026-12-08T10:00:01+00:00",
                source_time_complete=True,
            )

    lifecycle = _Lifecycle()
    event = Event(
        topic="market.kline.BTCUSDT.1m",
        event_id="kline-stale-context",
        payload={
            "symbol": "BTCUSDT",
            "close": 65003.0,
            "event_time": "2026-12-08T10:00:10+00:00",
        },
        source_module="test",
    )

    await handle_position_market_event(lifecycle, VersionedProvider(), event)

    assert lifecycle.updates[0][1] == 65003.0
    assert lifecycle.updates[0][2]["order_flow"] is None
    assert lifecycle.updates[0][2]["liquidity_events"] == ()
