from datetime import datetime, timezone

from aitos.market_data.bus import (
    MarketDataBus,
    channel_for,
    market_event_from_wire,
    market_event_to_wire,
)
from aitos.market_data.channels import CHANNEL_BOOK_DELTA, CHANNEL_TRADE
from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource


def test_channel_mapping_is_semantic():
    assert channel_for(MarketEventType.TRADE) == CHANNEL_TRADE
    assert channel_for(MarketEventType.BOOK_DELTA) == CHANNEL_BOOK_DELTA


def test_market_event_round_trip_preserves_identity_and_timing():
    source_ts = datetime(2026, 9, 3, 10, 0, 0, tzinfo=timezone.utc)
    received_ts = datetime(2026, 9, 3, 10, 0, 0, 125000, tzinfo=timezone.utc)
    event = MarketEvent(
        event_type=MarketEventType.TRADE,
        exchange="binance",
        venue="binance",
        market="usd_m_futures",
        market_type="futures",
        symbol="BTCUSDT",
        instrument_id="BTCUSDT",
        event_time=source_ts,
        ingest_time=received_ts,
        source=MarketSource.WEBSOCKET,
        sequence=12345,
        correlation_id="corr-1",
        trace_id="trace-1",
        event_id="event-1",
        event_revision=4,
        payload={"price": 100.0, "quantity": 0.5},
    )

    restored = market_event_from_wire(market_event_to_wire(event))

    assert restored == event
    assert restored.event_revision == 4
    assert restored.source_age_seconds == 0.125
    assert restored.source_ts == source_ts
    assert restored.received_ts == received_ts


async def test_market_bus_forwards_recovery_and_consumer_priority():
    class FakeEventBus:
        def __init__(self):
            self.call = None

        async def subscribe(self, topic, handler, **kwargs):
            self.call = (topic, kwargs)
            return object()

    event_bus = FakeEventBus()
    market_bus = MarketDataBus(event_bus)
    await market_bus.subscribe(
        MarketEventType.TRADE,
        lambda _event: None,
        group="scanner-research-v1",
        live_only=True,
        recover_pending=True,
        concurrency_class="critical",
    )

    assert event_bus.call == (
        CHANNEL_TRADE,
        {
            "group": "scanner-research-v1",
            "start_id": "$",
            "recover_pending": True,
            "concurrency_class": "critical",
        },
    )


async def test_market_bus_preserves_redis_delivery_context_out_of_band():
    from aitos.core.contracts import Event

    class FakeEventBus:
        async def subscribe(self, topic, handler, **kwargs):
            self.handler = handler
            self.topic = topic
            return object()

    source = MarketEvent(
        event_type=MarketEventType.TRADE,
        exchange="binance",
        market="usd_m_futures",
        symbol="BTCUSDT",
        event_time=datetime.now(timezone.utc),
        ingest_time=datetime.now(timezone.utc),
        source=MarketSource.WEBSOCKET,
        payload={"symbol": "BTCUSDT", "trade_id": 1, "price": 1, "quantity": 1},
    )
    event_bus = FakeEventBus()
    market_bus = MarketDataBus(event_bus)
    received = []

    async def handler(item):
        received.append(item)

    await market_bus.subscribe(
        MarketEventType.TRADE, handler, group="market-persistence"
    )
    context = {
        "stream_key": "aitos:stream:market.trade",
        "consumer_group": "market-persistence",
        "entry_id": "1700000000000-1",
    }
    await event_bus.handler(
        Event(
            topic=event_bus.topic,
            payload=market_event_to_wire(source),
            delivery_context=context,
        )
    )

    assert received[0].delivery_context == context
    assert (
        "delivery_context"
        not in Event(
            topic=event_bus.topic,
            payload=market_event_to_wire(source),
            delivery_context=context,
        ).to_wire()
    )
