from datetime import datetime, timezone

from aitos.market_data.bus import (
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


@pytest.mark.asyncio
async def test_market_data_bus_maps_batch_to_transport_events():
    from aitos.market_data.bus import MarketDataBus

    class BatchTransport:
        def __init__(self):
            self.batches = []

        async def publish_many(self, events):
            self.batches.append(events)

        async def publish(self, event):
            raise AssertionError("single-event path should not be used")

    transport = BatchTransport()
    bus = MarketDataBus(transport)
    now = datetime.now(timezone.utc)
    events = [
        MarketEvent(
            event_type=MarketEventType.TRADE,
            exchange="binance",
            market="usd_m_futures",
            market_type="futures",
            symbol="BTCUSDT",
            event_time=now,
            ingest_time=now,
            payload={"price": 100 + index, "quantity": 0.1},
            source=MarketSource.WEBSOCKET,
            sequence=index,
            event_id=f"batch-{index}",
        )
        for index in range(3)
    ]

    await bus.publish_many(events)

    assert len(transport.batches) == 1
    assert [event.event_id for event in transport.batches[0]] == [
        "batch-0",
        "batch-1",
        "batch-2",
    ]
    assert all(event.topic == CHANNEL_TRADE for event in transport.batches[0])
