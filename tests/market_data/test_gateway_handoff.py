import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource
from aitos.market_data.gateway import GatewayConfig, GatewayState, MarketDataGateway


def event(source=MarketSource.WEBSOCKET, age_seconds=0.0, sequence=0):
    now = datetime.now(timezone.utc)
    return MarketEvent(
        event_id=f"test-event-{sequence}",
        exchange="binance",
        market="usd_m_futures",
        symbol="BTCUSDT",
        event_type=MarketEventType.TRADE,
        event_time=now - timedelta(seconds=age_seconds),
        ingest_time=now - timedelta(seconds=age_seconds),
        source=source,
        payload={"price": "100"},
        sequence=sequence,
    )


def test_stale_websocket_is_rejected_and_observable():
    gateway = MarketDataGateway("binance", "usd_m_futures", lambda _: None)
    assert gateway.accept(event(age_seconds=20)) is False
    snapshot = gateway.snapshot()
    assert snapshot["health"]["stale_events"] == 1
    assert snapshot["health"]["rejected_events"] == 1
    assert snapshot["state"] == GatewayState.DEGRADED.value


def test_full_queue_keeps_newest_event_without_unbounded_growth():
    gateway = MarketDataGateway(
        "binance", "usd_m_futures", lambda _: None, GatewayConfig(queue_capacity=1)
    )
    assert gateway.accept(event(sequence=1)) is True
    assert gateway.accept(event(sequence=2)) is True
    assert gateway.queue.qsize() == 1
    assert gateway.snapshot()["health"]["dropped_events"] == 1
    assert gateway.snapshot()["queue"]["replaced_oldest"] == 1


@pytest.mark.asyncio
async def test_failed_publish_is_requeued_without_dropping_the_original_event():
    calls = 0

    async def publisher(_):
        nonlocal calls
        calls += 1
        raise RuntimeError("downstream unavailable")

    gateway = MarketDataGateway("binance", "usd_m_futures", publisher)
    gateway.begin_connect()
    gateway.mark_connected()
    item = event()
    assert gateway.accept(item) is True
    with pytest.raises(RuntimeError):
        await gateway.drain_once()
    assert calls == 1
    assert gateway.queue.qsize() == 0
    assert list(gateway._publish_retry_batch) == [item]
    assert gateway.snapshot()["publish_retry"] == {"depth": 1, "capacity": 64}
    assert gateway.snapshot()["health"]["publish_errors"] == 1
    assert gateway.snapshot()["health"]["dropped_events"] == 0


@pytest.mark.asyncio
async def test_failed_batch_stays_ahead_of_new_events_when_ingress_queue_refills():
    publisher_started = asyncio.Event()
    release_publisher = asyncio.Event()
    fail_first_attempt = True
    published_sequences = []

    async def publisher(item):
        nonlocal fail_first_attempt
        if fail_first_attempt:
            publisher_started.set()
            await release_publisher.wait()
            fail_first_attempt = False
            raise RuntimeError("redis response timed out")
        published_sequences.append(item.sequence)

    gateway = MarketDataGateway(
        "binance", "usd_m_futures", publisher, GatewayConfig(queue_capacity=1)
    )
    gateway.begin_connect()
    gateway.mark_connected()
    first = event(sequence=1)
    second = event(sequence=2)
    assert gateway.accept(first) is True

    drain_task = asyncio.create_task(gateway.drain_once())
    await publisher_started.wait()
    assert gateway.accept(second) is True
    release_publisher.set()
    with pytest.raises(RuntimeError):
        await drain_task

    snapshot = gateway.snapshot()
    assert list(gateway._publish_retry_batch) == [first]
    assert gateway.queue.qsize() == 1
    assert snapshot["publish_retry"]["depth"] == 1
    assert snapshot["health"]["dropped_events"] == 0

    await gateway.drain_once()
    await gateway.drain_once()

    assert published_sequences == [1, 2]
    assert gateway.snapshot()["publish_retry"]["depth"] == 0
    assert gateway.queue.qsize() == 0
    await asyncio.wait_for(gateway.queue._queue.join(), timeout=0.2)


@pytest.mark.asyncio
async def test_old_queued_event_is_dropped_for_freshness():
    published = []

    async def publisher(item):
        published.append(item)

    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        publisher,
        GatewayConfig(max_queue_age_seconds=0.01),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(event(age_seconds=1)) is True
    await gateway.drain_once()
    assert published == []
    assert gateway.snapshot()["health"]["freshness_drops"] == 1


@pytest.mark.asyncio
async def test_successful_publish_clears_handoff():
    received = []

    async def publisher(item):
        received.append(item)

    gateway = MarketDataGateway("binance", "usd_m_futures", publisher)
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(event()) is True
    await gateway.drain_once()
    assert len(received) == 1
    assert gateway.queue.qsize() == 0
    assert gateway.snapshot()["health"]["published_events"] == 1
