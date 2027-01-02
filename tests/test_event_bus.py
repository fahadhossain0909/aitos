import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from aitos.core.contracts import Event, EventResponse
from aitos.core.exceptions import ModuleNotInitializedError


@pytest.mark.asyncio
async def test_publish_and_subscribe_delivers_event(event_bus):
    received = []

    async def handler(event: Event):
        received.append(event)

    await event_bus.subscribe("orders.filled", handler, group="test-group")
    await event_bus.publish(
        Event(
            topic="orders.filled", payload={"symbol": "ETHUSDT"}, source_module="test"
        )
    )

    for _ in range(20):
        if received:
            break
        await asyncio.sleep(0.1)

    assert len(received) == 1
    assert received[0].topic == "orders.filled"
    assert received[0].payload["symbol"] == "ETHUSDT"


@pytest.mark.asyncio
async def test_request_reply_round_trip(event_bus):
    async def handler(event: Event):
        return EventResponse(
            request_event_id=event.event_id,
            responder_module="echo-agent",
            payload={"echo": event.payload},
        )

    await event_bus.subscribe("echo.request", handler, group="echo-group")

    response = await event_bus.request_reply(
        Event(topic="echo.request", payload={"ping": True}, source_module="test"),
        timeout_ms=3000,
    )

    assert response.success is True
    assert response.payload["echo"]["ping"] is True


@pytest.mark.asyncio
async def test_replay_returns_historical_events(event_bus):
    since = datetime.now(timezone.utc) - timedelta(minutes=1)
    await event_bus.publish(
        Event(topic="journal.entry", payload={"trade_id": "t1"}, source_module="test")
    )
    await event_bus.publish(
        Event(topic="journal.entry", payload={"trade_id": "t2"}, source_module="test")
    )

    replayed = []

    async def handler(event: Event):
        replayed.append(event.payload["trade_id"])

    await event_bus.replay("journal.entry", since=since, handler=handler)
    assert replayed == ["t1", "t2"]


@pytest.mark.asyncio
async def test_publish_preserves_event_priority_by_default(event_bus):
    """Regression test: publish() must not silently downgrade an event's own
    priority to NORMAL when no explicit override is passed."""
    from aitos.core.contracts import EventPriority

    received = []

    async def handler(event: Event):
        received.append(event)

    await event_bus.subscribe("alerts.critical", handler, group="test")
    await event_bus.publish(
        Event(
            topic="alerts.critical",
            payload={},
            source_module="test",
            priority=EventPriority.CRITICAL,
        )
    )

    for _ in range(20):
        if received:
            break
        await asyncio.sleep(0.1)

    assert received[0].priority == EventPriority.CRITICAL


@pytest.mark.asyncio
async def test_publish_before_initialize_raises(fake_redis):
    from aitos.eventbus.redis_bus import EventBus

    uninitialized_bus = EventBus(redis_client=fake_redis)
    with pytest.raises(ModuleNotInitializedError):
        await uninitialized_bus.publish(Event(topic="x", payload={}))


@pytest.mark.asyncio
async def test_consumer_dispatches_bounded_batches_concurrently(event_bus):
    events = [
        Event(
            topic="market.parallel",
            payload={"sequence": sequence},
            source_module="test",
        )
        for sequence in range(8)
    ]
    await event_bus.publish_many(events)

    active = 0
    max_active = 0
    started = 0
    release = asyncio.Event()
    received = []

    async def handler(event: Event):
        nonlocal active, max_active, started
        active += 1
        started += 1
        max_active = max(max_active, active)
        if started >= 3:
            release.set()
        await asyncio.wait_for(release.wait(), timeout=2.0)
        await asyncio.sleep(0.01)
        received.append(event.payload["sequence"])
        active -= 1

    await event_bus.subscribe(
        "market.parallel",
        handler,
        group="parallel-batch-test",
        max_in_flight=3,
    )

    async def wait_for_acknowledgements():
        while event_bus._acked_events < 8:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(wait_for_acknowledgements(), timeout=3.0)
    assert len(received) == 8
    assert max_active == 3


@pytest.mark.asyncio
async def test_live_only_subscription_discards_abandoned_consumer_pending_entries():
    from aitos.eventbus.redis_bus import EventBus

    class ConsumerCleanupRedis:
        def __init__(self):
            self.deleted = []

        async def xinfo_consumers(self, _stream, _group):
            return [
                {"name": "old-stale", "pending": 12, "idle": 120_000},
                {"name": "old-active", "pending": 2, "idle": 1_000},
                {"name": "current", "pending": 0, "idle": 0},
            ]

        async def xgroup_delconsumer(self, stream, group, consumer):
            self.deleted.append((stream, group, consumer))
            return 12

    redis = ConsumerCleanupRedis()
    bus = EventBus(redis)
    await bus._cleanup_idle_live_consumers(
        "stream:market.ticker", "hmie-universe-context-v1", "current"
    )
    assert redis.deleted == [
        ("stream:market.ticker", "hmie-universe-context-v1", "old-stale")
    ]


@pytest.mark.asyncio
async def test_live_only_subscription_recovers_pending_without_replaying_unread_history(
    event_bus, monkeypatch
):
    from aitos.trading.market_context import install_trade_lifecycle_market_bridge

    install_trade_lifecycle_market_bridge()
    group_calls = []
    cleanup_calls = []
    consume_calls = []

    async def ensure_group(stream_key, group, *, start_id, reset_existing):
        group_calls.append((stream_key, group, start_id, reset_existing))

    async def prune_idle(*_args):
        return None

    async def cleanup_idle(*args):
        cleanup_calls.append(args)

    async def consume_loop(**kwargs):
        consume_calls.append(kwargs)

    monkeypatch.setattr(event_bus, "_ensure_group", ensure_group)
    monkeypatch.setattr(event_bus, "_prune_idle_consumer_records", prune_idle)
    monkeypatch.setattr(event_bus, "_cleanup_idle_live_consumers", cleanup_idle)
    monkeypatch.setattr(event_bus, "_consume_loop", consume_loop)

    async def handler(event: Event):
        return None

    await event_bus.subscribe(
        "market.trade",
        handler,
        group="live-only-recovery",
        live_only=True,
        recover_pending=True,
    )
    await asyncio.sleep(0)

    assert group_calls == [("stream:market.trade", "live-only-recovery", "$", True)]
    assert consume_calls[0]["live_only"] is True
    assert consume_calls[0]["recover_pending"] is True
    assert cleanup_calls == []


@pytest.mark.asyncio
async def test_subscribe_rejects_invalid_in_flight_limit(event_bus):
    async def handler(event: Event):
        return None

    with pytest.raises(ValueError, match="max_in_flight"):
        await event_bus.subscribe(
            "market.parallel.invalid",
            handler,
            group="invalid-parallel",
            max_in_flight=0,
        )

    with pytest.raises(ValueError, match="max_in_flight"):
        await event_bus.subscribe(
            "market.parallel.too-large",
            handler,
            group="invalid-parallel-too-large",
            max_in_flight=129,
        )


@pytest.mark.asyncio
async def test_consumer_health_exposes_read_handler_and_ack_latency(
    event_bus, monkeypatch
):
    received = []
    ack_calls = []
    redis_ack_calls = []
    consume_calls = []
    original_ack = event_bus._ack_with_telemetry
    original_consume = event_bus._consume_loop
    original_redis_xack = event_bus._redis.xack

    async def observed_ack(stream_key, group, entry_id):
        ack_calls.append((stream_key, group, entry_id))
        return await original_ack(stream_key, group, entry_id)

    async def observed_consume(**kwargs):
        consume_calls.append(id(event_bus))
        return await original_consume(**kwargs)

    async def observed_redis_xack(*args, **kwargs):
        redis_ack_calls.append(args)
        return await original_redis_xack(*args, **kwargs)

    monkeypatch.setattr(event_bus, "_ack_with_telemetry", observed_ack)
    monkeypatch.setattr(event_bus, "_consume_loop", observed_consume)
    monkeypatch.setattr(event_bus._redis, "xack", observed_redis_xack)

    async def handler(event: Event):
        received.append(event.event_id)

    await event_bus.subscribe("market.consumer.telemetry", handler, group="telemetry")
    baseline = {
        "handler": len(event_bus._consumer_handler_samples_ms),
        "read": len(event_bus._consumer_read_samples_ms),
        "ack": len(event_bus._consumer_ack_samples_ms),
        "batch": len(event_bus._consumer_batch_sizes),
    }
    await event_bus.publish(
        Event(topic="market.consumer.telemetry", payload={"x": 1}, source_module="test")
    )

    # Wait for this event's own telemetry samples rather than a cumulative
    # counter, which may be advanced by retry/maintenance paths independently.
    for _ in range(200):
        if (
            received
            and len(event_bus._consumer_handler_samples_ms) > baseline["handler"]
            and len(event_bus._consumer_read_samples_ms) > baseline["read"]
            and len(event_bus._consumer_ack_samples_ms) > baseline["ack"]
            and len(event_bus._consumer_batch_sizes) > baseline["batch"]
        ):
            break
        await asyncio.sleep(0.025)

    health = await event_bus.health_check()
    consumer = health.details["consumer"]
    assert received
    assert len(event_bus._consumer_handler_samples_ms) > baseline["handler"]
    assert len(event_bus._consumer_read_samples_ms) > baseline["read"]
    assert len(event_bus._consumer_ack_samples_ms) > baseline["ack"], (
        "ACK telemetry was not recorded: "
        f"acked_events={event_bus._acked_events}, "
        f"handler_failures={event_bus._handler_failures}, "
        f"last_error={event_bus._last_error!r}, "
        f"ack_method_calls={len(ack_calls)}, "
        f"redis_xack_calls={len(redis_ack_calls)}, "
        f"consume_calls={len(consume_calls)}, "
        f"consumer_done={event_bus._subscriptions[-1]._task.done() if event_bus._subscriptions else None}"
    )
    assert len(event_bus._consumer_batch_sizes) > baseline["batch"]
    assert consumer["handler_latency"]["count"] >= 1
    assert consumer["read_latency"]["count"] >= 1
    assert consumer["ack_latency"]["count"] >= 1
    assert consumer["batch_size"]["count"] >= 1


@pytest.mark.asyncio
async def test_eventbus_decode_pre_freezes_market_book_level_rows(event_bus):
    from aitos.core.immutable import FrozenDict, FrozenList
    from aitos.market_data.bus import market_event_to_wire
    from aitos.market_data.contracts import MarketSource
    from aitos.market_data.legacy_bridge import book_snapshot_event
    from aitos.models.market import OrderBookSnapshot

    book = OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=tuple((60_000.0 - index, 1.0 + index) for index in range(100)),
        asks=tuple((60_001.0 + index, 1.0 + index) for index in range(100)),
        last_update_id=123,
        timestamp=datetime.now(timezone.utc),
        depth_event={
            "event_time_ms": 1_800_000_000_000,
            "first_update_id": 10,
            "final_update_id": 11,
            "previous_update_id": 9,
            "reductions": [{"side": "bid", "price": 60_000.0, "quantity": 1.0}],
        },
    )
    market_event = book_snapshot_event(book, source=MarketSource.WEBSOCKET)
    envelope = Event(
        topic="market.book.snapshot",
        payload=market_event_to_wire(market_event),
        source_module="test",
    )
    decoded = event_bus._decode_stream_event(
        "stream:market.book.snapshot", "1234567890-0", envelope.to_wire()
    )

    assert decoded.payload["payload"]["bids"] == market_event.payload["bids"]
    assert isinstance(decoded.payload["payload"]["bids"], FrozenList)
    assert isinstance(decoded.payload["payload"]["bids"][0], FrozenDict)
    assert isinstance(
        decoded.payload["payload"]["depth_event"]["reductions"][0], FrozenDict
    )


@pytest.mark.asyncio
async def test_market_data_handler_timeout_prevents_stalled_consumer_delivery(
    event_bus, monkeypatch
):
    from aitos.eventbus import redis_bus

    monkeypatch.setattr(redis_bus, "MARKET_DATA_HANDLER_TIMEOUT_SECONDS", 0.01)
    bus = event_bus
    event = Event(
        topic="market.trade",
        payload={"symbol": "BTCUSDT"},
        source_module="timeout-test",
    )

    async def stalled_handler(_event):
        await asyncio.Event().wait()

    with pytest.raises(asyncio.TimeoutError):
        await bus._invoke_handler_with_timeout(stalled_handler, event)

    assert bus._handler_timeouts == 1


@pytest.mark.asyncio
async def test_non_market_handler_is_not_subject_to_market_data_timeout(
    event_bus, monkeypatch
):
    from aitos.eventbus import redis_bus

    monkeypatch.setattr(redis_bus, "MARKET_DATA_HANDLER_TIMEOUT_SECONDS", 0.01)
    bus = event_bus
    event = Event(
        topic="journal.decision_recorded",
        payload={"decision_id": "d1"},
        source_module="timeout-test",
    )

    async def handler(_event):
        await asyncio.sleep(0.02)
        return "completed"

    assert await bus._invoke_handler_with_timeout(handler, event) == "completed"
    assert bus._handler_timeouts == 0
