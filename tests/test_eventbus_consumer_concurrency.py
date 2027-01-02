"""Regression coverage for live EventBus consumer lifecycle behavior."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from aitos.core.contracts import Event
from aitos.eventbus.consumer_concurrency import (
    _bounded_read_count,
    install_eventbus_consumer_concurrency,
    record_persistence_wait,
)
from aitos.eventbus.redis_bus import EventBus


@pytest.mark.asyncio
async def test_live_subscription_receives_events_published_after_subscribe(fake_redis):
    """Live-only subscriptions must remain active for subsequent market events."""
    install_eventbus_consumer_concurrency(EventBus)
    bus = EventBus(redis_client=fake_redis)
    await bus.initialize({})
    received = asyncio.Event()
    received_topics: list[str] = []

    async def handler(event: Event) -> None:
        received_topics.append(event.topic)
        received.set()

    topic = "market.trade.PR195TEST"
    try:
        await bus.subscribe(
            topic,
            handler,
            group="pr195-live-subscription",
            start_id="$",
        )
        # Allow the consumer group and reader task to start before publishing.
        await asyncio.sleep(0.05)
        await bus.publish(
            Event(
                topic=topic,
                payload={"price": "1"},
                source_module="pr195-regression-test",
            )
        )
        await asyncio.wait_for(received.wait(), timeout=2.0)
        assert received_topics == [topic]
    finally:
        await bus.shutdown(grace_period_seconds=2.0)


@pytest.mark.asyncio
async def test_shutdown_cancels_all_idle_blocking_stream_reads(fake_redis):
    """Real fakeredis XREADGROUP BLOCK reads must be cancellable on shutdown."""
    install_eventbus_consumer_concurrency(EventBus)
    bus = EventBus(redis_client=fake_redis)
    await bus.initialize({})
    topics = (
        "market.kline.BTCUSDT",
        "market.trade.BTCUSDT",
        "trade.cost_adjustment",
    )
    for topic in topics:
        await bus.publish(
            Event(
                topic=topic,
                payload={"probe": True},
                source_module="shutdown-test",
            )
        )

    seen: set[str] = set()
    received_all = asyncio.Event()

    async def handler(event: Event) -> None:
        seen.add(event.topic)
        if len(seen) == len(topics):
            received_all.set()

    for topic_pattern, group in (
        ("market.kline.*", "shutdown-kline"),
        ("market.trade.*", "shutdown-trade"),
        ("trade.cost_adjustment", "shutdown-costs"),
    ):
        await bus.subscribe(topic_pattern, handler, group=group)

    # Drain the pre-existing entries so all readers reach their blocking read.
    await asyncio.wait_for(received_all.wait(), timeout=2.0)
    await asyncio.sleep(0.05)
    consumer_tasks = [subscription._task for subscription in bus._subscriptions]
    assert len(consumer_tasks) == 3
    assert all(not task.done() for task in consumer_tasks)

    await asyncio.wait_for(bus.shutdown(grace_period_seconds=1.0), timeout=5.0)

    assert all(task.done() for task in consumer_tasks)


def test_consumer_read_count_never_exceeds_stream_in_flight_budget() -> None:
    assert _bounded_read_count(100, 8) == 8
    assert _bounded_read_count(5, 8) == 5
    assert _bounded_read_count(100, 0) == 1
    assert _bounded_read_count(256, 128) == 128
    assert _bounded_read_count(256, 64) == 64


@pytest.mark.asyncio
async def test_pending_reclaim_follows_xautoclaim_cursor_across_pages() -> None:
    redis = AsyncMock()
    redis.xautoclaim.side_effect = [
        ("0-100", [("1-0", {"payload": "one"})], []),
        ("0-200", [("2-0", {"payload": "two"})], []),
        ("0-0", [("3-0", {"payload": "three"})], []),
    ]
    bus = EventBus(redis_client=redis)

    reclaimed = await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")

    # Process/ACK each non-empty page before asking Redis for the next one;
    # otherwise a low min-idle threshold can redeliver the same claimed IDs.
    assert [entry_id for entry_id, _ in reclaimed] == ["1-0"]
    assert redis.xautoclaim.await_count == 1
    assert redis.xautoclaim.await_args.kwargs["start_id"] == "0-0"
    assert (
        bus._pending_reclaim_cursors[("stream:market.trade.BTCUSDT", "g", "c")]
        == "0-100"
    )

    redis.xautoclaim.reset_mock()
    reclaimed = await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")

    assert [entry_id for entry_id, _ in reclaimed] == ["2-0"]
    assert redis.xautoclaim.await_args.kwargs["start_id"] == "0-100"
    assert (
        bus._pending_reclaim_cursors[("stream:market.trade.BTCUSDT", "g", "c")]
        == "0-200"
    )

    redis.xautoclaim.reset_mock()
    reclaimed = await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")

    assert [entry_id for entry_id, _ in reclaimed] == ["3-0"]
    assert redis.xautoclaim.await_args.kwargs["start_id"] == "0-200"
    assert ("stream:market.trade.BTCUSDT", "g", "c") not in bus._pending_reclaim_cursors


@pytest.mark.asyncio
async def test_pending_reclaim_is_bounded_when_cursor_never_finishes() -> None:
    redis = AsyncMock()
    redis.xautoclaim.return_value = ("0-100", [], [])
    bus = EventBus(redis_client=redis)

    reclaimed = await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")

    assert reclaimed == []
    assert redis.xautoclaim.await_count == 2
    assert (
        bus._pending_reclaim_cursors[("stream:market.trade.BTCUSDT", "g", "c")]
        == "0-100"
    )


@pytest.mark.asyncio
async def test_pending_reclaim_resumes_from_saved_cursor_on_next_sweep() -> None:
    redis = AsyncMock()
    redis.xautoclaim.return_value = ("0-100", [("1-0", {"payload": "one"})], [])
    bus = EventBus(redis_client=redis)

    await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")
    redis.xautoclaim.reset_mock()
    redis.xautoclaim.return_value = ("0-0", [("2-0", {"payload": "two"})], [])

    reclaimed = await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")

    assert [entry_id for entry_id, _ in reclaimed] == ["2-0"]
    assert redis.xautoclaim.await_args.kwargs["start_id"] == "0-100"
    assert ("stream:market.trade.BTCUSDT", "g", "c") not in bus._pending_reclaim_cursors


@pytest.mark.asyncio
async def test_handler_latency_excludes_recorded_durable_persistence_wait(
    fake_redis,
) -> None:
    install_eventbus_consumer_concurrency(EventBus)
    bus = EventBus(redis_client=fake_redis)
    event = Event(
        topic="market.trade.PERSISTENCE-WAIT",
        payload={"symbol": "BTCUSDT", "trade_id": 101},
        source_module="consumer-latency-regression",
    )

    async def handler(_event: Event) -> None:
        wait_started = asyncio.get_running_loop().time()
        await asyncio.sleep(0.05)
        record_persistence_wait(asyncio.get_running_loop().time() - wait_started)
        await asyncio.sleep(0.01)

    await bus._process_message(
        "stream:market.trade.PERSISTENCE-WAIT",
        "1-0",
        event.to_wire(),
        "consumer-latency-regression",
        handler,
    )

    handler_ms = bus._consumer_handler_samples_ms[-1]
    completion_ms = bus._consumer_handler_completion_samples_ms[-1]
    assert 5.0 <= handler_ms < 40.0
    assert completion_ms >= handler_ms + 40.0
    await bus.shutdown()


@pytest.mark.asyncio
async def test_pending_reclaim_preserves_cursor_after_transient_redis_error() -> None:
    redis = AsyncMock()
    redis.xautoclaim.side_effect = [
        ("0-100", [("1-0", {"payload": "one"})], []),
        RuntimeError("temporary redis outage"),
        ("0-0", [], []),
    ]
    bus = EventBus(redis_client=redis)

    reclaimed = await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")

    assert [entry_id for entry_id, _ in reclaimed] == ["1-0"]
    key = ("stream:market.trade.BTCUSDT", "g", "c")
    assert bus._pending_reclaim_cursors[key] == "0-100"

    reclaimed = await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")

    assert reclaimed == []
    assert bus._pending_reclaim_cursors[key] == "0-100"
    assert redis.xautoclaim.await_args.kwargs["start_id"] == "0-100"

    reclaimed = await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c")

    assert reclaimed == []
    assert key not in bus._pending_reclaim_cursors
    assert redis.xautoclaim.await_args.kwargs["start_id"] == "0-100"


@pytest.mark.asyncio
async def test_malformed_wire_event_uses_durable_failure_handler(fake_redis):
    install_eventbus_consumer_concurrency(EventBus)
    bus = EventBus(redis_client=fake_redis)
    failure_handler = AsyncMock()
    bus._handle_failed_event = failure_handler
    handler = AsyncMock()

    await bus._process_message(
        "stream:market.trade.MALFORMED",
        "1-0",
        {"topic": "market.trade.MALFORMED", "payload": "{not-json"},
        "malformed-wire-test",
        handler,
    )

    handler.assert_not_awaited()
    failure_handler.assert_awaited_once()
    args = failure_handler.await_args.args
    assert args[0:3] == (
        "stream:market.trade.MALFORMED",
        "malformed-wire-test",
        "1-0",
    )
    assert args[3]["payload"] == "{not-json"
    assert isinstance(args[4], Exception)
    await bus.shutdown()


@pytest.mark.asyncio
async def test_pending_reclaim_respects_remaining_global_batch_budget() -> None:
    redis = AsyncMock()
    redis.xautoclaim.return_value = ("0-0", [], [])
    bus = EventBus(redis_client=redis)

    await bus._reclaim_pending("stream:market.trade.BTCUSDT", "g", "c", max_entries=7)

    assert redis.xautoclaim.await_args.kwargs["count"] == 7


@pytest.mark.asyncio
async def test_pending_reclaim_budget_is_clamped_to_safe_page_limit() -> None:
    from aitos.eventbus.redis_bus import PENDING_RECLAIM_BATCH_SIZE

    redis = AsyncMock()
    redis.xautoclaim.return_value = ("0-0", [], [])
    bus = EventBus(redis_client=redis)

    await bus._reclaim_pending(
        "stream:market.trade.BTCUSDT", "g", "c", max_entries=10_000
    )

    assert redis.xautoclaim.await_args.kwargs["count"] == PENDING_RECLAIM_BATCH_SIZE


def test_shared_decode_cache_measures_copy_cost_and_isolates_handler_payloads():
    bus = EventBus(redis_client=AsyncMock())
    event = Event(
        topic="market.trade.BTCUSDT",
        payload={"symbol": "BTCUSDT", "nested": {"levels": [1, 2, 3]}},
        source_module="decoded-cache-test",
    )
    fields = event.to_wire()

    first = bus._decode_stream_event(
        "stream:market.trade.BTCUSDT", "1700000000000-0", fields
    )
    first.payload["handler_annotation"] = "first"
    second = bus._decode_stream_event(
        "stream:market.trade.BTCUSDT", "1700000000000-0", fields
    )

    assert "handler_annotation" not in second.payload
    assert second.payload["nested"]["levels"] == [1, 2, 3]
    assert first.payload["nested"] is second.payload["nested"]
    with pytest.raises(TypeError):
        first.payload["nested"]["levels"].append(4)
    assert bus._decoded_event_cache_hits == 1
    assert bus._decoded_event_cache_misses == 1
    assert len(bus._decoded_event_decode_samples_ms) == 1
    assert len(bus._decoded_event_copy_samples_ms) == 2


@pytest.mark.asyncio
async def test_ordered_concurrency_loop_uses_shared_decode_cache():
    install_eventbus_consumer_concurrency(EventBus)
    bus = EventBus(redis_client=AsyncMock())
    event = Event(
        topic="market.trade.BTCUSDT",
        payload={"symbol": "BTCUSDT", "nested": {"levels": [1, 2]}},
        source_module="ordered-concurrency-cache-test",
    )
    fields = event.to_wire()
    seen: list[Event] = []

    async def handler(decoded: Event) -> None:
        seen.append(decoded)

    for group in ("group-a", "group-b"):
        await bus._process_message(
            "stream:market.trade.BTCUSDT", "1700000000001-0", fields, group, handler
        )

    assert len(seen) == 2
    seen[0].payload["handler_annotation"] = "group-a"
    assert "handler_annotation" not in seen[1].payload
    assert seen[0].payload["nested"] is seen[1].payload["nested"]
    with pytest.raises(TypeError):
        seen[0].payload["nested"]["levels"].append(99)
    assert seen[1].payload["nested"]["levels"] == [1, 2]
    assert bus._decoded_event_cache_hits == 1
    assert bus._decoded_event_cache_misses == 1


@pytest.mark.asyncio
async def test_process_message_preserves_exact_redis_delivery_identity(fake_redis):
    install_eventbus_consumer_concurrency(EventBus)
    bus = EventBus(redis_client=fake_redis)
    source = Event(
        topic="market.trade.DELIVERY-CONTEXT",
        payload={"symbol": "BTCUSDT", "trade_id": 991},
    )
    received = []

    async def handler(event: Event) -> None:
        received.append(event)

    await bus._process_message(
        b"stream:market.trade.DELIVERY-CONTEXT",
        b"1700000000000-7",
        source.to_wire(),
        b"market-persistence",
        handler,
    )

    assert received[0].delivery_context == {
        "stream_key": "stream:market.trade.DELIVERY-CONTEXT",
        "consumer_group": "market-persistence",
        "entry_id": "1700000000000-7",
    }
    await bus.shutdown()
