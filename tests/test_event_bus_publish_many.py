import asyncio
from datetime import datetime, timezone

import pytest

from aitos.core.contracts import Event
from aitos.eventbus.redis_bus import EventBus
from aitos.market_data.bus import MarketDataBus
from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource


class _Pipeline:
    def __init__(self, client):
        self.client = client
        self.commands = []

    def xadd(self, stream, fields, **kwargs):
        self.commands.append((stream, fields, kwargs))
        return self

    async def execute(self, raise_on_error=True):
        self.client.pipeline_commands = list(self.commands)
        return [
            (
                RuntimeError("simulated XADD failure")
                if index in self.client.fail_indices
                else f"{index + 1}-0"
            )
            for index, _ in enumerate(self.commands)
        ]


class _Redis:
    def __init__(self, fail_indices=()):
        self.fail_indices = set(fail_indices)
        self.pipeline_commands = []
        self.single_xadds = []

    async def ping(self):
        return True

    def pipeline(self, transaction=False):
        assert transaction is False
        return _Pipeline(self)

    async def xadd(self, stream, fields, **kwargs):
        self.single_xadds.append((stream, fields, kwargs))
        return f"fallback-{len(self.single_xadds)}"


def _market_event(symbol: str, event_id: str) -> MarketEvent:
    now = datetime.now(timezone.utc)
    return MarketEvent(
        event_type=MarketEventType.TICKER,
        exchange="binance",
        market="usd_m_futures",
        symbol=symbol,
        event_time=now,
        ingest_time=now,
        source=MarketSource.WEBSOCKET,
        event_id=event_id,
        payload={"symbol": symbol, "price": 100.0},
    )


@pytest.mark.asyncio
async def test_event_bus_publish_many_uses_one_redis_pipeline():
    redis = _Redis()
    bus = EventBus(redis)
    await bus.initialize({})
    events = [
        Event(topic="market.ticker", payload={"symbol": "BTCUSDT"}),
        Event(topic="market.ticker", payload={"symbol": "ETHUSDT"}),
    ]

    await bus.publish_many(events)

    assert len(redis.pipeline_commands) == 2
    assert redis.single_xadds == []
    assert bus._published_events == 2
    health = await bus.health_check()
    publisher = health.details["publisher"]
    assert publisher["pipeline_supported"] is True
    assert publisher["batch_size"]["count"] == 1
    assert publisher["batch_size"]["max"] == 2
    assert publisher["total_latency"]["count"] == 1
    assert publisher["prepare_latency"]["count"] == 1
    assert publisher["pipeline_enqueue_latency"]["count"] == 1
    assert publisher["redis_execute_latency"]["count"] == 1
    assert publisher["retry_latency"]["count"] == 0


@pytest.mark.asyncio
async def test_event_bus_retries_only_failed_pipeline_commands():
    redis = _Redis(fail_indices={1})
    bus = EventBus(redis)
    await bus.initialize({})
    events = [
        Event(topic="market.ticker", payload={"symbol": "BTCUSDT"}),
        Event(topic="market.ticker", payload={"symbol": "ETHUSDT"}),
    ]

    await bus.publish_many(events)

    assert len(redis.pipeline_commands) == 2
    assert len(redis.single_xadds) == 1
    assert redis.single_xadds[0][1]["event_id"] == events[1].event_id
    assert bus._published_events == 2
    health = await bus.health_check()
    publisher = health.details["publisher"]
    assert publisher["retry_latency"]["count"] == 1
    assert publisher["retry_latency"]["max"] >= 0


@pytest.mark.asyncio
async def test_market_data_bus_batch_preserves_market_event_identity():
    class FakeEventBus:
        def __init__(self):
            self.batch = []
            self.single = []

        async def publish_many(self, events):
            self.batch = list(events)

        async def publish(self, event):
            self.single.append(event)

    transport = FakeEventBus()
    market_bus = MarketDataBus(transport)
    events = [
        _market_event("BTCUSDT", "event-btc"),
        _market_event("ETHUSDT", "event-eth"),
    ]

    await market_bus.publish_many(events)

    assert transport.single == []
    assert [event.event_id for event in transport.batch] == [
        "event-btc",
        "event-eth",
    ]
    assert [event.topic for event in transport.batch] == [
        "market.ticker",
        "market.ticker",
    ]


@pytest.mark.asyncio
async def test_market_data_bus_local_dispatch_runs_after_transport_publish():
    calls = []

    class FakeEventBus:
        async def publish(self, event):
            calls.append(("redis", event.event_id))

    transport = FakeEventBus()
    market_bus = MarketDataBus(transport)

    async def local_dispatch(event):
        calls.append(("local", event.event_id))

    market_bus.set_local_dispatcher(local_dispatch)
    await market_bus.publish(_market_event("BTCUSDT", "event-btc"))
    await asyncio.wait_for(market_bus._local_dispatch_queue.join(), timeout=1.0)

    assert calls == [("redis", "event-btc"), ("local", "event-btc")]
    assert market_bus.local_dispatch_errors == 0
    await market_bus.shutdown_local_dispatcher()


@pytest.mark.asyncio
async def test_market_data_bus_batch_local_dispatch_preserves_order_after_redis():
    calls = []

    class FakeEventBus:
        async def publish_many(self, events):
            calls.append(("redis_batch", [event.event_id for event in events]))

    market_bus = MarketDataBus(FakeEventBus())

    async def local_dispatch(event):
        calls.append(("local", event.event_id))

    market_bus.set_local_dispatcher(local_dispatch)
    await market_bus.publish_many(
        [
            _market_event("BTCUSDT", "event-1"),
            _market_event("BTCUSDT", "event-2"),
            _market_event("ETHUSDT", "event-3"),
        ]
    )
    await asyncio.wait_for(market_bus._local_dispatch_queue.join(), timeout=1.0)

    assert calls == [
        ("redis_batch", ["event-1", "event-2", "event-3"]),
        ("local", "event-1"),
        ("local", "event-2"),
        ("local", "event-3"),
    ]
    await market_bus.shutdown_local_dispatcher()


@pytest.mark.asyncio
async def test_market_data_bus_local_dispatch_failure_keeps_redis_publish_success():
    calls = []

    class FakeEventBus:
        async def publish(self, event):
            calls.append(("redis", event.event_id))

    market_bus = MarketDataBus(FakeEventBus())

    async def broken_dispatch(_event):
        raise RuntimeError("local cache unavailable")

    market_bus.set_local_dispatcher(broken_dispatch)
    await market_bus.publish(_market_event("BTCUSDT", "event-btc"))
    await asyncio.wait_for(market_bus._local_dispatch_queue.join(), timeout=1.0)

    assert calls == [("redis", "event-btc")]
    assert market_bus.local_dispatch_errors == 1
    await market_bus.shutdown_local_dispatcher()


@pytest.mark.asyncio
async def test_market_data_bus_transport_failure_does_not_dispatch_locally():
    calls = []

    class FakeEventBus:
        async def publish(self, _event):
            raise RuntimeError("Redis publish failed")

    market_bus = MarketDataBus(FakeEventBus())

    async def local_dispatch(event):
        calls.append(event.event_id)

    market_bus.set_local_dispatcher(local_dispatch)
    with pytest.raises(RuntimeError, match="Redis publish failed"):
        await market_bus.publish(_market_event("BTCUSDT", "event-btc"))

    assert calls == []


@pytest.mark.asyncio
async def test_market_data_bus_local_dispatch_does_not_block_redis_publisher():
    started = asyncio.Event()
    release = asyncio.Event()
    published = []

    class FakeEventBus:
        async def publish_many(self, events):
            published.extend(events)

    market_bus = MarketDataBus(FakeEventBus())

    async def slow_local_dispatch(_event):
        started.set()
        await release.wait()

    market_bus.set_local_dispatcher(slow_local_dispatch)
    events = [
        _market_event("BTCUSDT", "event-1"),
        _market_event("BTCUSDT", "event-2"),
    ]

    await asyncio.wait_for(market_bus.publish_many(events), timeout=0.1)
    await asyncio.wait_for(started.wait(), timeout=0.5)

    assert [event.event_id for event in published] == ["event-1", "event-2"]
    assert market_bus.local_dispatch_snapshot()["completed"] == 0

    release.set()
    await asyncio.wait_for(market_bus._local_dispatch_queue.join(), timeout=1.0)
    snapshot = market_bus.local_dispatch_snapshot()
    assert snapshot["completed"] == 2
    assert snapshot["queue_depth"] == 0
    assert snapshot["handler_latency"]["count"] == 2
    assert snapshot["handler_latency"]["p95_ms"] >= 0
    await market_bus.shutdown_local_dispatcher()


@pytest.mark.asyncio
async def test_market_data_bus_local_dispatch_queue_overflow_uses_redis_fallback():
    started = asyncio.Event()
    release = asyncio.Event()
    published = []

    class FakeEventBus:
        async def publish_many(self, events):
            published.extend(events)

    market_bus = MarketDataBus(FakeEventBus())
    market_bus._local_dispatch_queue = asyncio.Queue(maxsize=1)

    async def slow_local_dispatch(_event):
        started.set()
        await release.wait()

    market_bus.set_local_dispatcher(slow_local_dispatch)
    events = [
        _market_event("BTCUSDT", "event-1"),
        _market_event("BTCUSDT", "event-2"),
    ]
    await market_bus.publish_many(events)
    await asyncio.wait_for(started.wait(), timeout=0.5)

    snapshot = market_bus.local_dispatch_snapshot()
    assert [event.event_id for event in published] == ["event-1", "event-2"]
    assert snapshot["skipped_fallback_to_redis"] == 1

    release.set()
    await asyncio.wait_for(market_bus._local_dispatch_queue.join(), timeout=1.0)
    await market_bus.shutdown_local_dispatcher()


@pytest.mark.asyncio
async def test_local_dispatch_worker_yields_to_other_event_loop_tasks():
    first_dispatch = asyncio.Event()
    release_dispatch = asyncio.Event()
    observer_ran_while_queue_pending = asyncio.Event()

    class FakeEventBus:
        async def publish_many(self, events):
            return None

    market_bus = MarketDataBus(FakeEventBus())

    async def local_dispatch(_event):
        first_dispatch.set()
        await release_dispatch.wait()

    async def observer():
        await first_dispatch.wait()
        await asyncio.sleep(0)
        if market_bus._local_dispatch_queue.qsize() > 0:
            observer_ran_while_queue_pending.set()

    market_bus.set_local_dispatcher(local_dispatch)
    observer_task = asyncio.create_task(observer())
    events = [_market_event("BTCUSDT", f"event-{index}") for index in range(100)]
    await market_bus.publish_many(events)
    await asyncio.wait_for(first_dispatch.wait(), timeout=0.5)
    await asyncio.wait_for(observer_task, timeout=1.0)

    assert observer_ran_while_queue_pending.is_set()
    release_dispatch.set()
    await asyncio.wait_for(market_bus._local_dispatch_queue.join(), timeout=1.0)
    await market_bus.shutdown_local_dispatcher()


@pytest.mark.asyncio
async def test_local_dispatch_runs_independent_symbols_concurrently_and_orders_each_symbol():
    btc_first_started = asyncio.Event()
    eth_started = asyncio.Event()
    release_btc_first = asyncio.Event()
    btc_second_started = asyncio.Event()
    calls = []

    class FakeEventBus:
        async def publish_many(self, events):
            return None

    market_bus = MarketDataBus(FakeEventBus())

    async def local_dispatch(event):
        calls.append(event.event_id)
        if event.event_id == "btc-1":
            btc_first_started.set()
            await release_btc_first.wait()
        elif event.event_id == "btc-2":
            btc_second_started.set()
        elif event.event_id == "eth-1":
            eth_started.set()

    market_bus.set_local_dispatcher(local_dispatch)
    await market_bus.publish_many(
        [
            _market_event("BTCUSDT", "btc-1"),
            _market_event("BTCUSDT", "btc-2"),
            _market_event("ETHUSDT", "eth-1"),
        ]
    )
    await asyncio.wait_for(btc_first_started.wait(), timeout=0.5)
    await asyncio.wait_for(eth_started.wait(), timeout=0.5)
    assert not btc_second_started.is_set()

    release_btc_first.set()
    await asyncio.wait_for(market_bus._local_dispatch_queue.join(), timeout=1.0)
    assert calls.index("btc-1") < calls.index("btc-2")
    assert btc_second_started.is_set()
    assert market_bus.local_dispatch_snapshot()["worker_count"] == 4
    await market_bus.shutdown_local_dispatcher()
