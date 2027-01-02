import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from aitos.eventbus.consumer_fencing import (
    ConsumerLeaseLost,
    RedisConsumerLease,
    bind_consumer_lease,
    reset_consumer_lease,
)
from aitos.intelligence.live_scanner import LiveScannerCache
from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource
from aitos.models.market import OrderBookSnapshot, TradeSide, TradeTick


class FakeSubscription:
    def cancel(self):
        pass


class FakeBus:
    def __init__(self):
        self.subscriptions = []

    async def subscribe(
        self,
        topic,
        handler,
        group="default",
        start_id="$",
        live_only=False,
        concurrency_class="default",
        single_active_group=False,
        max_in_flight=1,
        serialize_handlers=None,
    ):
        self.subscriptions.append(
            (
                topic,
                group,
                handler,
                start_id,
                live_only,
                single_active_group,
                max_in_flight,
                serialize_handlers,
            )
        )
        return FakeSubscription()


def trade_event(trade, source=MarketSource.WEBSOCKET, event_time=None):
    return type(
        "Event",
        (),
        {
            "event_type": MarketEventType.TRADE,
            "symbol": trade.symbol,
            "payload": trade.to_dict(),
            "source": source,
            "event_time": event_time or trade.timestamp,
        },
    )()


def book_event(book, source=MarketSource.WEBSOCKET, event_time=None):
    return type(
        "Event",
        (),
        {
            "event_type": MarketEventType.BOOK_SNAPSHOT,
            "symbol": book.symbol,
            "payload": book.to_dict(),
            "source": source,
            "event_time": event_time or book.timestamp,
        },
    )()


@pytest.mark.asyncio
async def test_initialize_subscribes_once_to_canonical_live_channels():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"], max_trades=100)
    await cache.initialize(direct_market_data=True)

    topics = [item[0] for item in bus.subscriptions]
    assert topics == ["market.trade", "market.book.snapshot"]
    assert all(item[1] == "live-scanner-cache-v1" for item in bus.subscriptions)
    assert all(item[4] is True for item in bus.subscriptions)
    assert all(item[5] is True for item in bus.subscriptions)
    await cache.shutdown()


@pytest.mark.asyncio
async def test_shutdown_uses_transport_unsubscribe_when_available():
    class UnsubscribingBus(FakeBus):
        def __init__(self):
            super().__init__()
            self.unsubscribed = []

        async def unsubscribe(self, subscription, *, grace_period_seconds=2.0):
            self.unsubscribed.append((subscription, grace_period_seconds))
            subscription.cancel()

    bus = UnsubscribingBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"])
    await cache.initialize(direct_market_data=True)

    await cache.shutdown(grace_period_seconds=1.5)

    assert len(bus.unsubscribed) == 2
    assert all(grace == 1.5 for _, grace in bus.unsubscribed)
    assert cache._subscriptions == []


@pytest.mark.asyncio
async def test_live_cache_accepts_fresh_websocket_trade_and_book():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"], max_trades=10)
    await cache.initialize()
    ts = datetime.now(timezone.utc)
    trade = TradeTick("BTCUSDT", 1, 100.0, 2.0, TradeSide.BUY, False, ts)
    book = OrderBookSnapshot("BTCUSDT", ((99.0, 5.0),), ((101.0, 4.0),), 7, ts)

    await cache._on_trade_event(trade_event(trade))
    await cache._on_book_event(book_event(book))

    snapshot = cache.snapshot("BTCUSDT")
    assert snapshot is not None
    assert list(snapshot.trades) == [trade]
    assert snapshot.order_book == book
    assert snapshot.last_trade_at is not None
    assert snapshot.last_book_at is not None
    await cache.shutdown()


@pytest.mark.asyncio
async def test_live_cache_rejects_stale_trade_and_book():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"], max_trades=10)
    await cache.initialize()
    stale_ts = datetime.now(timezone.utc) - timedelta(seconds=120)
    trade = TradeTick("BTCUSDT", 1, 100.0, 2.0, TradeSide.BUY, False, stale_ts)
    book = OrderBookSnapshot("BTCUSDT", ((99.0, 5.0),), ((101.0, 4.0),), 7, stale_ts)

    await cache._on_trade_event(trade_event(trade))
    await cache._on_book_event(book_event(book))

    snapshot = cache.snapshot("BTCUSDT")
    assert snapshot is not None
    assert list(snapshot.trades) == []
    assert snapshot.order_book is None
    assert snapshot.stale_trade_rejections == 1
    assert snapshot.stale_book_rejections == 1
    assert snapshot.last_stale_trade_source_age_sec >= 120.0
    assert snapshot.last_stale_book_source_age_sec >= 120.0
    await cache.shutdown()


@pytest.mark.asyncio
async def test_live_cache_rejects_rest_events_from_live_state():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"], max_trades=10)
    await cache.initialize()
    ts = datetime.now(timezone.utc)
    trade = TradeTick("BTCUSDT", 1, 100.0, 2.0, TradeSide.BUY, False, ts)
    book = OrderBookSnapshot("BTCUSDT", ((99.0, 5.0),), ((101.0, 4.0),), 7, ts)

    await cache._on_trade_event(trade_event(trade, source=MarketSource.REST))
    await cache._on_book_event(book_event(book, source=MarketSource.REST))

    snapshot = cache.snapshot("BTCUSDT")
    assert snapshot is not None
    assert list(snapshot.trades) == []
    assert snapshot.order_book is None
    assert snapshot.stale_trade_rejections == 1
    assert snapshot.stale_book_rejections == 1
    await cache.shutdown()


@pytest.mark.asyncio
async def test_live_cache_deduplicates_trades_and_books():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"], max_trades=10)
    await cache.initialize()
    ts = datetime.now(timezone.utc)
    trade = TradeTick("BTCUSDT", 42, 100.0, 2.0, TradeSide.BUY, False, ts)
    book = OrderBookSnapshot("BTCUSDT", ((99.0, 5.0),), ((101.0, 4.0),), 7, ts)

    await cache._on_trade_event(trade_event(trade))
    await cache._on_trade_event(trade_event(trade))
    await cache._on_book_event(book_event(book))
    await cache._on_book_event(book_event(book))

    snapshot = cache.snapshot("BTCUSDT")
    assert snapshot is not None
    assert list(snapshot.trades) == [trade]
    assert snapshot.order_book == book
    assert snapshot.duplicate_trade_rejections == 1
    assert snapshot.duplicate_book_rejections == 1
    await cache.shutdown()


@pytest.mark.asyncio
async def test_live_cache_filters_symbols():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"], max_trades=10)
    await cache.initialize()
    ts = datetime.now(timezone.utc)
    trade = TradeTick("ETHUSDT", 1, 100.0, 2.0, TradeSide.BUY, False, ts)

    await cache._on_trade_event(trade_event(trade))

    assert cache.snapshot("ETHUSDT") is None
    await cache.shutdown()


@pytest.mark.asyncio
async def test_live_cache_keeps_bounded_trade_history():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"], max_trades=100)
    ts = datetime.now(timezone.utc)
    for i in range(150):
        trade = TradeTick("BTCUSDT", i, 100.0 + i, 1.0, TradeSide.BUY, False, ts)
        await cache._on_trade_event(trade_event(trade, event_time=ts))

    snapshot = cache.snapshot("BTCUSDT")
    assert snapshot is not None
    assert len(snapshot.trades) == 100


@pytest.mark.asyncio
async def test_live_state_trade_and_book_handlers_record_end_to_end_latency(event_bus):
    from datetime import datetime, timezone

    from aitos.forensics.data_flow_registry import get_data_flow_registry
    from aitos.intelligence.live_scanner import LiveScannerCache
    from aitos.models.market import OrderBookSnapshot, TradeSide, TradeTick

    registry = get_data_flow_registry()
    registry.reset()
    cache = LiveScannerCache(event_bus, ["BTCUSDT"])
    now = datetime.now(timezone.utc)
    trade = TradeTick(
        symbol="BTCUSDT",
        trade_id=1,
        price=90_000.0,
        quantity=0.01,
        side=TradeSide.BUY,
        is_buyer_maker=False,
        timestamp=now,
    )
    book = OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=((89_999.0, 1.0),),
        asks=((90_001.0, 1.0),),
        last_update_id=1,
        timestamp=now,
    )

    await cache.accept_live_trade(trade)
    await cache.accept_live_order_book(book)

    trade_stage = registry.snapshot_stage("live_state_trade_handler", "BTCUSDT")
    book_stage = registry.snapshot_stage("live_state_order_book_handler", "BTCUSDT")
    assert trade_stage.latency_sample_count == 1
    assert trade_stage.latency_p50_ms is not None
    assert book_stage.latency_sample_count == 1
    assert book_stage.latency_p50_ms is not None


@pytest.mark.asyncio
async def test_live_state_handler_latency_is_recorded_when_event_is_rejected():
    from datetime import datetime, timedelta, timezone

    from aitos.forensics.data_flow_registry import get_data_flow_registry
    from aitos.intelligence.live_scanner import LiveScannerCache
    from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource

    registry = get_data_flow_registry()
    registry.reset()
    cache = LiveScannerCache(None, ["BTCUSDT"])
    stale_time = datetime.now(timezone.utc) - timedelta(seconds=60)
    event = MarketEvent(
        event_type=MarketEventType.TRADE,
        exchange="binance",
        market="usd_m_futures",
        market_type="usd_m_futures",
        symbol="BTCUSDT",
        event_time=stale_time,
        payload={
            "symbol": "BTCUSDT",
            "trade_id": 11,
            "price": 90_000.0,
            "quantity": 0.01,
            "side": "BUY",
            "is_buyer_maker": False,
            "timestamp": stale_time.isoformat(),
        },
        source=MarketSource.WEBSOCKET,
        ingest_time=datetime.now(timezone.utc),
        event_id="stale-trade-11",
        trace_id="trace-stale-trade-11",
    )

    await cache._on_trade_event(event)

    stage = registry.snapshot_stage("live_state_trade_handler", "BTCUSDT")
    assert stage.latency_sample_count == 1
    assert cache.snapshot("BTCUSDT").stale_trade_rejections == 1


@pytest.mark.asyncio
async def test_live_cache_order_flow_snapshot_tracks_only_accepted_trades():
    cache = LiveScannerCache(None, ["BTCUSDT"], max_trades=100, order_flow_max_trades=2)
    now = datetime.now(timezone.utc)
    accepted = [
        TradeTick("BTCUSDT", 1, 100.0, 2.0, TradeSide.BUY, False, now),
        TradeTick("BTCUSDT", 2, 101.0, 1.0, TradeSide.SELL, True, now),
        TradeTick("BTCUSDT", 3, 102.0, 3.0, TradeSide.BUY, False, now),
    ]

    for item in accepted:
        await cache.accept_live_trade(item)

    state = cache.snapshot("BTCUSDT")
    assert state is not None
    assert state.order_flow.trades == tuple(list(state.trades)[-2:])
    assert state.order_flow.snapshot().trade_count == 2
    assert state.order_flow.snapshot().delta == pytest.approx(2.0)


@pytest.mark.asyncio
async def test_market_data_bus_fast_path_and_redis_consumer_duplicate_are_idempotent():
    from aitos.market_data.bus import MarketDataBus
    from aitos.market_data.contracts import MarketEvent, MarketEventType

    class FakeTransport:
        def __init__(self):
            self.published = []

        async def publish(self, event):
            self.published.append(event)

    now = datetime.now(timezone.utc)
    cache = LiveScannerCache(None, ["BTCUSDT"], max_trades=100)
    transport = FakeTransport()
    market_bus = MarketDataBus(transport)

    async def dispatch(event):
        if event.event_type == MarketEventType.TRADE:
            await cache._on_trade_event(event)
        elif event.event_type == MarketEventType.BOOK_SNAPSHOT:
            await cache._on_book_event(event)

    market_bus.set_local_dispatcher(dispatch)
    trade = TradeTick("BTCUSDT", 77, 100.0, 2.0, TradeSide.BUY, False, now)
    book = OrderBookSnapshot("BTCUSDT", ((99.0, 5.0),), ((101.0, 4.0),), 700, now)
    events = (
        MarketEvent(
            event_type=MarketEventType.TRADE,
            exchange="binance",
            market="usd_m_futures",
            market_type="usd_m_futures",
            symbol="BTCUSDT",
            event_time=now,
            payload=trade.to_dict(),
            source=MarketSource.WEBSOCKET,
            event_id="trade-77",
        ),
        MarketEvent(
            event_type=MarketEventType.BOOK_SNAPSHOT,
            exchange="binance",
            market="usd_m_futures",
            market_type="usd_m_futures",
            symbol="BTCUSDT",
            event_time=now,
            payload=book.to_dict(),
            source=MarketSource.WEBSOCKET,
            event_id="book-700",
        ),
    )

    await market_bus.publish_many(list(events))
    await asyncio.wait_for(market_bus._local_dispatch_queue.join(), timeout=1.0)

    # Simulate delivery of the same committed Redis stream entries to the
    # existing consumer group after the local fast path has updated state.
    await cache._on_trade_event(events[0])
    await cache._on_book_event(events[1])

    state = cache.snapshot("BTCUSDT")
    assert state is not None
    assert [item.trade_id for item in state.trades] == [77]
    assert state.order_flow.snapshot().trade_count == 1
    assert state.order_flow.snapshot().delta == pytest.approx(2.0)
    assert state.duplicate_trade_rejections == 1
    assert state.order_book is not None
    assert state.order_book.last_update_id == 700
    assert state.duplicate_book_rejections == 1
    assert len(transport.published) == 2
    assert market_bus.local_dispatch_errors == 0
    await market_bus.shutdown_local_dispatcher()


@pytest.mark.asyncio
async def test_live_cache_deduplicates_same_event_id_across_fast_and_redis_paths():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"], max_trades=10)
    ts = datetime.now(timezone.utc)

    first_trade = TradeTick("BTCUSDT", 101, 100.0, 2.0, TradeSide.BUY, False, ts)
    replayed_trade = TradeTick("BTCUSDT", 102, 101.0, 3.0, TradeSide.BUY, False, ts)
    first_book = OrderBookSnapshot("BTCUSDT", ((99.0, 5.0),), ((101.0, 4.0),), 700, ts)
    replayed_book = OrderBookSnapshot(
        "BTCUSDT", ((99.5, 6.0),), ((101.5, 5.0),), 701, ts
    )

    trade_first = trade_event(first_trade)
    trade_first.event_id = "canonical-trade-event-101"
    trade_replay = trade_event(replayed_trade)
    trade_replay.event_id = "canonical-trade-event-101"
    book_first = book_event(first_book)
    book_first.event_id = "canonical-book-event-700"
    book_replay = book_event(replayed_book)
    book_replay.event_id = "canonical-book-event-700"

    await cache._on_trade_event(trade_first)
    await cache._on_trade_event(trade_replay)
    await cache._on_book_event(book_first)
    await cache._on_book_event(book_replay)

    state = cache.snapshot("BTCUSDT")
    assert state is not None
    assert [trade.trade_id for trade in state.trades] == [101]
    assert state.order_book is not None
    assert state.order_book.last_update_id == 700
    assert state.duplicate_event_id_rejections == 2
    assert len(state.recent_event_ids) == 2


def test_scanner_stage_trace_retains_the_source_market_event_identity():
    from aitos.forensics.data_flow_registry import get_data_flow_registry
    from aitos.intelligence.scanner import (
        _ACTIVE_SCAN_EVENT_ID,
        _ACTIVE_SCAN_TRACE_ID,
        _record_scanner_stage,
    )

    registry = get_data_flow_registry()
    registry.reset()
    trace_token = _ACTIVE_SCAN_TRACE_ID.set("md:BTCUSDT:trade-101")
    event_token = _ACTIVE_SCAN_EVENT_ID.set("trade-101")
    try:
        _record_scanner_stage("scanner_feature_wait", "BTCUSDT", 1.25)
    finally:
        _ACTIVE_SCAN_EVENT_ID.reset(event_token)
        _ACTIVE_SCAN_TRACE_ID.reset(trace_token)

    traces = registry.recent_traces(symbol="BTCUSDT")
    assert traces
    assert traces[-1]["trace_id"] == "md:BTCUSDT:trade-101"
    assert traces[-1]["event_id"] == "trade-101"


@pytest.mark.asyncio
async def test_live_cache_publishes_immutable_versioned_snapshot():
    from dataclasses import FrozenInstanceError

    cache = LiveScannerCache(None, ["BTCUSDT"], max_trades=10)
    ts = datetime.now(timezone.utc)
    trade = TradeTick("BTCUSDT", 1, 100.0, 2.0, TradeSide.BUY, False, ts)
    book = OrderBookSnapshot("BTCUSDT", ((99.0, 5.0),), ((101.0, 4.0),), 7, ts)

    await cache.accept_live_trade(trade)
    first = cache.snapshot_immutable("BTCUSDT")
    assert first is not None
    assert first.version == 1
    assert first.trades == (trade,)

    await cache.accept_live_order_book(book)
    second = cache.snapshot_immutable("BTCUSDT")
    assert second is not None
    assert second.version == 2
    assert second.trades == (trade,)
    assert second.order_book == book

    with pytest.raises(FrozenInstanceError):
        second.version = 3


@pytest.mark.asyncio
async def test_immutable_snapshot_detaches_and_freezes_nested_depth_payloads():
    cache = LiveScannerCache(None, ["BTCUSDT"], max_trades=10)
    ts = datetime.now(timezone.utc)
    event_time_ms = int(ts.timestamp() * 1000)
    depth_event = {
        "event_time_ms": event_time_ms,
        "reductions": [{"side": "bid", "price": 99.0, "quantity": 1.0}],
    }
    book = OrderBookSnapshot(
        "BTCUSDT",
        ((99.0, 5.0),),
        ((101.0, 4.0),),
        7,
        ts,
        depth_event=depth_event,
    )

    await cache.accept_live_order_book(book)
    snapshot = cache.snapshot_immutable("BTCUSDT")
    assert snapshot is not None
    assert snapshot.order_book is not None
    assert snapshot.order_book.depth_event is not None
    assert snapshot.depth_event_history

    with pytest.raises(TypeError):
        snapshot.order_book.depth_event["sequence_gap"] = True
    with pytest.raises(TypeError):
        snapshot.order_book.depth_event["reductions"][0]["quantity"] = 999.0
    with pytest.raises(TypeError):
        snapshot.depth_event_history[0]["reductions"][0]["quantity"] = 999.0

    # The caller-owned source object and canonical cache remain unchanged.
    assert book.depth_event["reductions"][0]["quantity"] == 1.0
    state = cache.snapshot("BTCUSDT")
    assert state is not None
    assert state.order_book is not book
    assert state.order_book.depth_event is not book.depth_event
    assert state.order_book.depth_event["reductions"][0]["quantity"] == 1.0
    # Immutable nested state is reused across scans instead of deep-copied
    # recursively on the event-loop thread for every snapshot.
    next_snapshot = cache.snapshot_immutable("BTCUSDT")
    assert next_snapshot is snapshot
    assert next_snapshot.order_book is snapshot.order_book
    assert next_snapshot.depth_event_history[0] is snapshot.depth_event_history[0]


@pytest.mark.asyncio
async def test_immutable_snapshot_keeps_trace_identity_at_its_market_version():
    cache = LiveScannerCache(None, ["BTCUSDT"], max_trades=10)
    ts = datetime.now(timezone.utc)

    def trade_event(trade_id, event_id, trace_id, event_time):
        return MarketEvent(
            event_type=MarketEventType.TRADE,
            exchange="binance",
            market="usd_m_futures",
            symbol="BTCUSDT",
            event_time=event_time,
            payload={
                "trade_id": trade_id,
                "price": 100.0 + trade_id,
                "quantity": 1.0,
                "side": "BUY",
                "is_buyer_maker": False,
            },
            source=MarketSource.WEBSOCKET,
            event_id=event_id,
            trace_id=trace_id,
        )

    first_event = trade_event(1, "trade-event-1", "trace-1", ts)
    await cache._on_trade_event(first_event)
    first_snapshot = cache.snapshot_immutable("BTCUSDT")
    assert first_snapshot is not None
    assert first_snapshot.last_trade_event_id == "trade-event-1"
    assert first_snapshot.last_trade_trace_id == "trace-1"

    second_event = trade_event(
        2, "trade-event-2", "trace-2", ts + timedelta(milliseconds=1)
    )
    await cache._on_trade_event(second_event)
    second_snapshot = cache.snapshot_immutable("BTCUSDT")
    assert second_snapshot is not None
    assert second_snapshot.last_trade_event_id == "trade-event-2"
    assert second_snapshot.last_trade_trace_id == "trace-2"

    # A later market event cannot rewrite the provenance of an earlier scan.
    assert first_snapshot.last_trade_event_id == "trade-event-1"
    assert first_snapshot.last_trade_trace_id == "trace-1"


class _LeaseRedis:
    def __init__(self):
        self.values = {}
        self.counters = {}

    async def eval(self, script, numkeys, *args):
        if "redis.call('exists'" in script:
            lease_key, fence_key, owner, _ttl = args
            if lease_key in self.values:
                return 0
            token = self.counters.get(fence_key, 0) + 1
            self.counters[fence_key] = token
            self.values[lease_key] = f"{owner}:{token}"
            return token
        if "redis.call('pexpire'" in script:
            lease_key, value, _ttl = args
            return int(self.values.get(lease_key) == value)
        if "redis.call('del'" in script:
            lease_key, value = args
            if self.values.get(lease_key) == value:
                del self.values[lease_key]
                return 1
            return 0
        if "return 1 end" in script:
            lease_key, value = args
            return int(self.values.get(lease_key) == value)
        raise AssertionError(f"unrecognized Redis Lua script: {script}")


@pytest.mark.asyncio
async def test_live_scanner_rejects_canonical_state_mutation_after_lease_loss():
    redis = _LeaseRedis()
    lease = RedisConsumerLease(
        redis, "stream:market.trade", "live-scanner-cache-v1", "paper-process"
    )
    assert await lease.acquire()
    context_token = bind_consumer_lease(lease)
    cache = LiveScannerCache(FakeBus(), ["BTCUSDT"], max_trades=10)
    timestamp = datetime.now(timezone.utc)
    trade = TradeTick("BTCUSDT", 1, 100.0, 2.0, TradeSide.BUY, False, timestamp)

    try:
        redis.values.pop(lease.lease_key)  # Simulate lease expiry before mutation.
        with pytest.raises(ConsumerLeaseLost):
            await cache._on_trade_event(trade_event(trade))
        state = cache.snapshot("BTCUSDT")
        assert state is not None
        assert list(state.trades) == []
        assert state.version == 0

        book = OrderBookSnapshot(
            "BTCUSDT", ((99.0, 5.0),), ((101.0, 4.0),), 7, timestamp
        )
        with pytest.raises(ConsumerLeaseLost):
            await cache._on_book_event(book_event(book))
        assert state.order_book is None
        assert state.version == 0
    finally:
        reset_consumer_lease(context_token)
        await lease.release()


@pytest.mark.asyncio
async def test_live_state_handlers_check_consumer_fence_once_per_mutation(monkeypatch):
    import aitos.intelligence.live_scanner as live_scanner

    checks = []

    async def count_fence_checks():
        checks.append("checked")

    monkeypatch.setattr(
        live_scanner, "assert_current_consumer_fence", count_fence_checks
    )
    cache = LiveScannerCache(None, ["BTCUSDT"])
    now = datetime.now(timezone.utc)
    trade = TradeTick("BTCUSDT", 9001, 90_000.0, 0.01, TradeSide.BUY, False, now)
    book = OrderBookSnapshot(
        "BTCUSDT", ((89_999.0, 1.0),), ((90_001.0, 1.0),), 9001, now
    )

    await cache.accept_live_trade(trade)
    assert len(checks) == 1
    await cache.accept_live_order_book(book)
    assert len(checks) == 2


@pytest.mark.asyncio
async def test_live_scanner_shutdown_awaits_cancelled_subscription_tasks():
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def blocked_consumer():
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.create_task(blocked_consumer())
    await started.wait()

    class _TaskSubscription:
        _task = task

        @staticmethod
        def cancel():
            task.cancel()

    cache = LiveScannerCache(None, ["BTCUSDT"])
    cache._subscriptions = [_TaskSubscription()]
    cache._initialized = True

    await cache.shutdown()

    assert cancelled.is_set()
    assert task.done()
    assert cache._subscriptions == []
    assert cache._initialized is False


@pytest.mark.asyncio
async def test_live_scanner_redis_fallback_uses_bounded_parallelism_and_ordered_updates():
    bus = FakeBus()
    cache = LiveScannerCache(bus, ["BTCUSDT"])
    await cache.initialize(direct_market_data=True)
    assert all(item[6] == 48 for item in bus.subscriptions)
    assert all(item[7] is False for item in bus.subscriptions)

    active = 0
    maximum_active = 0
    started = []

    async def delayed_handler(event):
        nonlocal active, maximum_active
        active += 1
        maximum_active = max(maximum_active, active)
        started.append(event.event_id)
        await asyncio.sleep(0.01)
        active -= 1

    cache._on_trade_event_impl = delayed_handler
    events = [
        type("Event", (), {"symbol": "BTCUSDT", "event_id": f"BTCUSDT:{i}"})()
        for i in (1, 2, 3)
    ]
    await asyncio.gather(*(cache._on_trade_event(event) for event in events))

    assert maximum_active == 1
    assert started == ["BTCUSDT:1", "BTCUSDT:2", "BTCUSDT:3"]
    await cache.shutdown()
