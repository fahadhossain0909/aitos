import asyncio
from types import SimpleNamespace

import pytest

from aitos.eventbus.redis_bus import EventBus


class PendingRedis:
    def __init__(self, idle_ms=0):
        self.idle_ms = idle_ms
        self.calls = []

    async def xinfo_groups(self, stream):
        names = ["scanner", "book-cache", *(f"group-{index}" for index in range(10))]
        return [{"name": name, "lag": 0, "last-delivered-id": "0-0"} for name in names]

    async def xrange(self, stream, *, min, max, count):
        return []

    async def xpending_range(self, stream, group, *, min, max, count):
        self.calls.append((stream, group, min, max, count))
        values = self.idle_ms if isinstance(self.idle_ms, list) else [self.idle_ms]
        return [{"time_since_delivered": value} for value in values[:count]]


@pytest.mark.asyncio
async def test_queue_lag_seconds_reports_oldest_pending_idle_age():
    redis = PendingRedis(idle_ms=12_500)
    bus = EventBus(redis)
    bus._known_topics.update({"market.trade.BTCUSDT", "market.book.delta.BTCUSDT"})
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner"),
        SimpleNamespace(topic_pattern="market.book.*", group="book-cache"),
    ]

    lag = await bus.queue_lag_seconds()

    assert lag == 12.5
    assert len(redis.calls) == 2
    assert all(call[4] == 100 for call in redis.calls)


@pytest.mark.asyncio
async def test_queue_lag_seconds_returns_none_when_no_subscribed_topics():
    redis = PendingRedis()
    bus = EventBus(redis)
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    assert await bus.queue_lag_seconds() is None
    assert redis.calls == []


@pytest.mark.asyncio
async def test_queue_lag_seconds_keeps_unknown_when_pending_api_unavailable():
    class UnsupportedRedis:
        async def xinfo_groups(self, *args, **kwargs):
            raise NotImplementedError

    bus = EventBus(UnsupportedRedis())
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    assert await bus.queue_lag_seconds() is None


@pytest.mark.asyncio
async def test_queue_lag_seconds_bounds_group_queries():
    redis = PendingRedis(idle_ms=250)
    bus = EventBus(redis)
    bus._known_topics.update(f"market.trade.{index}" for index in range(10))
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group=f"group-{index}")
        for index in range(10)
    ]

    lag = await bus.queue_lag_seconds(max_groups=3)

    assert lag == 0.25
    assert len(redis.calls) == 3


def test_queue_lag_seconds_rejects_invalid_query_bound():
    bus = EventBus(PendingRedis())
    with pytest.raises(ValueError):
        asyncio.run(bus.queue_lag_seconds(max_groups=0))


@pytest.mark.asyncio
async def test_queue_lag_seconds_uses_max_idle_not_first_stream_id():
    # XPENDING is ordered by stream ID, which is not the same as idle age.
    redis = PendingRedis(idle_ms=[250, 18_000, 900])
    bus = EventBus(redis)
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    assert await bus.queue_lag_seconds() == 18.0
    assert redis.calls[0][4] == 100


@pytest.mark.asyncio
async def test_queue_lag_seconds_includes_oldest_unread_stream_entry(monkeypatch):
    from aitos.eventbus import redis_bus

    now_ms = 1_800_000_000_000
    monkeypatch.setattr(redis_bus.time, "time", lambda: now_ms / 1000)

    class UnreadRedis(PendingRedis):
        async def xinfo_groups(self, stream):
            return [{"name": "scanner", "lag": 4, "last-delivered-id": "1000-0"}]

        async def xrange(self, stream, *, min, max, count):
            assert min == "(1000-0"
            assert count == 1
            return [(f"{now_ms - 3_500}-0", {b"payload": b"unread"})]

    bus = EventBus(UnreadRedis())
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    assert await bus.queue_lag_seconds() == 3.5


@pytest.mark.asyncio
async def test_queue_lag_seconds_returns_unknown_for_missing_consumer_group():
    class MissingGroupRedis:
        async def xinfo_groups(self, stream):
            return []

    bus = EventBus(MissingGroupRedis())
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    assert await bus.queue_lag_seconds() is None


@pytest.mark.asyncio
async def test_queue_pressure_snapshot_reports_unread_and_pending_counts(monkeypatch):
    from aitos.eventbus import redis_bus

    monkeypatch.setattr(redis_bus.time, "time", lambda: 1_800_000_000.0)

    class PressureRedis(PendingRedis):
        async def xinfo_groups(self, stream):
            return [
                {
                    "name": "scanner",
                    "lag": 4,
                    "last-delivered-id": "1000-0",
                }
            ]

        async def xpending(self, stream, group):
            return {"pending": 7}

        async def xrange(self, stream, *, min, max, count):
            return [(f"{1_799_999_996_500}-0", {b"payload": b"unread"})]

    redis = PressureRedis(idle_ms=12_500)
    bus = EventBus(redis)
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    pressure = await bus.queue_pressure_snapshot()

    assert pressure == {
        "groups_observed": 1,
        "unread_count": 4,
        "pending_count": 7,
        "pending_count_exact": True,
        "oldest_unread_age_seconds": 3.5,
        "oldest_pending_idle_seconds": 12.5,
        "oldest_available_age_seconds": 3.5,
        "max_age_seconds": 12.5,
        # Unread entries still exist after the cursor, so this is backlog,
        # not proof that retention trimmed undelivered entries.
        "trimmed_ahead_groups": 0,
        "trimmed_streams": [],
    }


@pytest.mark.asyncio
async def test_queue_pressure_snapshot_does_not_flag_trim_when_group_is_caught_up(
    monkeypatch,
):
    from aitos.eventbus import redis_bus

    monkeypatch.setattr(redis_bus.time, "time", lambda: 1_800_000_000.0)

    class CaughtUpRedis(PendingRedis):
        async def xinfo_groups(self, stream):
            return [
                {
                    "name": "scanner",
                    "lag": 0,
                    "last-delivered-id": "1799999996600-0",
                }
            ]

        async def xpending(self, stream, group):
            return {"pending": 0}

        async def xrange(self, stream, *, min, max, count):
            return [(f"{1_799_999_996_500}-0", {b"payload": b"entry"})]

    bus = EventBus(CaughtUpRedis(idle_ms=0))
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    pressure = await bus.queue_pressure_snapshot()

    assert pressure["trimmed_ahead_groups"] == 0
    assert pressure["trimmed_streams"] == []
    assert pressure["oldest_available_age_seconds"] == 3.5


@pytest.mark.asyncio
async def test_queue_lag_is_unknown_when_unread_entries_were_trimmed():
    class TrimmedRedis:
        async def xinfo_groups(self, stream):
            return [{"name": "scanner", "lag": 5, "last-delivered-id": "1000-0"}]

        async def xrange(self, stream, *, min, max, count):
            return []

    bus = EventBus(TrimmedRedis())
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    # Unread entries are gone from the capped stream: report unknown rather
    # than a healthy zero-second backlog.
    assert await bus.queue_lag_seconds() is None
    assert bus._trimmed_unread_detected == 1


@pytest.mark.asyncio
async def test_queue_pressure_snapshot_flags_trim_only_when_unread_entries_are_missing(
    monkeypatch,
):
    from aitos.eventbus import redis_bus

    monkeypatch.setattr(redis_bus.time, "time", lambda: 1_800_000_000.0)

    class TrimmedRedis(PendingRedis):
        async def xinfo_groups(self, stream):
            return [
                {
                    "name": "scanner",
                    "lag": 4,
                    "last-delivered-id": "1000-0",
                }
            ]

        async def xrange(self, stream, *, min, max, count):
            if min == "-":
                return [("2000-0", {b"payload": b"newest retained"})]
            assert min == "(1000-0"
            return []

        async def xpending(self, stream, group):
            return {"pending": 0}

    bus = EventBus(TrimmedRedis())
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner")
    ]

    pressure = await bus.queue_pressure_snapshot()

    assert pressure["unread_count"] == 4
    assert pressure["trimmed_ahead_groups"] == 1
    assert pressure["trimmed_streams"] == ["stream:market.trade.BTCUSDT"]
    assert bus._trimmed_unread_detected == 1


@pytest.mark.asyncio
async def test_queue_pressure_flags_trim_via_entries_added_read_counter_gap(
    monkeypatch,
):
    """Redis lag counts only retained entries; entries-added - entries-read
    exposes undelivered entries that MAXLEN already trimmed."""
    from aitos.eventbus import redis_bus

    monkeypatch.setattr(redis_bus.time, "time", lambda: 1_800_000_000.0)

    class TrimmedCounterRedis(PendingRedis):
        async def xinfo_stream(self, stream):
            return {"entries-added": 945_421, "length": 10_001}

        async def xinfo_groups(self, stream):
            return [
                {
                    "name": "market-persistence",
                    "lag": 10_001,
                    "entries-read": 935_418,  # 10_003 undelivered > 10_001 retained
                    "last-delivered-id": "1798383447196-9",
                }
            ]

        async def xrange(self, stream, *, min, max, count):
            if min == "-":
                return [("1798383447196-12", {b"payload": b"oldest retained"})]
            return [("1798383447196-12", {b"payload": b"unread backlog"})]

        async def xpending(self, stream, group):
            return {"pending": 1}

    bus = EventBus(TrimmedCounterRedis(idle_ms=1))
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="market-persistence")
    ]

    pressure = await bus.queue_pressure_snapshot()
    assert pressure["trimmed_ahead_groups"] == 1
    assert pressure["trimmed_streams"] == ["stream:market.trade.BTCUSDT"]
    assert bus._trimmed_unread_detected == 1
    assert await bus.queue_lag_seconds() is None


@pytest.mark.asyncio
async def test_queue_pressure_does_not_flag_trim_for_retained_backlog_with_counters(
    monkeypatch,
):
    from aitos.eventbus import redis_bus

    monkeypatch.setattr(redis_bus.time, "time", lambda: 1_800_000_000.0)

    class HealthyBacklogRedis(PendingRedis):
        async def xinfo_stream(self, stream):
            return {"entries-added": 100, "length": 100}

        async def xinfo_groups(self, stream):
            return [
                {
                    "name": "market-persistence",
                    "lag": 4,
                    "entries-read": 96,
                    "last-delivered-id": "1000-0",
                }
            ]

        async def xrange(self, stream, *, min, max, count):
            return [("1799999996500-0", {b"payload": b"unread"})]

        async def xpending(self, stream, group):
            return {"pending": 0}

    bus = EventBus(HealthyBacklogRedis(idle_ms=0))
    bus._known_topics.add("market.trade.BTCUSDT")
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="market-persistence")
    ]

    pressure = await bus.queue_pressure_snapshot()
    assert pressure["trimmed_ahead_groups"] == 0
    assert pressure["trimmed_streams"] == []
    assert bus._trimmed_unread_detected == 0


def test_stream_event_decode_is_shared_across_consumer_groups(monkeypatch):
    from aitos.core.contracts import Event

    bus = EventBus(PendingRedis())
    raw = Event(
        topic="market.trade.BTCUSDT",
        payload={"price": 100.0, "nested": {"size": 2}},
        source_module="test",
    ).to_wire()
    calls = 0
    original = Event.from_wire.__func__

    def counted(cls, fields):
        nonlocal calls
        calls += 1
        return original(cls, fields)

    monkeypatch.setattr(Event, "from_wire", classmethod(counted))
    first = bus._decode_stream_event("stream:market.trade.BTCUSDT", "10-0", raw)
    second = bus._decode_stream_event("stream:market.trade.BTCUSDT", "10-0", raw)

    assert first is not second
    assert first.payload == second.payload
    assert first.payload is not second.payload
    first.payload["handler_annotation"] = "first"
    assert "handler_annotation" not in second.payload
    assert first.payload["nested"] is second.payload["nested"]
    with pytest.raises(TypeError):
        first.payload["nested"]["size"] = 99
    assert second.payload["nested"]["size"] == 2
    assert calls == 1
    assert bus._decoded_event_cache_hits == 1
    assert bus._decoded_event_cache_misses == 1


def test_stream_event_decode_cache_separates_stream_entries():
    from aitos.core.contracts import Event

    bus = EventBus(PendingRedis())
    raw = Event(
        topic="market.trade.BTCUSDT",
        payload={"price": 100.0},
        source_module="test",
    ).to_wire()

    first = bus._decode_stream_event("stream:market.trade.BTCUSDT", "10-0", raw)
    second = bus._decode_stream_event("stream:market.trade.BTCUSDT", "11-0", raw)
    third = bus._decode_stream_event("stream:market.trade.ETHUSDT", "10-0", raw)

    assert first is not second
    assert first is not third
    assert bus._decoded_event_cache_misses == 3
    assert len(bus._decoded_event_cache) == 3


def test_stream_event_decode_cache_evicts_oldest_when_full(monkeypatch):
    from aitos.core.contracts import Event
    from aitos.eventbus import redis_bus

    entry_ids = ("10-0", "11-0", "12-0")

    monkeypatch.setattr(redis_bus, "DECODED_EVENT_CACHE_MAX_ENTRIES", 2)
    bus = EventBus(PendingRedis())
    raw = Event(
        topic="market.trade.BTCUSDT",
        payload={"price": 100.0},
        source_module="test",
    ).to_wire()

    for entry_id in entry_ids:
        bus._decode_stream_event("stream:market.trade.BTCUSDT", entry_id, raw)

    assert len(bus._decoded_event_cache) == 2
    assert (
        "stream:market.trade.BTCUSDT",
        "10-0",
        raw["event_id"],
    ) not in bus._decoded_event_cache


def test_stream_event_decode_cache_expires_entries(monkeypatch):
    from aitos.core.contracts import Event
    from aitos.eventbus import redis_bus

    now = [100.0]
    monkeypatch.setattr(redis_bus.time, "monotonic", lambda: now[0])
    bus = EventBus(PendingRedis())
    raw = Event(
        topic="market.trade.BTCUSDT",
        payload={"price": 100.0},
        source_module="test",
    ).to_wire()

    bus._decode_stream_event("stream:market.trade.BTCUSDT", "10-0", raw)
    now[0] += redis_bus.DECODED_EVENT_CACHE_TTL_SECONDS + 0.01
    bus._decode_stream_event("stream:market.trade.BTCUSDT", "10-0", raw)

    assert bus._decoded_event_cache_misses == 2
    assert bus._decoded_event_cache_hits == 0


@pytest.mark.asyncio
async def test_queue_pressure_prioritizes_market_trade_groups():
    class OrderedRedis(PendingRedis):
        def __init__(self):
            super().__init__()
            self.stream_order = []

        async def xinfo_groups(self, stream):
            self.stream_order.append(stream)
            return [{"name": "trade", "lag": 0, "last-delivered-id": "0-0"}]

        async def xpending(self, stream, group):
            return {"pending": 0}

    redis = OrderedRedis()
    bus = EventBus(redis)
    bus._known_topics.update(
        {
            "market.ticker.BTCUSDT",
            "market.book.snapshot.BTCUSDT",
            "market.kline.BTCUSDT",
            "market.trade.BTCUSDT",
        }
    )
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.ticker.*", group="trade"),
        SimpleNamespace(topic_pattern="market.book.*", group="trade"),
        SimpleNamespace(topic_pattern="market.kline.*", group="trade"),
        SimpleNamespace(topic_pattern="market.trade.*", group="trade"),
    ]

    await bus.queue_pressure_snapshot(max_groups=1)

    assert redis.stream_order == ["stream:market.trade.BTCUSDT"]


@pytest.mark.asyncio
async def test_idle_consumer_pruning_only_removes_old_records_without_pending_entries():
    class ConsumerRedis(PendingRedis):
        def __init__(self):
            super().__init__()
            self.deleted = []

        async def xinfo_consumers(self, stream, group):
            return [
                {"name": "current", "pending": 0, "idle": 99_000_000},
                {"name": "stale-idle", "pending": 0, "idle": 3_700_000},
                {"name": "stale-pending", "pending": 1, "idle": 99_000_000},
                {"name": "recent", "pending": 0, "idle": 1_000},
            ]

        async def xgroup_delconsumer(self, stream, group, consumer):
            self.deleted.append((stream, group, consumer))
            return 1

    redis = ConsumerRedis()
    bus = EventBus(redis)

    await bus._prune_idle_consumer_records(
        "stream:market.trade", "market-persistence", "current"
    )

    assert redis.deleted == [
        ("stream:market.trade", "market-persistence", "stale-idle")
    ]
    assert bus._stale_consumer_records_pruned == 1



@pytest.mark.asyncio
async def test_queue_pressure_snapshot_skips_streams_not_created_yet():
    class PartiallyInitializedRedis(PendingRedis):
        async def xinfo_groups(self, stream):
            if "market.trade" in stream:
                raise RuntimeError("no such key")
            return [
                {
                    "name": "book-cache",
                    "lag": 0,
                    "last-delivered-id": "0-0",
                }
            ]

        async def xpending(self, stream, group):
            return {"pending": 0}

    bus = EventBus(PartiallyInitializedRedis())
    bus._known_topics.update(
        {"market.trade.BTCUSDT", "market.book.delta.BTCUSDT"}
    )
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade.*", group="scanner"),
        SimpleNamespace(topic_pattern="market.book.*", group="book-cache"),
    ]

    pressure = await bus.queue_pressure_snapshot()

    assert pressure is not None
    assert pressure["groups_observed"] == 1
    assert pressure["unread_count"] == 0
    assert pressure["pending_count"] == 0
