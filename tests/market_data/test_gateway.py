import asyncio
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource
from aitos.market_data.gateway import GatewayConfig, GatewayState, MarketDataGateway


def _event(
    source: MarketSource,
    age_seconds: float = 0,
    sequence: int = 0,
    event_type: MarketEventType = MarketEventType.TRADE,
    symbol: str = "BTCUSDT",
) -> MarketEvent:
    now = datetime.now(timezone.utc)
    return MarketEvent(
        event_type=event_type,
        exchange="binance",
        market="usd_m_futures",
        symbol=symbol,
        event_time=now - timedelta(seconds=age_seconds),
        ingest_time=now - timedelta(seconds=age_seconds),
        payload={"price": 100, "sequence": sequence},
        source=source,
        sequence=sequence,
    )


@pytest.mark.asyncio
async def test_gateway_rejects_stale_websocket_events() -> None:
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _: None,
        GatewayConfig(max_source_age_seconds=15),
    )
    assert gateway.accept(_event(MarketSource.WEBSOCKET, 20)) is False
    assert gateway.queue.qsize() == 0
    assert gateway.health.last_error is not None


@pytest.mark.asyncio
async def test_gateway_accepts_stale_rest_as_degraded_recovery() -> None:
    published = []
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        published.append,
        GatewayConfig(max_source_age_seconds=15),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(_event(MarketSource.REST, 20)) is True
    assert gateway.state is GatewayState.DEGRADED
    assert gateway.health.degraded is True


@pytest.mark.parametrize(
    "event_type",
    [MarketEventType.OPEN_INTEREST, MarketEventType.INSTRUMENT],
)
@pytest.mark.asyncio
async def test_gateway_accepts_expected_rest_polled_auxiliary_channels_without_degrading(
    event_type: MarketEventType,
) -> None:
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _: None,
        GatewayConfig(max_source_age_seconds=15),
    )
    gateway.begin_connect()
    gateway.mark_connected()

    assert gateway.accept(_event(MarketSource.REST, 20, event_type=event_type)) is True
    assert gateway.state is GatewayState.CONNECTED
    assert gateway.health.degraded is False
    assert gateway.health.last_error_stage is None


@pytest.mark.asyncio
async def test_gateway_publishes_and_exposes_queue_depth() -> None:
    published = []

    async def publish(event):
        published.append(event)

    gateway = MarketDataGateway(
        "binance", "usd_m_futures", publish, GatewayConfig(queue_capacity=1)
    )
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(_event(MarketSource.WEBSOCKET))
    assert gateway.snapshot()["queue"]["depth"] == 1
    await gateway.drain_once()
    assert gateway.state is GatewayState.CONNECTED
    assert len(published) == 1
    assert gateway.snapshot()["queue"]["depth"] == 0


@pytest.mark.asyncio
async def test_gateway_preserves_fifo_order_with_single_drain() -> None:
    published = []

    async def publish(event):
        published.append(event.sequence)

    gateway = MarketDataGateway(
        "binance", "usd_m_futures", publish, GatewayConfig(queue_capacity=8)
    )
    gateway.begin_connect()
    gateway.mark_connected()

    for sequence in range(5):
        assert gateway.accept(_event(MarketSource.WEBSOCKET, sequence=sequence))
    for _ in range(5):
        await gateway.drain_once()

    assert published == [0, 1, 2, 3, 4]


@pytest.mark.asyncio
async def test_gateway_drain_stage_telemetry_breaks_out_publisher() -> None:
    async def publish(event):
        await asyncio.sleep(0)

    gateway = MarketDataGateway("binance", "usd_m_futures", publish)
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(_event(MarketSource.WEBSOCKET))

    import aitos.forensics.root_cause_telemetry as telemetry

    telemetry.install()
    await gateway.drain_once()
    stages = gateway.snapshot()["root_cause_telemetry"]["gateway_drain_stages"]
    assert set(stages) >= {
        "queue_get",
        "queue_age_check",
        "publisher",
        "queue_task_done",
    }
    assert stages["publisher"]["count"] == 1


@pytest.mark.asyncio
async def test_gateway_records_slow_publisher_calls_separately_from_queue_wait():
    async def publish(event):
        await asyncio.sleep(0.11)

    gateway = MarketDataGateway("binance", "usd_m_futures", publish)
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(_event(MarketSource.WEBSOCKET))

    await gateway.drain_once()

    publisher = gateway.snapshot()["publisher_latency"]
    assert publisher["count"] == 1
    assert publisher["slow_operations_over_100ms"] == 1
    assert publisher["avg_ms"] >= 100.0
    assert publisher["max_ms"] >= publisher["avg_ms"]
    assert publisher["measurement"].startswith("one gateway publish call")


def test_gateway_snapshot_reuses_latency_summaries_for_one_second(monkeypatch):
    gateway = MarketDataGateway("binance", "usd_m_futures", lambda _: None)
    calls = 0
    original = gateway._latency_summary

    def counted(samples):
        nonlocal calls
        calls += 1
        return original(samples)

    monkeypatch.setattr(gateway, "_latency_summary", counted)
    gateway.snapshot()
    gateway.snapshot()
    assert calls == 3

    gateway._latency_summary_cache_at -= 2.0
    gateway.snapshot()
    assert calls == 6


@pytest.mark.asyncio
async def test_gateway_drain_once_returns_false_on_empty_queue() -> None:
    published = []

    async def publish(event):
        published.append(event)

    gateway = MarketDataGateway(
        "binance", "usd_m_futures", publish, GatewayConfig(queue_capacity=4)
    )
    assert await gateway.drain_once() is False
    assert published == []
    assert gateway.queue.qsize() == 0


@pytest.mark.asyncio
async def test_gateway_never_evicts_queued_orderbook_delta_for_trade_burst() -> None:
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _: None,
        GatewayConfig(queue_capacity=1),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    delta = _event(
        MarketSource.WEBSOCKET,
        sequence=10,
        event_type=MarketEventType.BOOK_DELTA,
    )
    trade = _event(MarketSource.WEBSOCKET, sequence=11)

    assert gateway.accept(delta) is True
    assert gateway.accept(trade) is False
    assert gateway.queue.qsize() == 1
    assert gateway.queue._queue._queue[0] is delta


@pytest.mark.asyncio
async def test_gateway_admits_book_delta_by_evicting_replaceable_trade(
    monkeypatch,
) -> None:
    from aitos.market_data.backpressure import _IndexedDeque

    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _: None,
        GatewayConfig(queue_capacity=1),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    trade = _event(MarketSource.WEBSOCKET, sequence=10)
    delta = _event(
        MarketSource.WEBSOCKET,
        sequence=11,
        event_type=MarketEventType.BOOK_DELTA,
    )

    assert gateway.accept(trade) is True

    def unexpected_iteration(_queue):
        raise AssertionError("indexed replaceable-event eviction must not scan")

    monkeypatch.setattr(_IndexedDeque, "__iter__", unexpected_iteration)
    assert gateway.accept(delta) is True
    assert gateway.queue._queue._queue[0] is delta
    assert gateway.queue.stats.replaced_oldest == 1


@pytest.mark.asyncio
async def test_gateway_degrades_when_all_queue_slots_are_sequence_critical() -> None:
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _: None,
        GatewayConfig(queue_capacity=1),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    first = _event(
        MarketSource.WEBSOCKET,
        sequence=10,
        event_type=MarketEventType.BOOK_DELTA,
    )
    second = _event(
        MarketSource.WEBSOCKET,
        sequence=11,
        event_type=MarketEventType.BOOK_DELTA,
    )

    assert gateway.accept(first) is True
    assert gateway.accept(second) is False
    assert gateway.queue._queue._queue[0] is first
    assert gateway.state is GatewayState.DEGRADED
    assert gateway.health.degraded is True


@pytest.mark.asyncio
async def test_gateway_trace_separates_source_to_ingest_from_post_ingest_age():
    now = datetime.now(timezone.utc)
    event = MarketEvent(
        event_type=MarketEventType.TRADE,
        exchange="binance",
        market="usd_m_futures",
        symbol="BTCUSDT",
        event_time=now - timedelta(seconds=4),
        ingest_time=now - timedelta(seconds=1),
        payload={"price": 100},
        source=MarketSource.WEBSOCKET,
        stage_timestamps={
            "ws_frame_received_monotonic": time.monotonic() - 1.2,
            "ws_frame_received_epoch_ms": (now - timedelta(seconds=1.2)).timestamp()
            * 1000.0,
            "ws_decode_started_monotonic": time.monotonic() - 1.19,
            "ws_decode_completed_monotonic": time.monotonic() - 1.18,
            "event_normalized_monotonic": time.monotonic() - 1.0,
        },
    )
    gateway = MarketDataGateway("binance", "usd_m_futures", lambda _: None)
    gateway.begin_connect()
    gateway.mark_connected()

    with patch("aitos.forensics.data_flow_hooks.note_trace") as note_trace:
        assert gateway.accept(event) is True

    traces = [call.kwargs["extra"] for call in note_trace.call_args_list]
    ingress = next(extra for extra in traces if extra.get("phase") == "ingress")
    assert [extra["phase"] for extra in traces] == ["ingress", "enqueued"]
    # Assert the decomposition, not a narrow wall-clock interval: CI
    # scheduling jitter can move the absolute age while the source/ingest
    # boundaries remain correct.
    assert ingress["event_age_ms"] == pytest.approx(
        ingress["source_to_ingest_ms"] + ingress["ingest_to_gateway_ms"],
        abs=1.0,
    )
    assert 2700 <= ingress["source_to_receive_ms"] <= 2900
    assert 1000 <= ingress["receive_to_gateway_ms"] <= 1400
    assert 8 <= ingress["websocket_decode_ms"] <= 12
    assert 170 <= ingress["decode_to_normalize_ms"] <= 210
    assert 2900 <= ingress["source_to_ingest_ms"] <= 3100
    assert 900 <= ingress["ingest_to_gateway_ms"] <= 1100


@pytest.mark.asyncio
async def test_gateway_coalesces_same_symbol_tickers_but_preserves_trades():
    published = []

    async def publish(event):
        published.append((event.event_type, event.sequence))

    gateway = MarketDataGateway(
        "binance", "usd_m_futures", publish, GatewayConfig(queue_capacity=3)
    )
    gateway.begin_connect()
    gateway.mark_connected()
    old_ticker = _event(
        MarketSource.WEBSOCKET, sequence=1, event_type=MarketEventType.TICKER
    )
    trade = _event(MarketSource.WEBSOCKET, sequence=2)
    new_ticker = _event(
        MarketSource.WEBSOCKET, sequence=3, event_type=MarketEventType.TICKER
    )

    assert gateway.accept(old_ticker)
    assert gateway.accept(trade)
    assert gateway.accept(new_ticker)
    assert list(gateway.queue._queue._queue) == [trade, new_ticker]
    assert gateway.queue.snapshot()["coalesced"] == 1

    await gateway.drain_once()
    await gateway.drain_once()
    assert published == [
        (MarketEventType.TRADE, 2),
        (MarketEventType.TICKER, 3),
    ]


@pytest.mark.asyncio
async def test_gateway_does_not_coalesce_tickers_across_symbols():
    gateway = MarketDataGateway(
        "binance", "usd_m_futures", lambda _: None, GatewayConfig(queue_capacity=2)
    )
    gateway.begin_connect()
    gateway.mark_connected()
    btc = _event(
        MarketSource.WEBSOCKET,
        sequence=1,
        event_type=MarketEventType.TICKER,
        symbol="BTCUSDT",
    )
    eth = _event(
        MarketSource.WEBSOCKET,
        sequence=2,
        event_type=MarketEventType.TICKER,
        symbol="ETHUSDT",
    )

    assert gateway.accept(btc)
    assert gateway.accept(eth)
    assert list(gateway.queue._queue._queue) == [btc, eth]
    assert gateway.queue.snapshot()["coalesced"] == 0


@pytest.mark.asyncio
async def test_gateway_uses_bound_market_bus_batch_publisher_when_available():
    class BatchPublisher:
        def __init__(self):
            self.single = []
            self.batches = []

        async def publish(self, event):
            self.single.append(event)

        async def publish_many(self, events):
            self.batches.append(list(events))

    publisher = BatchPublisher()
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        publisher.publish,
        GatewayConfig(queue_capacity=8, publish_batch_size=8),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    events = [_event(MarketSource.WEBSOCKET, sequence=i) for i in range(5)]
    for event in events:
        assert gateway.accept(event)

    assert await gateway.drain_once() is True
    assert publisher.single == []
    assert publisher.batches == [events]
    assert gateway.queue.qsize() == 0


@pytest.mark.asyncio
async def test_concurrent_drain_workers_preserve_fifo_across_publish_batches():
    class OrderedBatchPublisher:
        def __init__(self):
            self.batches = []

        async def publish(self, event):
            raise AssertionError("single-event path should not be used")

        async def publish_many(self, events):
            await asyncio.sleep(0.01)
            self.batches.append([event.sequence for event in events])

    publisher = OrderedBatchPublisher()
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        publisher.publish,
        GatewayConfig(queue_capacity=8, publish_batch_size=3),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    for sequence in range(8):
        assert gateway.accept(_event(MarketSource.WEBSOCKET, sequence=sequence))

    await asyncio.gather(*(gateway.drain_once() for _ in range(3)))

    assert publisher.batches == [[0, 1, 2], [3, 4, 5], [6, 7]]


@pytest.mark.asyncio
async def test_gateway_microbatches_events_with_a_bounded_collection_window():
    class BatchPublisher:
        def __init__(self):
            self.single = []
            self.batches = []

        async def publish(self, event):
            self.single.append(event.sequence)

        async def publish_many(self, events):
            self.batches.append([event.sequence for event in events])

    publisher = BatchPublisher()
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        publisher.publish,
        GatewayConfig(
            queue_capacity=8,
            publish_batch_size=8,
            publish_batch_window_seconds=0.01,
        ),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(_event(MarketSource.WEBSOCKET, sequence=1))
    assert gateway.accept(_event(MarketSource.WEBSOCKET, sequence=2))

    await gateway.drain_once()

    assert publisher.batches == [[1, 2]]
    assert publisher.single == []


def test_mark_connected_preserves_degraded_state_until_stale_ratio_recovers():
    gateway = MarketDataGateway("binance", "usd_m_futures", lambda _: None)
    gateway.health.record_event(stale=True)
    gateway.health.record_reject("stale_websocket", "stale")
    gateway.mark_connected()
    assert gateway.state is GatewayState.DEGRADED

    for _ in range(20):
        gateway.health.record_event()
        gateway.health.record_accept()
    gateway.mark_connected()

    assert gateway.state is GatewayState.CONNECTED


@pytest.mark.asyncio
async def test_gateway_separates_per_event_queue_wait_from_batch_fill_window():
    async def publish(_event):
        return None

    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        publish,
        GatewayConfig(
            queue_capacity=8,
            publish_batch_size=8,
            publish_batch_window_seconds=0.002,
        ),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    event = _event(MarketSource.WEBSOCKET)
    assert gateway.accept(event)
    await asyncio.sleep(0.02)

    await gateway.drain_once()

    snapshot = gateway.snapshot()
    assert snapshot["queue_wait_latency"]["count"] == 1
    assert snapshot["queue_wait_latency"]["p50_ms"] >= 15.0
    assert snapshot["batch_fill_latency"]["count"] == 1
    assert snapshot["batch_fill_latency"]["max_ms"] < 20.0
    assert snapshot["queue_wait_metadata_pending"] == 0


@pytest.mark.asyncio
async def test_gateway_queue_wait_metadata_stays_bounded_under_ticker_coalescing():
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _event: None,
        GatewayConfig(queue_capacity=2),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    for sequence in range(100):
        assert gateway.accept(
            _event(
                MarketSource.WEBSOCKET,
                sequence=sequence,
                event_type=MarketEventType.TICKER,
            )
        )

    snapshot = gateway.snapshot()
    assert snapshot["queue"]["depth"] == 1
    assert snapshot["queue_wait_metadata_pending"] <= 4


@pytest.mark.asyncio
async def test_gateway_requeues_failed_batch_ahead_of_newer_events_without_dropping():
    class FailOnceBatchPublisher:
        def __init__(self):
            self.attempts = []
            self.fail = True
            self.on_failure = None

        async def publish(self, event):
            self.attempts.append([event.sequence])

        async def publish_many(self, events):
            self.attempts.append([event.sequence for event in events])
            if self.fail:
                self.fail = False
                self.on_failure()
                raise asyncio.TimeoutError()

    publisher = FailOnceBatchPublisher()
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        publisher.publish,
        GatewayConfig(
            queue_capacity=8,
            publish_batch_size=2,
            publish_batch_window_seconds=0,
        ),
    )
    publisher.on_failure = lambda: gateway.accept(
        _event(MarketSource.WEBSOCKET, sequence=3)
    )
    gateway.begin_connect()
    gateway.mark_connected()
    events = [_event(MarketSource.WEBSOCKET, sequence=sequence) for sequence in (1, 2)]
    for event in events:
        assert gateway.accept(event)

    with pytest.raises(asyncio.TimeoutError):
        await gateway.drain_once()

    assert gateway.queue.qsize() == 1
    assert list(gateway._publish_retry_batch) == events
    assert gateway.queue._queue._queue[0].sequence == 3
    assert gateway.snapshot()["publish_retry"] == {"depth": 2, "capacity": 2}
    assert gateway.health.dropped_events == 0
    assert gateway.snapshot()["freshness_policy"]["failed_publish"] == (
        "bounded_retry_batch_before_new_events"
    )

    assert await gateway.drain_once() is True
    assert publisher.attempts == [[1, 2], [1, 2]]
    assert gateway.queue.qsize() == 1
    assert gateway.queue._queue._queue[0].sequence == 3

    assert await gateway.drain_once() is True
    assert publisher.attempts == [[1, 2], [1, 2], [3]]
    assert gateway.queue.qsize() == 0
    assert gateway.health.published_events == 3


@pytest.mark.asyncio
async def test_gateway_drops_retry_batch_when_original_event_age_expires():
    attempts = 0
    published = []

    async def publish(item):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise asyncio.TimeoutError()
        published.append(item.sequence)

    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        publish,
        GatewayConfig(
            queue_capacity=2,
            publish_batch_size=1,
            publish_batch_window_seconds=0,
            max_queue_age_seconds=0.01,
        ),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(_event(MarketSource.WEBSOCKET, sequence=7))

    with pytest.raises(asyncio.TimeoutError):
        await gateway.drain_once()

    assert gateway.snapshot()["publish_retry"]["depth"] == 1
    await asyncio.sleep(0.03)
    assert await gateway.drain_once() is False

    assert published == []
    assert gateway.snapshot()["publish_retry"]["depth"] == 0
    await asyncio.wait_for(gateway.queue._queue.join(), timeout=0.2)


@pytest.mark.asyncio
async def test_ticker_ingress_coalesces_without_iterating_the_queue(monkeypatch):
    """Repeated ticker updates use the keyed index, not a linear deque scan."""
    from aitos.market_data.backpressure import _IndexedDeque

    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _: None,
        GatewayConfig(queue_capacity=10_000),
    )
    gateway.begin_connect()
    gateway.mark_connected()

    for sequence in range(100):
        assert gateway.accept(
            _event(
                MarketSource.WEBSOCKET,
                sequence=sequence,
                event_type=MarketEventType.TICKER,
                symbol=f"COIN{sequence}USDT",
            )
        )

    def unexpected_iteration(_queue):
        raise AssertionError("indexed ticker coalescing must not iterate the queue")

    monkeypatch.setattr(_IndexedDeque, "__iter__", unexpected_iteration)
    for sequence in range(100, 5_000):
        assert gateway.accept(
            _event(
                MarketSource.WEBSOCKET,
                sequence=sequence,
                event_type=MarketEventType.TICKER,
                symbol=f"COIN{sequence % 100}USDT",
            )
        )

    assert gateway.queue.qsize() == 100
    assert gateway.queue.stats.accepted == 5_000
    assert gateway.queue.stats.coalesced == 4_900
    latest = [gateway.queue.get_nowait() for _ in range(100)]
    assert {event.symbol for event in latest} == {
        f"COIN{index}USDT" for index in range(100)
    }
    assert {event.sequence for event in latest} == set(range(4_900, 5_000))


@pytest.mark.asyncio
async def test_full_protected_queue_drops_without_linear_scan(monkeypatch):
    from aitos.market_data.backpressure import _IndexedDeque

    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _: None,
        GatewayConfig(queue_capacity=2),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    for sequence in range(2):
        assert gateway.accept(
            _event(
                MarketSource.WEBSOCKET,
                sequence=sequence,
                event_type=MarketEventType.BOOK_DELTA,
                symbol="BTCUSDT",
            )
        )

    def unexpected_iteration(_queue):
        raise AssertionError("protected-event overflow must not scan the queue")

    monkeypatch.setattr(_IndexedDeque, "__iter__", unexpected_iteration)
    assert not gateway.accept(
        _event(
            MarketSource.WEBSOCKET,
            sequence=2,
            event_type=MarketEventType.TRADE,
            symbol="BTCUSDT",
        )
    )
    assert gateway.queue.qsize() == 2
    assert gateway.queue.stats.dropped == 1
    assert [
        gateway.queue.get_nowait().sequence,
        gateway.queue.get_nowait().sequence,
    ] == [0, 1]


@pytest.mark.asyncio
async def test_gateway_nonempty_drain_skips_wait_for_for_queue_get(monkeypatch):
    class BatchPublisher:
        async def publish(self, _event):
            raise AssertionError("batch publisher should be used")

        async def publish_many(self, _events):
            return None

    publisher = BatchPublisher()
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        publisher.publish,
        GatewayConfig(
            queue_capacity=8,
            publish_batch_size=8,
            publish_batch_window_seconds=0.0,
        ),
    )
    gateway.begin_connect()
    gateway.mark_connected()
    assert gateway.accept(_event(MarketSource.WEBSOCKET, sequence=1))
    assert gateway.accept(_event(MarketSource.WEBSOCKET, sequence=2))

    waited = []

    async def tracked_wait_for(awaitable, timeout):
        waited.append(awaitable.cr_code.co_name)
        return await awaitable

    monkeypatch.setattr(asyncio, "wait_for", tracked_wait_for)
    assert await gateway.drain_once() is True

    assert waited == ["publish_many"]
