import asyncio
import os
import uuid
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from aitos.data.postgres_repository import PostgresMarketDataRepository
from aitos.market_data.bus import market_event_to_wire
from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource
from aitos.market_data.persistence_sink import CanonicalMarketDataPersistenceSink


class FakeRepository:
    def __init__(self):
        self.trades = []
        self.books = []
        self.depth_events = []
        self.versioned_events = []
        self.versioned_batch_calls = 0

    async def save_market_event_versioned(self, event):
        self.versioned_events.append(event)

    async def save_market_events_versioned(self, events):
        self.versioned_batch_calls += 1
        self.versioned_events.extend(events)

    async def save_depth_events(self, events):
        self.depth_events.extend(events)

    async def save_trade_ticks(self, trades):
        self.trades.extend(trades)

    async def save_order_book_snapshots(self, books):
        self.books.extend(books)


def event(event_type, payload, symbol="BTCUSDT"):
    now = datetime.now(timezone.utc)
    return MarketEvent(
        event_type=event_type,
        exchange="binance",
        market="usd_m_futures",
        market_type="usd_m_futures",
        symbol=symbol,
        event_time=now,
        payload=payload,
        source=MarketSource.WEBSOCKET,
        ingest_time=now,
    )


def make_sink(repo, queue_capacity=10_000):
    return CanonicalMarketDataPersistenceSink(
        None,
        repo,
        queue_capacity=queue_capacity,
        workers=1,
    )


def trade_event(trade_id=7, symbol="BTCUSDT"):
    return event(
        MarketEventType.TRADE,
        {
            "symbol": symbol,
            "trade_id": trade_id,
            "price": 90000.0,
            "quantity": 1.0,
            "side": "BUY",
            "is_buyer_maker": False,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
        symbol=symbol,
    )


@pytest.mark.asyncio
async def test_server_latency_diagnostics_refresh_is_opt_in_and_throttled(
    monkeypatch,
):
    class ServerLatencyRepository(FakeRepository):
        def __init__(self):
            super().__init__()
            self.server_latency_calls = 0

        async def insert_server_latency_snapshot(self):
            self.server_latency_calls += 1
            return {"trade_ticks": {"status": "correlated"}}

    monkeypatch.setenv("AITOS_CLICKHOUSE_SERVER_LATENCY_DIAGNOSTICS", "true")
    monkeypatch.setenv(
        "AITOS_CLICKHOUSE_SERVER_LATENCY_DIAGNOSTICS_INTERVAL_SECONDS", "60"
    )
    repo = ServerLatencyRepository()
    sink = make_sink(repo)

    await sink.refresh_server_latency_snapshot(force=True)
    await sink.refresh_server_latency_snapshot()

    assert repo.server_latency_calls == 1
    assert sink.snapshot()["server_latency_snapshot"] == {
        "trade_ticks": {"status": "correlated"}
    }
    assert sink.snapshot()["server_latency_diagnostics_enabled"] is True


@pytest.mark.asyncio
async def test_persistence_sink_batches_trade():
    repo = FakeRepository()
    sink = make_sink(repo)
    await sink._persist_batch([trade_event()])
    assert len(repo.trades) == 1
    assert repo.trades[0].trade_id == 7


@pytest.mark.asyncio
async def test_non_anchor_book_is_filtered_before_persistence():
    repo = FakeRepository()
    sink = make_sink(repo)
    await sink._enqueue(
        event(
            MarketEventType.BOOK_SNAPSHOT,
            {
                "bids": [{"price": 99.0, "quantity": 2.0}],
                "asks": [{"price": 101.0, "quantity": 2.0}],
                "last_update_id": 8,
            },
            symbol="ETHUSDT",
        )
    )
    assert sink.snapshot()["queue_depth"] == 0
    assert sink.snapshot()["filtered"] == 1
    assert repo.books == []


@pytest.mark.asyncio
async def test_history_enqueue_never_waits_for_clickhouse():
    repo = FakeRepository()
    sink = make_sink(repo, queue_capacity=2)

    await sink._enqueue(trade_event(8))

    assert sink.snapshot()["queue_depth"] == 1
    assert sink.snapshot()["rejected"] == 0
    assert repo.trades == []


@pytest.mark.asyncio
async def test_non_anchor_trade_is_filtered_from_history_queue():
    repo = FakeRepository()
    sink = make_sink(repo, queue_capacity=2)

    await sink._enqueue(trade_event(99, symbol="ETHUSDT"))

    assert sink.snapshot()["queue_depth"] == 0
    assert sink.snapshot()["filtered"] == 1


@pytest.mark.asyncio
async def test_history_queue_overflow_fails_handler_so_source_is_not_acked():
    repo = FakeRepository()
    sink = make_sink(repo, queue_capacity=1)

    await sink._enqueue(trade_event(9))
    with pytest.raises(RuntimeError, match="queue is full"):
        await sink._enqueue(trade_event(10))

    assert sink.snapshot()["queue_depth"] == 1
    assert sink.snapshot()["rejected"] == 1
    assert repo.trades == []


@pytest.mark.asyncio
async def test_only_btc_ltc_books_enter_history_queue():
    repo = FakeRepository()
    sink = make_sink(repo, queue_capacity=4)

    await sink._enqueue(
        event(
            MarketEventType.BOOK_SNAPSHOT,
            {
                "bids": [{"price": 99.0, "quantity": 2.0}],
                "asks": [{"price": 101.0, "quantity": 2.0}],
                "last_update_id": 11,
            },
            symbol="ETHUSDT",
        )
    )
    await sink._enqueue(
        event(
            MarketEventType.BOOK_SNAPSHOT,
            {
                "bids": [{"price": 99.0, "quantity": 2.0}],
                "asks": [{"price": 101.0, "quantity": 2.0}],
                "last_update_id": 12,
            },
            symbol="BTCUSDT",
        )
    )

    assert sink.snapshot()["queue_depth"] == 1
    assert sink._queue.get_nowait()[0].symbol == "BTCUSDT"


@pytest.mark.asyncio
async def test_persistence_capacity_telemetry_tracks_admission_and_batch_size():
    # The forensics module installs the persistence-sink instrumentation at
    # import time in the normal application startup path.
    import aitos.forensics.root_cause_telemetry  # noqa: F401

    repo = FakeRepository()
    sink = make_sink(repo)
    first = trade_event(20)
    second = trade_event(21)

    await sink._enqueue(first)
    await sink._enqueue(second)
    await sink._persist_batch([first, second])

    telemetry = sink.snapshot()["root_cause_telemetry"]
    capacity = telemetry["capacity"]
    assert capacity["enqueued"] == 2
    assert capacity["rejected"] == 0
    assert capacity["batches"] == 1
    assert capacity["batch_events"] == 2
    assert capacity["avg_batch_size"] == 2.0
    assert capacity["min_batch_size"] == 2
    assert capacity["max_batch_size"] == 2
    assert telemetry["batch_write"]["count"] == 1


@pytest.mark.asyncio
async def test_persistence_capacity_telemetry_tracks_rejected_history():
    import aitos.forensics.root_cause_telemetry  # noqa: F401

    repo = FakeRepository()
    sink = make_sink(repo, queue_capacity=1)
    await sink._enqueue(trade_event(30))
    with pytest.raises(RuntimeError, match="queue is full"):
        await sink._enqueue(trade_event(31))

    capacity = sink.snapshot()["root_cause_telemetry"]["capacity"]
    assert capacity["enqueued"] == 1
    assert capacity["rejected"] == 1
    assert capacity["max_queue_depth"] == 1


@pytest.mark.asyncio
async def test_book_delta_is_persisted_without_snapshot_sampling():
    repo = FakeRepository()
    sink = make_sink(repo)
    delta = event(
        MarketEventType.BOOK_DELTA,
        {
            "first_update_id": 101,
            "final_update_id": 101,
            "previous_update_id": 100,
            "bids": [[100.0, 3.0]],
            "asks": [[101.0, 4.0]],
        },
    )
    await sink._enqueue(delta)
    assert sink.snapshot()["queue_depth"] == 1
    assert sink.snapshot()["filtered"] == 0

    await sink._persist_batch([delta])

    assert len(repo.depth_events) == 1
    assert repo.depth_events[0]["symbol"] == "BTCUSDT"
    assert repo.depth_events[0]["payload"]["final_update_id"] == 101


@pytest.mark.asyncio
async def test_spot_ticker_is_persisted_with_market_identity_and_revision():
    repo = FakeRepository()
    sink = make_sink(repo)
    now = datetime.now(timezone.utc)
    spot_ticker = MarketEvent(
        event_type=MarketEventType.TICKER,
        exchange="binance",
        market="spot",
        market_type="spot",
        instrument_id="binance:spot:BTCUSDT",
        symbol="BTCUSDT",
        event_time=now,
        ingest_time=now,
        payload={"last_price": "90000.5", "event_time_ms": 123456789},
        source=MarketSource.WEBSOCKET,
        event_revision=3,
    )
    await sink._enqueue(spot_ticker)
    assert sink.snapshot()["queue_depth"] == 1

    await sink._persist_batch([spot_ticker])

    assert repo.versioned_events == [spot_ticker]
    persisted = repo.versioned_events[0]
    assert persisted.market_type == "spot"
    assert persisted.instrument_id == "binance:spot:BTCUSDT"
    assert persisted.event_revision == 3
    assert persisted.payload["last_price"] == "90000.5"
    assert sink.snapshot()["versioned_events"] == 1


def test_market_event_rejects_non_positive_revision():
    now = datetime.now(timezone.utc)
    with pytest.raises(ValueError, match="event_revision"):
        MarketEvent(
            event_type=MarketEventType.TICKER,
            exchange="binance",
            market="spot",
            symbol="BTCUSDT",
            event_time=now,
            ingest_time=now,
            payload={},
            source=MarketSource.WEBSOCKET,
            event_revision=0,
        )


@pytest.mark.asyncio
async def test_canonical_only_spot_persistence_skips_legacy_symbol_tables():
    repo = FakeRepository()
    sink = CanonicalMarketDataPersistenceSink(
        None,
        repo,
        historical_trade_symbols=("BTCUSDT",),
        market_types=("spot",),
        canonical_only=True,
    )
    now = datetime.now(timezone.utc)
    spot_trade = MarketEvent(
        event_type=MarketEventType.TRADE,
        exchange="binance",
        market="spot",
        market_type="spot",
        instrument_id="binance:spot:BTCUSDT",
        symbol="BTCUSDT",
        event_time=now,
        ingest_time=now,
        payload={
            "symbol": "BTCUSDT",
            "trade_id": 71,
            "price": 90000.0,
            "quantity": 0.1,
            "side": "BUY",
            "is_buyer_maker": False,
            "timestamp": now.isoformat(),
        },
        source=MarketSource.WEBSOCKET,
    )
    await sink._persist_batch([spot_trade])
    assert repo.versioned_events == [spot_trade]
    assert repo.trades == []


@pytest.mark.asyncio
async def test_shutdown_flushes_queued_canonical_events_before_worker_exit():
    repo = FakeRepository()
    sink = CanonicalMarketDataPersistenceSink(
        None,
        repo,
        canonical_only=True,
        shutdown_flush_seconds=1.0,
    )
    spot_ticker = MarketEvent(
        event_type=MarketEventType.TICKER,
        exchange="binance",
        market="spot",
        market_type="spot",
        instrument_id="binance:spot:ETHUSDT",
        symbol="ETHUSDT",
        event_time=datetime.now(timezone.utc),
        payload={"last_price": "3000"},
        source=MarketSource.WEBSOCKET,
    )
    completion = asyncio.get_running_loop().create_future()
    await sink._queue.put((spot_ticker, completion))
    sink._workers = [asyncio.create_task(sink._worker(0))]
    await sink.shutdown()
    assert repo.versioned_events == [spot_ticker]
    assert sink.snapshot()["shutdown_dropped"] == 0


@pytest.mark.asyncio
async def test_versioned_events_use_one_bulk_insert_per_persistence_batch():
    repo = FakeRepository()
    sink = make_sink(repo)
    events = [trade_event(101), trade_event(102), trade_event(103)]

    await sink._persist_batch(events)

    assert repo.versioned_batch_calls == 1
    assert repo.versioned_events == events
    assert sink.snapshot()["versioned_events"] == 3


@pytest.mark.asyncio
async def test_persistence_sink_uses_atomic_freeze_and_claim_when_available():
    source_event = replace(
        trade_event(404),
        delivery_context={
            "stream_key": "stream:market.trade",
            "consumer_group": "market-persistence",
            "entry_id": "1-0",
        },
    )

    class AtomicInbox:
        def __init__(self):
            self.freeze_calls = []
            self.completion_calls = []

        async def record_market_event_deliveries(
            self, *, stream_key, consumer_group, deliveries
        ):
            assert stream_key == "stream:market.trade"
            assert consumer_group == "market-persistence"
            assert len(deliveries) == 1
            return [{"entry_id": "1-0", "status": "pending", "batch_id": None}]

        async def freeze_and_claim_market_event_batch(
            self, *, stream_key, consumer_group, entry_ids, lease_owner, lease_seconds
        ):
            self.freeze_calls.append(
                (stream_key, consumer_group, entry_ids, lease_owner, lease_seconds)
            )
            return {
                "batch_id": "atomic-batch",
                "claimed": True,
                "lease_fence": 7,
                "expected_count": 1,
                "items": [
                    {"entry_id": "1-0", "payload": market_event_to_wire(source_event)}
                ],
            }

        async def create_market_event_batch(self, **kwargs):
            raise AssertionError("separate batch freeze must not be used")

        async def claim_market_event_batch(self, **kwargs):
            raise AssertionError("separate lease claim must not be used")

        async def complete_market_event_batch(
            self, *, batch_id, lease_owner, lease_fence
        ):
            self.completion_calls.append((batch_id, lease_owner, lease_fence))
            return 1

    repo = FakeRepository()
    inbox = AtomicInbox()
    sink = make_sink(repo)
    sink._durable_inbox_repository = inbox

    await sink._persist_batch([source_event])

    assert len(inbox.freeze_calls) == 1
    assert inbox.freeze_calls[0][0:3] == (
        "stream:market.trade",
        "market-persistence",
        ["1-0"],
    )
    assert inbox.completion_calls == [
        ("atomic-batch", inbox.freeze_calls[0][3], 7)
    ]
    assert len(repo.versioned_events) == 1
    assert repo.versioned_events[0].payload["trade_id"] == 404
    assert (
        repo.versioned_events[0].delivery_context["batch_id"] == "atomic-batch"
    )
    assert sink.snapshot()["inbox_stage_latency"]["freeze_and_claim"]["count"] == 1


@pytest.mark.asyncio
async def test_persistence_sink_reports_latency_per_target_table():
    repo = FakeRepository()
    sink = make_sink(repo)

    await sink._persist_batch([trade_event(401)])

    table_latency = sink.snapshot()["table_write_latency"]
    assert table_latency["market_event_versions"]["count"] == 1
    assert table_latency["trade_ticks"]["count"] == 1
    assert table_latency["market_event_versions"]["p95_ms"] is not None
    assert table_latency["trade_ticks"]["p95_ms"] is not None
    assert table_latency["trade_ticks"]["max_ms"] >= 0.0


@pytest.mark.asyncio
async def test_multi_event_batch_refuses_single_event_insert_fallback():
    repo = FakeRepository()
    repo.save_market_events_versioned = None
    sink = make_sink(repo)

    with pytest.raises(RuntimeError, match="requires the bulk"):
        await sink._persist_batch([trade_event(301), trade_event(302)])

    assert repo.versioned_events == []


@pytest.mark.asyncio
async def test_redis_handler_waits_for_durable_persistence_before_ack_boundary():
    repo = FakeRepository()
    sink = make_sink(repo)
    worker = asyncio.create_task(sink._worker(0))
    try:
        event = trade_event(201)
        await asyncio.wait_for(sink._persist_before_ack(event), timeout=1.0)
        assert repo.versioned_events == [event]
        snapshot = sink.snapshot()
        assert snapshot["queue_depth"] == 0
        assert snapshot["processed"] == 1
        assert snapshot["queue_wait"]["count"] == 1
        assert snapshot["queue_wait"]["p50_ms"] is not None
        assert snapshot["batch_write"]["count"] == 1
        assert snapshot["batch_write"]["p95_ms"] is not None
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_persistence_failure_propagates_to_redis_handler_for_retry():
    class FailingRepository(FakeRepository):
        async def save_market_events_versioned(self, events):
            raise ConnectionError("ClickHouse unavailable")

    sink = make_sink(FailingRepository())
    worker = asyncio.create_task(sink._worker(0))
    try:
        with pytest.raises(ConnectionError, match="ClickHouse unavailable"):
            await asyncio.wait_for(
                sink._persist_before_ack(trade_event(301)), timeout=1.0
            )
        assert sink.snapshot()["errors"] == 1
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_persistence_reports_queue_wait_separately_from_batch_fill_and_durable_completion():
    repo = FakeRepository()
    sink = CanonicalMarketDataPersistenceSink(
        None,
        repo,
        canonical_only=True,
        batch_size=10,
        batch_wait_seconds=0.02,
    )
    worker = asyncio.create_task(sink._worker(0))
    try:
        ticker_event = MarketEvent(
            event_type=MarketEventType.TICKER,
            exchange="binance",
            market="spot",
            market_type="spot",
            instrument_id="binance:spot:BTCUSDT",
            symbol="BTCUSDT",
            event_time=datetime.now(timezone.utc),
            payload={"last_price": "90000"},
            source=MarketSource.WEBSOCKET,
        )
        await asyncio.wait_for(sink._persist_before_ack(ticker_event), timeout=1.0)

        snapshot = sink.snapshot()
        assert snapshot["queue_wait"]["count"] == 1
        assert snapshot["batch_fill_wait"]["count"] == 1
        assert snapshot["batch_write"]["count"] == 1
        assert snapshot["durable_completion"]["count"] == 1
        assert snapshot["batch_fill_wait"]["p50_ms"] >= 10.0
        assert (
            snapshot["durable_completion"]["p50_ms"]
            >= snapshot["batch_fill_wait"]["p50_ms"]
        )
        assert snapshot["batch_size_observed"] == {
            "count": 1,
            "min": 1,
            "max": 1,
        }
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_persistence_worker_cancellation_fails_waiting_completion():
    sink = CanonicalMarketDataPersistenceSink(
        None,
        FakeRepository(),
        canonical_only=True,
        batch_size=10,
        batch_wait_seconds=5.0,
    )
    worker = asyncio.create_task(sink._worker(0))
    ticker_event = MarketEvent(
        event_type=MarketEventType.TICKER,
        exchange="binance",
        market="spot",
        market_type="spot",
        instrument_id="binance:spot:BTCUSDT",
        symbol="BTCUSDT",
        event_time=datetime.now(timezone.utc),
        payload={"last_price": "3000"},
        source=MarketSource.WEBSOCKET,
    )
    completion = await sink._enqueue(ticker_event)
    await asyncio.sleep(0)
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)

    assert completion.done()
    with pytest.raises(RuntimeError, match="cancelled before durable completion"):
        await completion


def book_snapshot_event(update_id=11, symbol="BTCUSDT"):
    return event(
        MarketEventType.BOOK_SNAPSHOT,
        {
            "bids": [{"price": 99.0, "quantity": 2.0}],
            "asks": [{"price": 101.0, "quantity": 2.0}],
            "last_update_id": update_id,
        },
        symbol=symbol,
    )


@pytest.mark.asyncio
async def test_queue_rejection_does_not_mark_book_snapshot_as_persisted():
    sink = make_sink(FakeRepository(), queue_capacity=1)
    await sink._enqueue(trade_event(901))
    snapshot = book_snapshot_event()

    with pytest.raises(RuntimeError, match="queue is full"):
        await sink._enqueue(snapshot)

    assert snapshot.symbol not in sink._last_book_persist
    assert snapshot.symbol not in sink._pending_book_persist

    _, queued_completion = sink._queue.get_nowait()
    sink._queue.task_done()
    queued_completion.cancel()

    completion = await sink._enqueue(snapshot)
    assert completion is not None
    assert sink.snapshot()["queue_depth"] == 1
    assert sink.snapshot()["filtered"] == 0


@pytest.mark.asyncio
async def test_failed_book_snapshot_write_can_be_retried_without_sampling_drop():
    class FailOnceRepository(FakeRepository):
        def __init__(self):
            super().__init__()
            self.write_attempts = 0

        async def save_market_events_versioned(self, events):
            self.write_attempts += 1
            if self.write_attempts == 1:
                raise ConnectionError("injected ClickHouse failure")
            await super().save_market_events_versioned(events)

    repo = FailOnceRepository()
    sink = make_sink(repo)
    worker = asyncio.create_task(sink._worker(0))
    snapshot = book_snapshot_event(update_id=12)
    try:
        with pytest.raises(ConnectionError, match="injected ClickHouse failure"):
            await asyncio.wait_for(sink._persist_before_ack(snapshot), timeout=1.0)

        assert snapshot.symbol not in sink._last_book_persist
        assert snapshot.symbol not in sink._pending_book_persist

        await asyncio.wait_for(sink._persist_before_ack(snapshot), timeout=1.0)
        assert repo.write_attempts == 2
        assert repo.versioned_events == [snapshot]
        assert snapshot.symbol in sink._last_book_persist
        assert snapshot.symbol not in sink._pending_book_persist
        assert sink.snapshot()["filtered"] == 0
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_persistence_retries_reuse_stable_per_table_idempotency_keys():
    class TokenRepository(FakeRepository):
        def __init__(self):
            super().__init__()
            self.tokens = []

        async def save_market_events_versioned(self, events, *, idempotency_key=None):
            self.tokens.append(("canonical", idempotency_key))
            await super().save_market_events_versioned(events)

        async def save_trade_ticks(self, trades, *, idempotency_key=None):
            self.tokens.append(("trades", idempotency_key))
            await super().save_trade_ticks(trades)

    repo = TokenRepository()
    sink = make_sink(repo)
    batch = [trade_event(700), trade_event(701)]

    await sink._persist_batch(batch)
    first_attempt = list(repo.tokens)
    repo.tokens.clear()
    await sink._persist_batch(batch)
    second_attempt = list(repo.tokens)

    assert first_attempt == second_attempt
    assert {name for name, _ in first_attempt} == {"canonical", "trades"}
    assert all(token and token.startswith("aitos:") for _, token in first_attempt)
    assert len({token for _, token in first_attempt}) == 2


@pytest.mark.asyncio
async def test_subscriptions_reserve_critical_concurrency_for_durable_ack():
    from unittest.mock import AsyncMock

    class SubscriptionBus:
        def __init__(self):
            self.calls = []

        async def subscribe(self, event_type, handler, **kwargs):
            self.calls.append((event_type, kwargs))
            return AsyncMock()

    repo = FakeRepository()
    sink = CanonicalMarketDataPersistenceSink(None, repo)
    sink._bus = SubscriptionBus()
    sink.consumer_max_in_flight = 8
    await sink.initialize()

    assert sink._bus.calls
    assert all(
        kwargs["concurrency_class"] == "critical"
        and kwargs["max_in_flight"] == 8
        and kwargs["live_only"] is False
        for _, kwargs in sink._bus.calls
    )
    sink._workers.clear()


@pytest.mark.asyncio
async def test_persistence_stage_latency_ignores_replayed_event_age():
    from datetime import timedelta

    from aitos.forensics.data_flow_registry import get_data_flow_registry

    repo = FakeRepository()
    sink = make_sink(repo)
    stale = trade_event(800)
    stale = replace(
        stale,
        ingest_time=stale.ingest_time - timedelta(hours=10),
        symbol="REPLAYAGEUSDT",
    )
    await sink._persist_batch([stale])
    snapshot = get_data_flow_registry().snapshot_stage("persistence", "REPLAYAGEUSDT")
    assert snapshot.latency_sample_count >= 1
    assert snapshot.latency_max_ms is not None
    assert snapshot.latency_max_ms < 5_000


@pytest.mark.asyncio
async def test_durable_inbox_precedes_projection_and_completion_precedes_ack():
    calls = []

    class OrderedRepository(FakeRepository):
        async def save_market_events_versioned(self, events):
            calls.append("clickhouse")
            await super().save_market_events_versioned(events)

    class FakeInbox:
        async def record_market_event_delivery(self, **kwargs):
            calls.append("inbox_insert")
            assert kwargs["stream_key"] == "aitos:stream:market.trade"
            assert kwargs["consumer_group"] == "market-persistence"
            assert kwargs["entry_id"] == "1700000000000-1"
            return {
                "status": "pending",
                "entry_id": kwargs["entry_id"],
                "batch_id": None,
            }

        async def create_market_event_batch(self, **kwargs):
            calls.append("batch_freeze")
            assert kwargs["entry_ids"] == ["1700000000000-1"]
            return {"batch_id": "batch-1"}

        async def claim_market_event_batch(self, **kwargs):
            calls.append("batch_claim")
            return {
                "batch_id": kwargs["batch_id"],
                "lease_fence": 1,
                "stream_key": "aitos:stream:market.trade",
                "consumer_group": "market-persistence",
                "expected_count": 1,
                "items": [
                    {
                        "entry_id": "1700000000000-1",
                        "event_id": source_event.event_id,
                        "payload": market_event_to_wire(source_event),
                    }
                ],
            }

        async def complete_market_event_batch(self, **kwargs):
            calls.append("inbox_projected")
            return 1

        async def release_market_event_batch(self, **kwargs):
            calls.append("inbox_released")
            return True

    source_event = trade_event(202)
    repo = OrderedRepository()
    sink = make_sink(repo)
    sink._durable_inbox_repository = FakeInbox()
    sink._inbox_lease_owner = "test-worker"
    worker = asyncio.create_task(sink._worker(0))
    try:
        source_event = replace(
            source_event,
            delivery_context={
                "stream_key": "aitos:stream:market.trade",
                "consumer_group": "market-persistence",
                "entry_id": "1700000000000-1",
            },
        )
        await asyncio.wait_for(sink._persist_before_ack(source_event), timeout=1.0)
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)

    assert calls == [
        "inbox_insert",
        "batch_freeze",
        "batch_claim",
        "clickhouse",
        "inbox_projected",
    ]
    stages = sink.snapshot()["inbox_stage_latency"]
    assert all(
        stages[name]["count"] == 1
        for name in (
            "registration",
            "batch_freeze",
            "claim",
            "projection",
            "completion",
        )
    )


@pytest.mark.asyncio
async def test_durable_inbox_bulk_registration_coalesces_before_projection_and_ack():
    calls = []
    source_events = [
        replace(
            trade_event(203 + index),
            delivery_context={
                "stream_key": "aitos:stream:market.trade",
                "consumer_group": "market-persistence",
                "entry_id": f"1700000000000-{index + 2}",
            },
        )
        for index in range(2)
    ]

    class OrderedRepository(FakeRepository):
        async def save_market_events_versioned(self, events):
            calls.append("clickhouse")
            await super().save_market_events_versioned(events)

    class BulkInbox:
        deliveries = []

        async def record_market_event_deliveries(self, **kwargs):
            calls.append("inbox_register_bulk")
            assert kwargs["stream_key"] == "aitos:stream:market.trade"
            assert kwargs["consumer_group"] == "market-persistence"
            self.deliveries = kwargs["deliveries"]
            return [
                {
                    "status": "pending",
                    "entry_id": item["entry_id"],
                    "batch_id": None,
                }
                for item in self.deliveries
            ]

        async def create_market_event_batch(self, **kwargs):
            calls.append("batch_freeze")
            assert kwargs["entry_ids"] == [
                "1700000000000-2",
                "1700000000000-3",
            ]
            return {"batch_id": "bulk-batch-1"}

        async def claim_market_event_batch(self, **kwargs):
            calls.append("batch_claim")
            return {
                "batch_id": kwargs["batch_id"],
                "lease_fence": 1,
                "stream_key": "aitos:stream:market.trade",
                "consumer_group": "market-persistence",
                "expected_count": len(self.deliveries),
                "items": [
                    {
                        "entry_id": item["entry_id"],
                        "event_id": item["event_id"],
                        "payload": item["payload"],
                    }
                    for item in self.deliveries
                ],
            }

        async def complete_market_event_batch(self, **kwargs):
            calls.append("inbox_projected")
            return len(self.deliveries)

        async def release_market_event_batch(self, **kwargs):
            return True

    repo = OrderedRepository()
    sink = make_sink(repo)
    sink._durable_inbox_repository = BulkInbox()
    sink._inbox_lease_owner = "bulk-test-worker"
    worker = asyncio.create_task(sink._worker(0))
    try:
        await asyncio.wait_for(
            asyncio.gather(*(sink._persist_before_ack(item) for item in source_events)),
            timeout=2.0,
        )
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)

    assert calls == [
        "inbox_register_bulk",
        "batch_freeze",
        "batch_claim",
        "clickhouse",
        "inbox_projected",
    ]
    assert len(repo.versioned_events) == 2


@pytest.mark.asyncio
async def test_filtered_event_does_not_create_durable_inbox_row():
    class Inbox:
        calls = 0

        async def record_market_event_delivery(self, **kwargs):
            self.calls += 1
            raise AssertionError("filtered events must not enter the durable inbox")

    sink = make_sink(FakeRepository())
    sink._durable_inbox_repository = Inbox()
    filtered = replace(
        trade_event(203, symbol="ETHUSDT"),
        delivery_context={
            "stream_key": "aitos:stream:market.trade",
            "consumer_group": "market-persistence",
            "entry_id": "1700000000000-2",
        },
    )
    await sink._persist_before_ack(filtered)
    assert sink._durable_inbox_repository.calls == 0


@pytest.mark.asyncio
async def test_required_durable_inbox_fails_closed_without_market_repository(
    monkeypatch,
):
    monkeypatch.setenv("AITOS_DURABLE_MARKET_INBOX_REQUIRED", "true")
    monkeypatch.delenv("AITOS_POSTGRES_OMS_DSN", raising=False)
    sink = CanonicalMarketDataPersistenceSink(None, None)
    with pytest.raises(RuntimeError, match="ClickHouse repository is unavailable"):
        await sink.initialize()


@pytest.mark.asyncio
async def test_durable_inbox_cleanup_is_bounded_and_reports_only_projected_rows(
    monkeypatch,
):
    class CleanupInbox:
        def __init__(self):
            self.calls = []
            self.finished = asyncio.Event()

        async def purge_projected_market_event_history(
            self, *, retention_seconds, batch_limit
        ):
            self.calls.append((retention_seconds, batch_limit))
            if len(self.calls) == 1:
                return {
                    "batches_deleted": 2,
                    "batch_items_deleted": 4,
                    "inbox_rows_deleted": 4,
                }
            self.finished.set()
            return {
                "batches_deleted": 0,
                "batch_items_deleted": 0,
                "inbox_rows_deleted": 0,
            }

    monkeypatch.setenv("AITOS_DURABLE_INBOX_RETENTION_SECONDS", "86400")
    monkeypatch.setenv("AITOS_DURABLE_INBOX_CLEANUP_INTERVAL_SECONDS", "900")
    monkeypatch.setenv("AITOS_DURABLE_INBOX_CLEANUP_BATCH_SIZE", "5")
    monkeypatch.setenv("AITOS_DURABLE_INBOX_CLEANUP_MAX_BATCHES", "3")
    sink = CanonicalMarketDataPersistenceSink(object(), None)
    inbox = CleanupInbox()
    sink._durable_inbox_repository = inbox
    task = asyncio.create_task(sink._durable_inbox_cleanup_loop())
    try:
        await asyncio.wait_for(inbox.finished.wait(), timeout=1)
        assert inbox.calls == [(86400.0, 5), (86400.0, 5)]
        snapshot = sink.snapshot()["durable_inbox"]
        assert snapshot["cleanup_runs"] == 1
        assert snapshot["cleanup_batches_deleted"] == 2
        assert snapshot["cleanup_inbox_rows_deleted"] == 4
        assert snapshot["cleanup_errors"] == 0
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_durable_inbox_recovery_projects_stored_payload_and_completes():
    calls = []
    source_event = trade_event(901)

    class OrderedRepository(FakeRepository):
        async def save_market_events_versioned(self, events):
            calls.append("clickhouse")
            assert events[0].delivery_context["batch_id"] == "recovery-batch"
            await super().save_market_events_versioned(events)

    class FakeInbox:
        async def claim_market_event_batch(self, **kwargs):
            calls.append("claim")
            return {
                "batch_id": kwargs["batch_id"],
                "lease_fence": 1,
                "stream_key": "stream:market.trade",
                "consumer_group": "market-persistence",
                "expected_count": 1,
                "items": [
                    {
                        "entry_id": "1700000000000-9",
                        "event_id": source_event.event_id,
                        "payload": market_event_to_wire(source_event),
                    }
                ],
            }

        async def complete_market_event_batch(self, **kwargs):
            calls.append("complete")
            return 1

        async def release_market_event_batch(self, **kwargs):
            calls.append("release")
            return True

    sink = make_sink(OrderedRepository())
    sink._durable_inbox_repository = FakeInbox()
    assert await sink._project_durable_inbox_batch("recovery-batch") is True
    assert calls == ["claim", "clickhouse", "complete"]
    assert sink._durable_inbox_recovery_batches == 1
    assert sink._durable_inbox_recovery_events == 1


@pytest.mark.asyncio
async def test_inbox_row_is_not_ackable_when_queue_admission_returns_none(monkeypatch):
    class Inbox:
        async def record_market_event_delivery(self, **kwargs):
            return {
                "status": "pending",
                "entry_id": kwargs["entry_id"],
                "batch_id": None,
            }

    sink = make_sink(FakeRepository())
    sink._durable_inbox_repository = Inbox()

    async def rejected_enqueue(event, *, prevalidated=False):
        assert prevalidated is True
        return None

    monkeypatch.setattr(sink, "_enqueue", rejected_enqueue)
    event = replace(
        trade_event(902),
        delivery_context={
            "stream_key": "stream:market.trade",
            "consumer_group": "market-persistence",
            "entry_id": "1700000000000-10",
        },
    )
    with pytest.raises(RuntimeError, match="not admitted"):
        await sink._persist_before_ack(event)


@pytest.mark.asyncio
async def test_redelivery_projects_full_frozen_batch_not_only_redelivered_member():
    first = trade_event(910)
    sibling = trade_event(911)
    projected = []
    completed = []

    class RecordingRepository(FakeRepository):
        async def save_market_events_versioned(self, events, *, idempotency_key=None):
            projected.extend(events)
            self.last_idempotency_key = idempotency_key

    class FrozenBatchInbox:
        async def claim_market_event_batch(self, **kwargs):
            return {
                "batch_id": "frozen-batch",
                "lease_fence": 1,
                "stream_key": "stream:market.trade",
                "consumer_group": "market-persistence",
                "expected_count": 2,
                "items": [
                    {
                        "entry_id": f"1700000000000-{i}",
                        "event_id": item.event_id,
                        "payload": market_event_to_wire(item),
                    }
                    for i, item in enumerate((first, sibling), start=1)
                ],
            }

        async def complete_market_event_batch(self, **kwargs):
            completed.append(kwargs)
            return 2

        async def release_market_event_batch(self, **kwargs):
            raise AssertionError("successful projection must not release the batch")

    repo = RecordingRepository()
    sink = make_sink(repo)
    sink._durable_inbox_repository = FrozenBatchInbox()
    redelivered = replace(
        first,
        delivery_context={
            "stream_key": "stream:market.trade",
            "consumer_group": "market-persistence",
            "entry_id": "1700000000000-1",
            "batch_id": "frozen-batch",
        },
    )

    await sink._persist_batch([redelivered])

    assert [item.event_id for item in projected] == [first.event_id, sibling.event_id]
    assert len(completed) == 1
    assert completed[0]["batch_id"] == "frozen-batch"


@pytest.mark.asyncio
async def test_clickhouse_retry_uses_same_idempotency_key_after_pg_completion_failure():
    source_event = trade_event(920)
    write_keys = []
    attempts = 0

    class RecordingRepository(FakeRepository):
        async def save_market_events_versioned(self, events, *, idempotency_key=None):
            write_keys.append(idempotency_key)

    class RetriableInbox:
        async def claim_market_event_batch(self, **kwargs):
            return {
                "batch_id": "retry-batch",
                "lease_fence": 1,
                "stream_key": "stream:market.trade",
                "consumer_group": "market-persistence",
                "expected_count": 1,
                "items": [
                    {
                        "entry_id": "1700000000000-20",
                        "event_id": source_event.event_id,
                        "payload": market_event_to_wire(source_event),
                    }
                ],
            }

        async def complete_market_event_batch(self, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ConnectionError("PostgreSQL completion temporarily unavailable")
            return 1

        async def release_market_event_batch(self, **kwargs):
            return True

    sink = make_sink(RecordingRepository())
    sink._durable_inbox_repository = RetriableInbox()
    redelivered = replace(
        source_event,
        delivery_context={
            "stream_key": "stream:market.trade",
            "consumer_group": "market-persistence",
            "entry_id": "1700000000000-20",
            "batch_id": "retry-batch",
        },
    )

    with pytest.raises(ConnectionError, match="temporarily unavailable"):
        await sink._persist_batch([redelivered])
    await sink._persist_batch([redelivered])

    assert len(write_keys) == 2
    assert write_keys[0] == write_keys[1]


@pytest.mark.asyncio
async def test_recovery_loop_freezes_and_projects_orphaned_inbox_rows(monkeypatch):
    dsn = os.getenv("AITOS_TEST_POSTGRES_URL")
    if not dsn:
        pytest.skip("AITOS_TEST_POSTGRES_URL is not configured")

    token = uuid.uuid4().hex
    stream_key = f"stream:market.trade.recovery-{token}"
    group = f"market-persistence-recovery-{token}"
    entry_id = "1700000000000-100"
    source_event = trade_event(930)
    inbox = PostgresMarketDataRepository(dsn)
    await inbox.initialize({})
    repo = FakeRepository()
    sink = make_sink(repo)
    sink._durable_inbox_repository = inbox
    monkeypatch.setenv("AITOS_DURABLE_INBOX_RECOVERY_INTERVAL_SECONDS", "0.02")
    monkeypatch.setenv("AITOS_DURABLE_INBOX_RECOVERY_MIN_AGE_SECONDS", "0.01")

    try:
        await inbox.record_market_event_delivery(
            stream_key=stream_key,
            consumer_group=group,
            entry_id=entry_id,
            event_id=source_event.event_id,
            payload=market_event_to_wire(source_event),
        )
        async with inbox._pool.acquire() as conn:
            await conn.execute(
                "UPDATE aitos_market_event_inbox SET first_seen_at = now() - interval '2 seconds' "
                "WHERE stream_key = $1 AND consumer_group = $2 AND entry_id = $3",
                stream_key,
                group,
                entry_id,
            )

        recovery = asyncio.create_task(sink._durable_inbox_recovery_loop())
        try:
            for _ in range(100):
                delivery = await inbox.record_market_event_delivery(
                    stream_key=stream_key,
                    consumer_group=group,
                    entry_id=entry_id,
                    event_id=source_event.event_id,
                    payload=market_event_to_wire(source_event),
                )
                if delivery["status"] == "projected":
                    break
                await asyncio.sleep(0.02)
            assert delivery["status"] == "projected"
            assert [item.event_id for item in repo.versioned_events] == [
                source_event.event_id
            ]
            assert sink._durable_inbox_recovery_batches == 1
            assert sink._durable_inbox_recovery_events == 1
            assert sink._durable_inbox_recovery_errors == 0
        finally:
            recovery.cancel()
            await asyncio.gather(recovery, return_exceptions=True)
    finally:
        await inbox.shutdown()


@pytest.mark.asyncio
async def test_recovery_loop_takes_over_expired_lease_and_projects_batch(monkeypatch):
    dsn = os.getenv("AITOS_TEST_POSTGRES_URL")
    if not dsn:
        pytest.skip("AITOS_TEST_POSTGRES_URL is not configured")

    token = uuid.uuid4().hex
    stream_key = f"stream:market.trade.expired-{token}"
    group = f"market-persistence-expired-{token}"
    entry_id = "1700000000000-101"
    source_event = trade_event(931)
    inbox = PostgresMarketDataRepository(dsn)
    await inbox.initialize({})
    repo = FakeRepository()
    sink = make_sink(repo)
    sink._durable_inbox_repository = inbox
    monkeypatch.setenv("AITOS_DURABLE_INBOX_RECOVERY_INTERVAL_SECONDS", "0.02")
    monkeypatch.setenv("AITOS_DURABLE_INBOX_RECOVERY_MIN_AGE_SECONDS", "0.01")

    try:
        await inbox.record_market_event_delivery(
            stream_key=stream_key,
            consumer_group=group,
            entry_id=entry_id,
            event_id=source_event.event_id,
            payload=market_event_to_wire(source_event),
        )
        batch = await inbox.create_market_event_batch(
            stream_key=stream_key, consumer_group=group, entry_ids=[entry_id]
        )
        assert batch is not None
        abandoned = await inbox.claim_market_event_batch(
            batch_id=batch["batch_id"],
            lease_owner="crashed-worker",
            lease_seconds=30,
        )
        assert abandoned is not None
        old_fence = int(abandoned["lease_fence"])
        async with inbox._pool.acquire() as conn:
            await conn.execute(
                "UPDATE aitos_market_event_batches SET lease_until = now() - interval '1 second' "
                "WHERE batch_id = $1",
                batch["batch_id"],
            )

        recovery = asyncio.create_task(sink._durable_inbox_recovery_loop())
        try:
            for _ in range(100):
                delivery = await inbox.record_market_event_delivery(
                    stream_key=stream_key,
                    consumer_group=group,
                    entry_id=entry_id,
                    event_id=source_event.event_id,
                    payload=market_event_to_wire(source_event),
                )
                if delivery["status"] == "projected":
                    break
                await asyncio.sleep(0.02)
            assert delivery["status"] == "projected"
            assert [item.event_id for item in repo.versioned_events] == [
                source_event.event_id
            ]
            async with inbox._pool.acquire() as conn:
                final_batch = await conn.fetchrow(
                    "SELECT state, lease_fence FROM aitos_market_event_batches WHERE batch_id = $1",
                    batch["batch_id"],
                )
            assert final_batch["state"] == "projected"
            assert int(final_batch["lease_fence"]) > old_fence
            assert sink._durable_inbox_recovery_batches == 1
            assert sink._durable_inbox_recovery_errors == 0
        finally:
            recovery.cancel()
            await asyncio.gather(recovery, return_exceptions=True)
    finally:
        await inbox.shutdown()
