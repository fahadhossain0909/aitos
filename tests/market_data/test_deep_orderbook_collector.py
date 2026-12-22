import asyncio
from datetime import datetime, timezone

import pytest

from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource
from aitos.market_data.deep_orderbook import (
    DEEP_CHECKPOINT_TABLE,
    DEEP_DELTA_TABLE,
    DeepOrderBookStore,
)
from aitos.market_data.deep_orderbook_collector import DeepOrderBookCollector


def _event(event_type, update_id):
    return MarketEvent(
        event_type=event_type,
        exchange="binance",
        market="usd_m_futures",
        symbol="BTCUSDT",
        event_time=datetime.now(timezone.utc),
        payload=(
            {
                "first_update_id": update_id,
                "final_update_id": update_id,
                "previous_update_id": update_id - 1,
                "bids": [[100.0, 1.0]],
                "asks": [[101.0, 2.0]],
            }
            if event_type is MarketEventType.BOOK_DELTA
            else {
                "last_update_id": update_id,
                "bids": [[100.0, 1.0]],
                "asks": [[101.0, 2.0]],
            }
        ),
        source=MarketSource.WEBSOCKET,
    )


class _Client:
    def __init__(self):
        self.inserts = []

    async def insert(self, table, rows, column_names, settings=None):
        self.inserts.append((table, rows, column_names, settings))


@pytest.mark.asyncio
async def test_deep_orderbook_store_batches_by_event_type():
    class Repository:
        def __init__(self):
            self._client = _Client()

    repository = Repository()
    store = DeepOrderBookStore(repository)
    events = [
        _event(MarketEventType.BOOK_DELTA, 1),
        _event(MarketEventType.BOOK_DELTA, 2),
        _event(MarketEventType.BOOK_SNAPSHOT, 2),
    ]

    await store.persist_many(events[:2])
    await store.persist_many(events[2:])

    assert len(repository._client.inserts) == 2
    delta = next(
        row for row in repository._client.inserts if row[0] == DEEP_DELTA_TABLE
    )
    checkpoint = next(
        row for row in repository._client.inserts if row[0] == DEEP_CHECKPOINT_TABLE
    )
    assert len(delta[1]) == 2
    assert len(checkpoint[1]) == 1
    assert delta[3]["wait_for_async_insert"] == 1
    assert store.snapshot() == {
        "deltas_persisted": 2,
        "checkpoints_persisted": 1,
        "rejected_symbols": 0,
    }


@pytest.mark.asyncio
async def test_deep_orderbook_store_uses_repository_cached_insert_path():
    class Repository:
        def __init__(self):
            self._client = _Client()
            self.cached_inserts = []

        async def _insert_rows(self, table, rows, columns, settings=None):
            self.cached_inserts.append((table, rows, columns, settings))

    repository = Repository()
    store = DeepOrderBookStore(repository)

    await store.persist_many(
        [_event(MarketEventType.BOOK_DELTA, 7), _event(MarketEventType.BOOK_DELTA, 8)]
    )

    assert len(repository.cached_inserts) == 1
    table, rows, columns, settings = repository.cached_inserts[0]
    assert table == DEEP_DELTA_TABLE
    assert len(rows) == 2
    assert columns[-1] == "event_id"
    assert settings["async_insert"] == 1
    assert settings["wait_for_async_insert"] == 1
    assert repository._client.inserts == []


@pytest.mark.asyncio
async def test_deep_orderbook_collector_batches_and_drains_on_stop():
    events = [_event(MarketEventType.BOOK_DELTA, index) for index in range(1, 4)]

    class Adapter:
        async def stream_order_book_deltas(self, _symbols):
            for event in events:
                yield event
            await asyncio.Event().wait()

    class Store:
        def __init__(self):
            self.batches = []

        async def initialize(self):
            return None

        async def persist_many(self, batch):
            self.batches.append(list(batch))

        def snapshot(self):
            return {
                "deltas_persisted": sum(len(batch) for batch in self.batches),
                "checkpoints_persisted": 0,
                "rejected_symbols": 0,
            }

    store = Store()
    collector = DeepOrderBookCollector(
        Adapter(),
        store,
        batch_size=10,
        batch_wait_seconds=0.02,
        shutdown_timeout_seconds=1.0,
    )
    await collector.start()

    for _ in range(50):
        if collector._received == len(events):
            break
        await asyncio.sleep(0.01)

    await collector.stop()

    assert collector._received == 3
    assert [len(batch) for batch in store.batches] == [3]
    snapshot = collector.snapshot()
    assert snapshot["queue_depth"] == 0
    assert snapshot["shutdown_dropped"] == 0
    assert snapshot["queue_wait"]["count"] == 3
    assert snapshot["batch_size_samples"]["count"] == 1
    assert snapshot["persist_round_trip"]["count"] == 1


@pytest.mark.asyncio
async def test_collector_retries_failed_table_batch_without_replaying_committed_table():
    delta = _event(MarketEventType.BOOK_DELTA, 10)
    checkpoint = _event(MarketEventType.BOOK_SNAPSHOT, 10)

    class Adapter:
        async def stream_order_book_deltas(self, _symbols):
            yield delta
            yield checkpoint
            await asyncio.Event().wait()

    class Store:
        def __init__(self):
            self.calls = []
            self.checkpoint_failures = 1

        async def initialize(self):
            return None

        async def persist_many(self, batch):
            event_type = batch[0].event_type
            self.calls.append(event_type)
            if event_type is MarketEventType.BOOK_SNAPSHOT and self.checkpoint_failures:
                self.checkpoint_failures -= 1
                raise RuntimeError("temporary checkpoint insert failure")

        def snapshot(self):
            return {
                "deltas_persisted": 1,
                "checkpoints_persisted": 1,
                "rejected_symbols": 0,
            }

    store = Store()
    collector = DeepOrderBookCollector(
        Adapter(),
        store,
        batch_size=10,
        batch_wait_seconds=0.02,
        retry_delay_seconds=0.01,
        shutdown_timeout_seconds=1.0,
    )
    await collector.start()

    for _ in range(50):
        if collector._received == 2:
            break
        await asyncio.sleep(0.01)

    await collector.stop()

    assert store.calls == [
        MarketEventType.BOOK_DELTA,
        MarketEventType.BOOK_SNAPSHOT,
        MarketEventType.BOOK_SNAPSHOT,
    ]
    assert collector.snapshot()["persist_errors"] == 1
    assert collector.snapshot()["shutdown_dropped"] == 0
