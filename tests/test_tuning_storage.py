from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest

from aitos.data.repository import MarketDataRepository


def test_clickhouse_repository_reads_storage_tuning(monkeypatch):
    monkeypatch.setenv("AITOS_TUNING_STORAGE_CLICKHOUSE_BATCH_SIZE", "2")
    monkeypatch.setenv("AITOS_TUNING_STORAGE_CLICKHOUSE_QUERY_TIMEOUT_SECONDS", "7")
    repository = MarketDataRepository()
    assert repository._batch_size == 2
    assert repository._query_timeout_seconds == 7


@pytest.mark.asyncio
async def test_clickhouse_bulk_insert_is_split_into_configured_batches():
    repository = MarketDataRepository(batch_size=2, query_timeout_seconds=5)
    repository._initialized = True
    repository._client = AsyncMock()

    await repository._insert_rows(
        "trade_ticks",
        [[1], [2], [3], [4], [5]],
        column_names=["value"],
    )

    assert repository._client.insert.await_count == 3
    assert repository._client.insert.await_args_list == [
        call(
            "trade_ticks",
            [[1], [2]],
            column_names=["value"],
            settings={"async_insert": 1, "wait_for_async_insert": 1},
        ),
        call(
            "trade_ticks",
            [[3], [4]],
            column_names=["value"],
            settings={"async_insert": 1, "wait_for_async_insert": 1},
        ),
        call(
            "trade_ticks",
            [[5]],
            column_names=["value"],
            settings={"async_insert": 1, "wait_for_async_insert": 1},
        ),
    ]

@pytest.mark.asyncio
async def test_market_event_versions_use_durable_async_insert():
    repository = MarketDataRepository(batch_size=2, query_timeout_seconds=5)
    repository._initialized = True
    repository._client = AsyncMock()
    event_time = datetime.now(timezone.utc)
    event = SimpleNamespace(
        event_time=event_time,
        ingest_time=event_time,
        event_id="event-1",
        event_revision=1,
        exchange="binance",
        market="usd_m_futures",
        venue="binance",
        market_type="usd_m_futures",
        instrument_id="binance:BTCUSDT",
        symbol="BTCUSDT",
        event_type=SimpleNamespace(value="trade"),
        source=SimpleNamespace(value="websocket"),
        sequence=10,
        schema_version=1,
        correlation_id=None,
        trace_id=None,
        payload={"price": 100.0},
    )

    await repository.save_market_events_versioned([event])

    repository._client.insert.assert_awaited_once()
    args = repository._client.insert.await_args
    assert args.args[0] == "market_event_versions"
    assert len(args.args[1]) == 1
    assert args.kwargs["settings"] == {
        "async_insert": 1,
        "wait_for_async_insert": 1,
    }
    assert repository._last_event_time == event_time.isoformat()

