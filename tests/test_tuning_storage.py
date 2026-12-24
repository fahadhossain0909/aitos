from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest

from aitos.data.repository import (
    CREATE_DEPTH_EVENTS,
    CREATE_ORDER_BOOK_SNAPSHOTS,
    CREATE_TRADE_TICKS,
    MarketDataRepository,
)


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
    repository._client = SimpleNamespace(
        insert=AsyncMock(),
        create_insert_context=None,
    )

    await repository._insert_rows(
        "trade_ticks",
        [[1], [2], [3], [4], [5]],
        column_names=["value"],
    )

    assert repository._client.insert.await_count == 3
    calls = repository._client.insert.await_args_list
    assert [item.args[0] for item in calls] == ["trade_ticks"] * 3
    assert [item.args[1] for item in calls] == [
        [[1], [2]],
        [[3], [4]],
        [[5]],
    ]
    for item in calls:
        assert item.kwargs["column_names"] == ["value"]
        assert item.kwargs["settings"]["async_insert"] == 1
        assert item.kwargs["settings"]["wait_for_async_insert"] == 1
        assert item.kwargs["settings"]["async_insert_use_adaptive_busy_timeout"] == 1
        assert item.kwargs["settings"]["async_insert_busy_timeout_ms"] > 0


@pytest.mark.asyncio
async def test_market_event_versions_use_durable_async_insert():
    repository = MarketDataRepository(batch_size=2, query_timeout_seconds=5)
    repository._initialized = True
    repository._client = SimpleNamespace(
        insert=AsyncMock(),
        create_insert_context=None,
    )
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
    settings = args.kwargs["settings"]
    assert settings["async_insert"] == 1
    assert settings["wait_for_async_insert"] == 1
    assert settings["async_insert_use_adaptive_busy_timeout"] == 1
    assert settings["async_insert_busy_timeout_ms"] > 0
    assert repository._last_event_time == event_time.isoformat()


@pytest.mark.asyncio
async def test_clickhouse_retry_token_is_stable_per_insert_chunk():
    repository = MarketDataRepository(batch_size=2, query_timeout_seconds=5)
    repository._initialized = True
    repository._client = SimpleNamespace(
        insert=AsyncMock(),
        create_insert_context=None,
    )

    async def insert_attempt():
        await repository._insert_rows(
            "trade_ticks",
            [[1], [2], [3], [4], [5]],
            column_names=["value"],
            idempotency_key="aitos:trade_ticks:stable-batch",
        )
        return [
            item.kwargs["settings"]["insert_deduplication_token"]
            for item in repository._client.insert.await_args_list[-3:]
        ]

    first = await insert_attempt()
    second = await insert_attempt()

    assert first == second
    assert first == [
        "aitos:trade_ticks:stable-batch:0",
        "aitos:trade_ticks:stable-batch:1",
        "aitos:trade_ticks:stable-batch:2",
    ]
    assert all(
        item.kwargs["settings"]["async_insert_deduplicate"] == 1
        for item in repository._client.insert.await_args_list
    )


def test_fresh_market_tables_enable_bounded_non_replicated_deduplication():
    for ddl in (
        CREATE_DEPTH_EVENTS,
        CREATE_ORDER_BOOK_SNAPSHOTS,
        CREATE_TRADE_TICKS,
    ):
        assert "non_replicated_deduplication_window = 10000" in ddl



@pytest.mark.asyncio
async def test_market_event_logical_reads_deduplicate_and_report_physical_rows():
    logical_result = SimpleNamespace(
        column_names=["event_id", "event_revision"],
        result_rows=[("event-1", 2)],
    )
    count_result = SimpleNamespace(
        result_rows=[(3, 1)],
    )
    client = SimpleNamespace(
        query=AsyncMock(side_effect=[logical_result, count_result])
    )
    repository = MarketDataRepository()
    repository._initialized = True
    repository._client = client

    events = await repository.get_market_events_versioned(
        "binance:spot:BTCUSDT", limit=50
    )
    counts = await repository.get_market_event_projection_counts(
        "binance:spot:BTCUSDT"
    )

    assert events == [{"event_id": "event-1", "event_revision": 2}]
    logical_query = client.query.await_args_list[0]
    assert "FROM market_event_versions FINAL" in logical_query.args[0]
    assert logical_query.kwargs["parameters"] == {
        "instrument_id": "binance:spot:BTCUSDT",
        "limit": 50,
    }
    count_query = client.query.await_args_list[1]
    assert "count() AS physical_rows" in count_query.args[0]
    assert "uniqExact(event_id) AS logical_events" in count_query.args[0]
    assert counts == {
        "physical_rows": 3,
        "logical_events": 1,
        "duplicate_physical_rows": 2,
    }
