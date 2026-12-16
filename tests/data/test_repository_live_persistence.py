import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from aitos.data.repository import (
    CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS,
    CREATE_LIVE_ANALYTICS_EVENTS,
    CREATE_MARKET_EVENTS,
    CREATE_VERSIONED_MARKET_EVENTS,
    MarketDataRepository,
)
from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource


def make_event() -> MarketEvent:
    now = datetime.now(timezone.utc)
    return MarketEvent(
        event_type=MarketEventType.TICKER,
        exchange="binance",
        market="usd_m_futures",
        symbol="BTCUSDT",
        event_time=now,
        ingest_time=now,
        payload={"bid": 90000.0, "ask": 90001.0},
        source=MarketSource.WEBSOCKET,
    )


class FakeClient:
    def __init__(self) -> None:
        self.inserts = []
        self.insert_settings = []
        self.queries = []

    async def query(self, sql, parameters, settings):
        self.queries.append((sql, parameters, settings))
        return SimpleNamespace(
            column_names=["event_time", "event_id", "payload_json"],
            result_rows=[
                (parameters["start_time"], "evt-spot-1", '{"last_price":"101"}')
            ],
        )

    async def insert(self, table, rows, column_names, settings=None):
        # Match clickhouse-connect AsyncClient.insert(): no query_id keyword.
        self.inserts.append((table, rows, column_names))
        self.insert_settings.append(settings)
        return SimpleNamespace(query_id=lambda: f"query-{len(self.inserts)}")

class ReusableContextClient:
    def __init__(self):
        self.context_creations = 0
        self.inserts = []
        self.insert_settings = []
        self.active_inserts = 0
        self.max_active_inserts = 0

    async def create_insert_context(self, table, column_names=None):
        self.context_creations += 1
        await asyncio.sleep(0)
        return SimpleNamespace(
            table=table,
            column_names=tuple(column_names or ()),
            data=None,
            settings={},
        )

    async def insert(self, *, context):
        self.active_inserts += 1
        self.max_active_inserts = max(
            self.max_active_inserts, self.active_inserts
        )
        try:
            rows = [list(row) for row in context.data]
            settings = dict(context.settings)
            await asyncio.sleep(0.01)
            self.inserts.append((context.table, rows, context.column_names))
            self.insert_settings.append(settings)
            return SimpleNamespace(
                query_id=lambda: f"query-{len(self.inserts)}"
            )
        finally:
            # Track concurrent calls, not the cumulative number of inserts.
            self.active_inserts -= 1
            # Match clickhouse-connect AsyncClient.data_insert() cleanup.
            context.data = None

    async def close(self):
        return None


@pytest.mark.asyncio
async def test_save_market_event_persists_canonical_envelope():
    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = FakeClient()
    repo._initialized = True
    repo._last_event_time = None

    event = make_event()
    await repo.save_market_event(event)

    table, rows, columns = repo._client.inserts[0]
    assert table == "market_events"
    assert rows[0][2] == event.event_id
    assert rows[0][5] == "binance"
    assert rows[0][6] == "usd_m_futures"
    assert rows[0][7] == "BTCUSDT"
    assert rows[0][8] == "BTCUSDT"
    assert rows[0][9] == "ticker"
    assert "payload_json" in columns
    assert repo._last_event_time == event.event_time.isoformat()


def test_live_persistence_schema_contains_required_contracts():
    assert "event_time DateTime64(3, 'UTC')" in CREATE_MARKET_EVENTS
    assert "ingest_time DateTime64(3, 'UTC')" in CREATE_MARKET_EVENTS
    assert "payload_json String" in CREATE_MARKET_EVENTS
    assert "market_type LowCardinality(String)" in CREATE_MARKET_EVENTS
    assert "instrument_id String" in CREATE_MARKET_EVENTS
    assert (
        "ORDER BY (instrument_id, event_type, event_time, event_id)"
        in CREATE_MARKET_EVENTS
    )
    assert "category LowCardinality(String)" in CREATE_LIVE_ANALYTICS_EVENTS
    assert "source_module LowCardinality(String)" in CREATE_LIVE_ANALYTICS_EVENTS
    assert "payload_json String" in CREATE_LIVE_ANALYTICS_EVENTS


@pytest.mark.asyncio
async def test_save_spot_market_event_persists_isolated_instrument_identity():
    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = FakeClient()
    repo._initialized = True
    repo._last_event_time = None

    now = datetime.now(timezone.utc)
    event = MarketEvent(
        event_type=MarketEventType.TICKER,
        exchange="binance",
        market="spot",
        market_type="spot",
        venue="binance",
        instrument_id="binance:spot:BTCUSDT",
        symbol="BTCUSDT",
        event_time=now,
        ingest_time=now,
        payload={"last_price": "100"},
        source=MarketSource.WEBSOCKET,
    )
    await repo.save_market_event(event)

    table, rows, columns = repo._client.inserts[0]
    assert table == "market_events"
    assert rows[0][6] == "spot"
    assert rows[0][7] == "binance:spot:BTCUSDT"
    assert rows[0][8] == "BTCUSDT"
    assert columns.index("market_type") == 6
    assert columns.index("instrument_id") == 7


@pytest.mark.asyncio
async def test_save_versioned_spot_market_event_preserves_revision_and_identity():
    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = FakeClient()
    repo._initialized = True
    repo._batch_size = 5000
    repo._last_event_time = None
    now = datetime.now(timezone.utc)
    event = MarketEvent(
        event_type=MarketEventType.KLINE,
        exchange="binance",
        market="spot",
        market_type="spot",
        instrument_id="binance:spot:BTCUSDT",
        symbol="BTCUSDT",
        event_time=now,
        ingest_time=now,
        payload={"close": "101.5", "is_closed": True},
        source=MarketSource.REST,
        event_revision=7,
    )

    await repo.save_market_event_versioned(event)

    table, rows, columns = repo._client.inserts[0]
    assert table == "market_event_versions"
    assert rows[0][2] == event.event_id
    assert rows[0][3] == 7
    assert rows[0][7] == "spot"
    assert rows[0][8] == "binance:spot:BTCUSDT"
    assert "event_revision" in columns
    assert "payload_json" in columns
    insert_settings = dict(repo._client.insert_settings[0])
    correlation_id = insert_settings.pop("log_comment")
    assert correlation_id.startswith("aitos:market_event_versions:")
    assert insert_settings == {
        "async_insert": 1,
        "wait_for_async_insert": 1,
        "async_insert_use_adaptive_busy_timeout": 1,
        "async_insert_busy_timeout_ms": CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS,
    }


def test_versioned_event_schema_uses_replacing_revision_semantics():
    assert "event_revision UInt64" in CREATE_VERSIONED_MARKET_EVENTS
    assert "ReplacingMergeTree(event_revision)" in CREATE_VERSIONED_MARKET_EVENTS
    assert "ORDER BY (instrument_id, event_id)" in CREATE_VERSIONED_MARKET_EVENTS


@pytest.mark.asyncio
async def test_load_versioned_events_filters_exact_spot_instrument_and_decodes_payload():
    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = FakeClient()
    repo._initialized = True
    repo._query_timeout_seconds = 5.0
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    end = start + timedelta(hours=1)

    rows = await repo.load_versioned_market_events(
        market_type="spot",
        instrument_id="binance:spot:BTCUSDT",
        event_types=("ticker",),
        start_time=start,
        end_time=end,
        limit=1000,
    )

    sql, parameters, _settings = repo._client.queries[0]
    assert "market_event_versions FINAL" in sql
    assert parameters["market_type"] == "spot"
    assert parameters["instrument_id"] == "binance:spot:BTCUSDT"
    assert parameters["event_types"] == ["ticker"]
    assert rows[0]["payload"] == {"last_price": "101"}


@pytest.mark.asyncio
async def test_versioned_event_loader_rejects_naive_or_reversed_time_ranges():
    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._initialized = True
    start = datetime(2026, 11, 1)
    end = start + timedelta(hours=1)

    with pytest.raises(ValueError, match="timezone-aware"):
        await repo.load_versioned_market_events(
            market_type="spot",
            instrument_id="binance:spot:BTCUSDT",
            start_time=start,
            end_time=end,
        )


@pytest.mark.asyncio
async def test_versioned_insert_fails_closed_without_durable_settings_support():
    class ClientWithoutDurableSettings:
        def __init__(self):
            self.calls = 0

        async def insert(self, table, rows, column_names, **kwargs):
            self.calls += 1
            if "settings" in kwargs:
                raise TypeError("settings are not supported")

    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = ClientWithoutDurableSettings()
    repo._initialized = True
    repo._batch_size = 1000
    repo._last_event_time = None

    with pytest.raises(TypeError):
        await repo.save_market_event_versioned(make_event())

    assert repo._client.calls == 1



@pytest.mark.asyncio
async def test_insert_rows_records_client_round_trip_latency():
    from collections import defaultdict, deque

    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = FakeClient()
    repo._initialized = True
    repo._batch_size = 1000
    repo._insert_latency_samples_ms = defaultdict(lambda: deque(maxlen=512))

    await repo._insert_rows("trade_ticks", [[datetime.now(timezone.utc)]], ["time"])

    metrics = repo.insert_latency_snapshot()
    assert metrics["trade_ticks"]["count"] == 1
    assert metrics["trade_ticks"]["p50_ms"] >= 0
    assert metrics["trade_ticks"]["p95_ms"] >= 0
    assert metrics["trade_ticks"]["p99_ms"] >= 0
    correlation_id = metrics["trade_ticks"]["last_correlation_id"]
    assert correlation_id.startswith("aitos:trade_ticks:")
    assert metrics["trade_ticks"]["recent_correlation_ids"] == [correlation_id]
    assert metrics["trade_ticks"]["last_query_id"] == "query-1"
    assert metrics["trade_ticks"]["recent_query_ids"] == ["query-1"]
    insert_correlation = metrics["trade_ticks"]["recent_insert_correlations"][0]
    assert insert_correlation["correlation_id"] == correlation_id
    assert insert_correlation["query_id"] == "query-1"
    assert insert_correlation["client_round_trip_ms"] >= 0
    assert repo._client.insert_settings[0]["log_comment"] == correlation_id
    assert "query_id" not in repo._client.insert_settings[0]

@pytest.mark.asyncio
async def test_insert_rows_records_query_id_property_summaries():
    class PropertyQueryIdClient(FakeClient):
        async def insert(self, table, rows, column_names, settings=None):
            self.inserts.append((table, rows, column_names))
            self.insert_settings.append(settings)
            return SimpleNamespace(query_id="property-query-42")

    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = PropertyQueryIdClient()
    repo._initialized = True
    repo._batch_size = 1000

    await repo._insert_rows("trade_ticks", [[datetime.now(timezone.utc)]], ["time"])

    metrics = repo.insert_latency_snapshot()
    assert metrics["trade_ticks"]["last_query_id"] == "property-query-42"
    assert metrics["trade_ticks"]["recent_insert_correlations"][0]["query_id"] == "property-query-42"



@pytest.mark.asyncio
async def test_insert_rows_reuses_context_and_serializes_concurrent_batches():
    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = ReusableContextClient()
    repo._initialized = True
    repo._batch_size = 1

    await repo._insert_rows("trade_ticks", [[1], [2]], ["value"])
    await asyncio.gather(
        repo._insert_rows("trade_ticks", [[3]], ["value"]),
        repo._insert_rows("trade_ticks", [[4]], ["value"]),
    )

    client = repo._client
    assert client.context_creations == 1
    assert client.max_active_inserts == 1
    assert [item[1][0][0] for item in client.inserts] == [1, 2, 3, 4]
    assert all(
        settings["async_insert_busy_timeout_ms"]
        == CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS
        for settings in client.insert_settings
    )
    assert len(
        {settings["log_comment"] for settings in client.insert_settings}
    ) == 4

    metrics = repo.insert_latency_snapshot()["trade_ticks"]
    assert metrics["insert_context_cache_misses"] == 1
    assert metrics["insert_context_cache_hits"] == 2
    assert metrics["insert_context_reuse_count"] == 3
    assert metrics["insert_context_creation"]["count"] == 1
    assert metrics["insert_context_creation"]["p95_ms"] >= 0
    assert len(metrics["recent_query_ids"]) == 4

    await repo.shutdown()
    assert repo._insert_contexts == {}


@pytest.mark.asyncio
async def test_single_row_repository_writes_reuse_context_and_preserve_deduplication():
    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = ReusableContextClient()
    repo._initialized = True
    repo._batch_size = 64

    await repo.save_market_event(make_event())
    await repo.save_market_event(make_event())
    assert repo._client.context_creations == 1
    assert len(repo._client.inserts) == 2
    assert all(
        settings["wait_for_async_insert"] == 1
        for settings in repo._client.insert_settings
    )
    assert all(
        settings["log_comment"].startswith("aitos:market_events:")
        for settings in repo._client.insert_settings
    )

    record = SimpleNamespace(
        experience_id="experience-42",
        timestamp=datetime.now(timezone.utc),
        source="paper",
        symbol="BTCUSDT",
        decision="LONG",
        outcome="WIN",
        reward=1.0,
        confidence=0.9,
        quantity=0.01,
        price=90000.0,
        features={},
        market_state={},
        risk_state={},
        strategy_version="v1",
        model_version="m1",
        metadata={},
    )
    await repo.save_learning_experience(record)

    assert repo._client.context_creations == 2
    assert repo._client.insert_settings[-1]["async_insert_deduplicate"] == 1
    assert (
        repo._client.insert_settings[-1]["insert_deduplication_token"]
        == "experience-42"
    )
    assert repo._client.insert_settings[-1]["log_comment"].startswith(
        "aitos:learning_experiences:"
    )


@pytest.mark.asyncio
async def test_insert_rows_does_not_create_context_for_empty_batch():
    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = ReusableContextClient()
    repo._initialized = True
    repo._batch_size = 1

    await repo._insert_rows("trade_ticks", [], ["value"])

    assert repo._client.context_creations == 0
    assert repo._client.inserts == []


@pytest.mark.asyncio
async def test_server_insert_latency_snapshot_correlates_query_and_flush_logs():
    class ServerLogClient:
        def __init__(self):
            self.calls = []

        async def query(self, sql, parameters):
            self.calls.append((sql, parameters))
            if "FROM system.asynchronous_insert_log" in sql:
                return SimpleNamespace(
                    result_rows=[("query-1", "flush-1", "Ok", 2, "")]
                )
            if "flush_ids:Array(String)" in sql:
                return SimpleNamespace(result_rows=[("flush-1", 1.25, 0)])
            return SimpleNamespace(result_rows=[("query-1", 4.5, 2, 0)])

    repo = MarketDataRepository.__new__(MarketDataRepository)
    repo._client = ServerLogClient()
    repo._conn_params = {"database": "aitos"}
    repo._insert_query_ids = {"trade_ticks": ["query-1"]}

    metrics = await repo.insert_server_latency_snapshot()

    assert len(repo._client.calls) == 3
    assert metrics["trade_ticks"]["status"] == "correlated"
    assert metrics["trade_ticks"]["client_query_ids"] == ["query-1"]
    assert metrics["trade_ticks"]["source_query_rows"] == [
        {
            "query_id": "query-1",
            "query_duration_ms": 4.5,
            "written_rows": 2,
            "exception_code": 0,
        }
    ]
    assert metrics["trade_ticks"]["async_insert_rows"] == [
        {
            "query_id": "query-1",
            "flush_query_id": "flush-1",
            "status": "Ok",
            "rows": 2,
            "exception": "",
        }
    ]
    assert metrics["trade_ticks"]["flush_query_rows"] == [
        {
            "query_id": "flush-1",
            "query_duration_ms": 1.25,
            "exception_code": 0,
        }
    ]
    assert metrics["trade_ticks"]["source_query_latency"] == {
        "count": 1,
        "p50_ms": 4.5,
        "p95_ms": 4.5,
        "p99_ms": 4.5,
        "max_ms": 4.5,
    }
    assert metrics["trade_ticks"]["flush_query_latency"] == {
        "count": 1,
        "p50_ms": 1.25,
        "p95_ms": 1.25,
        "p99_ms": 1.25,
        "max_ms": 1.25,
    }
