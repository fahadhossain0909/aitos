"""ClickHouse repository for market and long-lived learning data."""

from __future__ import annotations

import asyncio
import json
import math
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Any

import clickhouse_connect

from aitos.config.tuning import load_tuning_settings
from aitos.core.contracts import (
    AITOSModule,
    Event,
    EventResponse,
    HealthStatus,
    ModuleStatus,
)
from aitos.core.exceptions import ModuleNotInitializedError
from aitos.learning.experience import ExperienceRecord
from aitos.logging_setup import get_logger
from aitos.models.market import (
    FundingRate,
    Kline,
    OpenInterest,
    OrderBookSnapshot,
    TradeTick,
)

logger = get_logger("aitos.data.repository")
# Must stay below the 2s outer module health timeout while tolerating transient
# event-loop bursts under ClickHouse write load.
HEALTH_PROBE_TIMEOUT_SECONDS = 1.5
CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS = 20

CREATE_MARKET_OHLCV = """
CREATE TABLE IF NOT EXISTS market_ohlcv (
    time DateTime64(3, 'UTC'), symbol String, timeframe String,
    open Float64, high Float64, low Float64, close Float64,
    volume Float64, quote_volume Float64, trades_count UInt32,
    taker_buy_volume Float64, taker_buy_quote_volume Float64
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time)
ORDER BY (symbol, timeframe, time)
"""
CREATE_ORDER_BOOK_SNAPSHOTS = """
CREATE TABLE IF NOT EXISTS order_book_snapshots (
    time DateTime64(3, 'UTC'), symbol String, bid_levels String, ask_levels String,
    spread Float64, depth_ratio Float64, last_update_id UInt64
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time) ORDER BY (symbol, time)
SETTINGS non_replicated_deduplication_window = 10000
"""
CREATE_TRADE_TICKS = """
CREATE TABLE IF NOT EXISTS trade_ticks (
    time DateTime64(3, 'UTC'), symbol String, trade_id UInt64, price Float64,
    quantity Float64, side String, is_buyer_maker UInt8
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time) ORDER BY (symbol, time)
SETTINGS non_replicated_deduplication_window = 10000
"""
CREATE_FUNDING_RATES = """
CREATE TABLE IF NOT EXISTS funding_rates (
    time DateTime64(3, 'UTC'), symbol String, funding_rate Float64, mark_price Float64
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time) ORDER BY (symbol, time)
"""
CREATE_DEPTH_EVENTS = """
CREATE TABLE IF NOT EXISTS depth_events (
    event_time DateTime64(3, 'UTC'), symbol LowCardinality(String),
    final_update_id UInt64, previous_update_id UInt64, payload_json String
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (symbol, event_time, final_update_id)
SETTINGS non_replicated_deduplication_window = 10000
"""
CREATE_OPEN_INTEREST = """
CREATE TABLE IF NOT EXISTS open_interest (
    time DateTime64(3, 'UTC'), symbol String, open_interest Float64
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time) ORDER BY (symbol, time)
"""
CREATE_MARKET_EVENTS = """
CREATE TABLE IF NOT EXISTS market_events (
    event_time DateTime64(3, 'UTC'), ingest_time DateTime64(3, 'UTC'),
    event_id String, exchange LowCardinality(String), market LowCardinality(String),
    venue LowCardinality(String), market_type LowCardinality(String),
    instrument_id String, symbol LowCardinality(String),
    event_type LowCardinality(String), source LowCardinality(String),
    sequence Nullable(UInt64), schema_version UInt16,
    correlation_id String, trace_id String, payload_json String
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (instrument_id, event_type, event_time, event_id)
"""
CREATE_VERSIONED_MARKET_EVENTS = """
CREATE TABLE IF NOT EXISTS market_event_versions (
    event_time DateTime64(3, 'UTC'), ingest_time DateTime64(3, 'UTC'),
    event_id String, event_revision UInt64,
    exchange LowCardinality(String), market LowCardinality(String),
    venue LowCardinality(String), market_type LowCardinality(String),
    instrument_id String, symbol LowCardinality(String),
    event_type LowCardinality(String), source LowCardinality(String),
    sequence Nullable(UInt64), schema_version UInt16,
    correlation_id String, trace_id String, payload_json String
) ENGINE = ReplacingMergeTree(event_revision)
PARTITION BY toYYYYMM(event_time)
ORDER BY (instrument_id, event_id)
"""
CREATE_LIVE_ANALYTICS_EVENTS = """
CREATE TABLE IF NOT EXISTS live_analytics_events (
    event_time DateTime64(3, 'UTC'), ingest_time DateTime64(3, 'UTC'),
    event_id String, category LowCardinality(String), exchange LowCardinality(String),
    market LowCardinality(String), symbol LowCardinality(String),
    source_module LowCardinality(String), correlation_id String,
    schema_version String, payload_json String
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (category, symbol, event_time, event_id)
"""
CREATE_LEARNING_EXPERIENCES = """
CREATE TABLE IF NOT EXISTS learning_experiences (
    experience_id UUID, timestamp DateTime64(3, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT timestamp,
    source LowCardinality(String),
    symbol LowCardinality(String), decision LowCardinality(String), outcome Nullable(String),
    reward Float64, confidence Float64, quantity Float64, price Nullable(Float64),
    features_json String, market_state_json String, risk_state_json String,
    strategy_version String, model_version String, metadata_json String
) ENGINE = MergeTree() PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, timestamp, experience_id)
"""
CREATE_TRADE_RUNTIME_STATE = """
CREATE TABLE IF NOT EXISTS trade_runtime_state (
    trade_id String, symbol LowCardinality(String), state LowCardinality(String),
    payload_json String, updated_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(updated_at) ORDER BY trade_id
"""
CREATE_PORTFOLIO_DRAWDOWN_STATE = """
CREATE TABLE IF NOT EXISTS portfolio_drawdown_state (
    asset LowCardinality(String), time DateTime64(3, 'UTC'), equity_usd Float64,
    peak_equity_usd Float64, drawdown_pct Float64
) ENGINE = ReplacingMergeTree(time) ORDER BY asset
"""

ALL_DDL = [
    CREATE_MARKET_OHLCV,
    CREATE_ORDER_BOOK_SNAPSHOTS,
    CREATE_DEPTH_EVENTS,
    CREATE_TRADE_TICKS,
    CREATE_FUNDING_RATES,
    CREATE_OPEN_INTEREST,
    CREATE_MARKET_EVENTS,
    CREATE_VERSIONED_MARKET_EVENTS,
    CREATE_LIVE_ANALYTICS_EVENTS,
    CREATE_LEARNING_EXPERIENCES,
    CREATE_TRADE_RUNTIME_STATE,
    CREATE_PORTFOLIO_DRAWDOWN_STATE,
]


class MarketDataRepository(AITOSModule):
    """Persistent data layer used by paper/live and future historical replay."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 8123,
        username: str = "default",
        password: str = "",
        database: str = "aitos",
        batch_size: int | None = None,
        query_timeout_seconds: float | None = None,
    ) -> None:
        storage = load_tuning_settings().storage
        self._batch_size = batch_size or storage.clickhouse_batch_size
        self._query_timeout_seconds = (
            query_timeout_seconds or storage.clickhouse_query_timeout_seconds
        )
        self._conn_params = dict(
            host=host,
            port=port,
            username=username,
            password=password,
            database=database,
            send_receive_timeout=max(1, math.ceil(self._query_timeout_seconds)),
        )
        self._client = None
        self._initialized = False
        self._last_event_time: str | None = None
        self._insert_latency_samples_ms: dict[str, deque[float]] = defaultdict(
            lambda: deque(maxlen=512)
        )
        self._insert_correlation_ids: dict[str, deque[str]] = defaultdict(
            lambda: deque(maxlen=16)
        )
        self._insert_contexts: dict[tuple[str, tuple[str, ...]], Any] = {}
        self._insert_context_locks: dict[
            tuple[str, tuple[str, ...]], asyncio.Lock
        ] = {}
        self._insert_context_cache_hits: dict[str, int] = defaultdict(int)
        self._insert_context_cache_misses: dict[str, int] = defaultdict(int)
        self._insert_context_reuse_count: dict[str, int] = defaultdict(int)
        self._insert_context_creation_samples_ms: dict[
            str, deque[float]
        ] = defaultdict(lambda: deque(maxlen=512))

    @property
    def module_id(self) -> str:
        return "market-data-repository"

    @property
    def version(self) -> str:
        return "1.2.0"

    async def initialize(self, config: dict[str, Any]) -> None:
        if self._initialized:
            return
        # A prior close failure must be retried before replacing its handle.
        if self._client is not None:
            await self.shutdown()
        self._client = await clickhouse_connect.get_async_client(**self._conn_params)
        try:
            for ddl in ALL_DDL:
                await self._client.command(ddl)
            # CREATE IF NOT EXISTS does not migrate an already-created table.
            # Keep the runtime-created schema compatible with the durable learner.
            await self._client.command(
                "ALTER TABLE learning_experiences "
                "ADD COLUMN IF NOT EXISTS ingested_at DateTime64(3, 'UTC') DEFAULT timestamp"
            )
            # CREATE IF NOT EXISTS does not migrate existing market_events tables.
            # Defaults preserve historical Futures rows while separating Spot identity.
            for migration in (
                "ADD COLUMN IF NOT EXISTS venue LowCardinality(String) DEFAULT exchange",
                "ADD COLUMN IF NOT EXISTS market_type LowCardinality(String) DEFAULT market",
                "ADD COLUMN IF NOT EXISTS instrument_id String DEFAULT symbol",
            ):
                await self._client.command(f"ALTER TABLE market_events {migration}")
        except BaseException:
            # Cancellation is also a startup failure: release acquired resources
            # without hiding the original schema/connection failure.
            try:
                await self.shutdown()
            except Exception as cleanup_error:
                logger.error(
                    "Repository startup cleanup failed (%s); client retained for retry",
                    type(cleanup_error).__name__,
                )
            raise
        self._initialized = True
        logger.info(
            "MarketDataRepository initialized with live market/analytics and durable trading tables"
        )

    async def health_check(self) -> HealthStatus:
        start = time.monotonic()
        try:
            await asyncio.wait_for(
                self._client.command("SELECT 1"), timeout=HEALTH_PROBE_TIMEOUT_SECONDS
            )
            status = ModuleStatus.HEALTHY
            details = {
                "probe": "bounded_select_1",
                "probe_timeout_seconds": HEALTH_PROBE_TIMEOUT_SECONDS,
                "insert_latency_by_table": self.insert_latency_snapshot(),
            }
        except Exception as exc:
            logger.error("repository health check failed: %s", exc)
            status = ModuleStatus.UNHEALTHY
            details = {
                "error_type": type(exc).__name__,
                "error": str(exc)[:300],
                "probe": "bounded_select_1",
                "probe_timeout_seconds": HEALTH_PROBE_TIMEOUT_SECONDS,
                "insert_latency_by_table": self.insert_latency_snapshot(),
            }
        return HealthStatus(
            module_id=self.module_id,
            status=status,
            latency_ms=(time.monotonic() - start) * 1000,
            last_event_time=self._last_event_time,
            details=details,
        )

    async def shutdown(self, grace_period_seconds: float = 30.0) -> None:
        # Fail closed immediately, including when close raises or is cancelled.
        self._initialized = False
        # Insert contexts are bound to one AsyncClient and must never survive
        # a client close/reconnect.
        getattr(self, "_insert_contexts", {}).clear()
        if self._client is not None:
            await self._client.close()
            self._client = None

    async def emit_events(self):
        return
        yield

    async def handle_event(self, event: Event) -> EventResponse | None:
        return None

    async def ensure_learning_experience_schema(self) -> None:
        self._require_initialized()
        await self._client.command(CREATE_LEARNING_EXPERIENCES)
        await self._client.command(
            "ALTER TABLE learning_experiences "
            "ADD COLUMN IF NOT EXISTS ingested_at DateTime64(3, 'UTC') DEFAULT timestamp"
        )

    async def save_market_event(self, event: Any) -> None:
        self._require_initialized()
        await self._insert_rows(
            "market_events",
            [[
                event.event_time,
                event.ingest_time,
                event.event_id,
                event.exchange,
                event.market,
                event.venue or event.exchange,
                event.market_type or event.market,
                event.instrument_id or event.symbol,
                event.symbol,
                event.event_type.value,
                event.source.value,
                event.sequence,
                event.schema_version,
                event.correlation_id or event.event_id,
                event.trace_id or event.event_id,
                json.dumps(event.payload, sort_keys=True, default=str),
            ]],
            column_names=[
                "event_time", "ingest_time", "event_id", "exchange", "market",
                "venue", "market_type", "instrument_id", "symbol", "event_type",
                "source", "sequence", "schema_version", "correlation_id",
                "trace_id", "payload_json",
            ],
        )
        self._last_event_time = event.event_time.isoformat()

    async def save_market_event_versioned(self, event: Any) -> None:
        """Persist one immutable event through the batch insert path."""
        await self.save_market_events_versioned([event])

    async def save_market_events_versioned(
        self, events: list[Any], *, idempotency_key: str | None = None
    ) -> None:
        """Insert canonical event batches with durable server-side async inserts."""
        self._require_initialized()
        if not events:
            return
        rows = [
            [
                event.event_time,
                event.ingest_time,
                event.event_id,
                event.event_revision,
                event.exchange,
                event.market,
                event.venue or event.exchange,
                event.market_type or event.market,
                event.instrument_id or event.symbol,
                event.symbol,
                event.event_type.value,
                event.source.value,
                event.sequence,
                event.schema_version,
                event.correlation_id or event.event_id,
                event.trace_id or event.event_id,
                json.dumps(event.payload, sort_keys=True, default=str),
            ]
            for event in events
        ]
        await self._insert_rows(
            "market_event_versions",
            rows,
            column_names=[
                "event_time",
                "ingest_time",
                "event_id",
                "event_revision",
                "exchange",
                "market",
                "venue",
                "market_type",
                "instrument_id",
                "symbol",
                "event_type",
                "source",
                "sequence",
                "schema_version",
                "correlation_id",
                "trace_id",
                "payload_json",
            ],
            idempotency_key=idempotency_key,
        )
        self._last_event_time = max(
            event.event_time for event in events
        ).isoformat()

    async def get_market_events_versioned(
        self, instrument_id: str, *, limit: int = 1000
    ) -> list[dict[str, Any]]:
        """Read canonical events with ClickHouse logical ReplacingMergeTree dedup."""
        self._require_initialized()
        bounded_limit = max(1, min(100_000, int(limit)))
        result = await self._client.query(
            """
            SELECT event_time, ingest_time, event_id, event_revision, exchange,
                   market, venue, market_type, instrument_id, symbol, event_type,
                   source, sequence, schema_version, correlation_id, trace_id,
                   payload_json
            FROM market_event_versions FINAL
            WHERE instrument_id = {instrument_id:String}
            ORDER BY event_time DESC, event_id
            LIMIT {limit:UInt32}
            """,
            parameters={"instrument_id": instrument_id, "limit": bounded_limit},
        )
        return [
            dict(zip(result.column_names, row))
            for row in result.result_rows
        ]

    async def get_market_event_projection_counts(
        self, instrument_id: str
    ) -> dict[str, int]:
        """Report physical rows separately from event-ID logical cardinality."""
        self._require_initialized()
        result = await self._client.query(
            """
            SELECT count() AS physical_rows, uniqExact(event_id) AS logical_events
            FROM market_event_versions
            WHERE instrument_id = {instrument_id:String}
            """,
            parameters={"instrument_id": instrument_id},
        )
        if not result.result_rows:
            return {
                "physical_rows": 0,
                "logical_events": 0,
                "duplicate_physical_rows": 0,
            }
        physical_rows, logical_events = (
            int(value) for value in result.result_rows[0]
        )
        return {
            "physical_rows": physical_rows,
            "logical_events": logical_events,
            "duplicate_physical_rows": max(0, physical_rows - logical_events),
        }

    async def save_live_analytics_event(
        self,
        *,
        category: str,
        symbol: str,
        payload: dict[str, Any],
        event_time: Any,
        ingest_time: Any | None = None,
        event_id: str | None = None,
        exchange: str = "unknown",
        market: str = "unknown",
        source_module: str = "unknown",
        correlation_id: str | None = None,
        schema_version: str = "1.0",
    ) -> None:
        self._require_initialized()
        ingest_time = ingest_time or event_time
        event_id = event_id or f"{category}:{symbol}:{event_time.isoformat()}"
        await self._insert_rows(
            "live_analytics_events",
            [[
                event_time, ingest_time, event_id, category, exchange, market,
                symbol, source_module, correlation_id or event_id, schema_version,
                json.dumps(payload, sort_keys=True, default=str),
            ]],
            column_names=[
                "event_time", "ingest_time", "event_id", "category", "exchange",
                "market", "symbol", "source_module", "correlation_id",
                "schema_version", "payload_json",
            ],
        )

    async def save_kline(self, kline: Kline) -> None:
        self._require_initialized()
        await self._insert_rows(
            "market_ohlcv",
            [[
                kline.open_time, kline.symbol, kline.timeframe, kline.open,
                kline.high, kline.low, kline.close, kline.volume,
                kline.quote_volume, kline.trades_count, kline.taker_buy_volume,
                kline.taker_buy_quote_volume,
            ]],
            column_names=[
                "time", "symbol", "timeframe", "open", "high", "low", "close",
                "volume", "quote_volume", "trades_count", "taker_buy_volume",
                "taker_buy_quote_volume",
            ],
        )

    async def save_order_book_snapshot(self, book: OrderBookSnapshot) -> None:
        await self.save_order_book_snapshots([book])

    async def save_orderbook_snapshot(self, book: OrderBookSnapshot) -> None:
        await self.save_order_book_snapshot(book)

    async def save_order_book_snapshots(
        self, books: list[OrderBookSnapshot], *, idempotency_key: str | None = None
    ) -> None:
        self._require_initialized()
        if not books:
            return
        rows = [
            [
                book.timestamp,
                book.symbol,
                json.dumps(book.bids),
                json.dumps(book.asks),
                book.spread,
                book.depth_ratio,
                book.last_update_id,
            ]
            for book in books
        ]
        await self._insert_rows(
            "order_book_snapshots",
            rows,
            column_names=[
                "time",
                "symbol",
                "bid_levels",
                "ask_levels",
                "spread",
                "depth_ratio",
                "last_update_id",
            ],
            idempotency_key=idempotency_key,
        )
        depth_rows = []
        for book in books:
            event = book.depth_event
            if not isinstance(event, dict) or not event:
                continue
            event_time_ms = int(event.get("event_time_ms", 0))
            if event_time_ms <= 0:
                continue
            depth_rows.append(
                [
                    datetime.fromtimestamp(event_time_ms / 1000, tz=timezone.utc),
                    book.symbol,
                    int(event.get("final_update_id", book.last_update_id)),
                    int(
                        event.get("previous_update_id", max(0, book.last_update_id - 1))
                    ),
                    json.dumps(event, sort_keys=True, separators=(",", ":")),
                ]
            )
        if depth_rows:
            await self._insert_rows(
                "depth_events",
                depth_rows,
                column_names=[
                    "event_time",
                    "symbol",
                    "final_update_id",
                    "previous_update_id",
                    "payload_json",
                ],
                idempotency_key=(
                    f"{idempotency_key}:depth" if idempotency_key else None
                ),
            )

    async def save_depth_events(
        self, events: list[dict[str, Any]], *, idempotency_key: str | None = None
    ) -> None:
        """Persist raw sequenced exchange depth deltas for deterministic replay."""
        self._require_initialized()
        rows = []
        for event in events:
            payload = dict(event.get("payload") or {})
            final_update_id = payload.get("final_update_id", payload.get("u"))
            if final_update_id is None:
                continue
            first_update_id = payload.get("first_update_id", payload.get("U", 0))
            previous_update_id = payload.get(
                "previous_update_id",
                payload.get("pu", max(0, int(first_update_id) - 1)),
            )
            event_time = event.get("event_time")
            if event_time is None:
                continue
            rows.append(
                [
                    event_time,
                    str(event["symbol"]).upper(),
                    int(final_update_id),
                    int(previous_update_id or 0),
                    json.dumps(payload, sort_keys=True, separators=(",", ":")),
                ]
            )
        if rows:
            await self._insert_rows(
                "depth_events",
                rows,
                column_names=[
                    "event_time",
                    "symbol",
                    "final_update_id",
                    "previous_update_id",
                    "payload_json",
                ],
                idempotency_key=(f"{idempotency_key}:depth" if idempotency_key else None),
            )

    async def save_trade_tick(self, trade: TradeTick) -> None:
        await self.save_trade_ticks([trade])

    async def save_trade_ticks(
        self, trades: list[TradeTick], *, idempotency_key: str | None = None
    ) -> None:
        self._require_initialized()
        if not trades:
            return
        rows = [
            [
                trade.timestamp,
                trade.symbol,
                trade.trade_id,
                trade.price,
                trade.quantity,
                trade.side.value,
                int(trade.is_buyer_maker),
            ]
            for trade in trades
        ]
        await self._insert_rows(
            "trade_ticks",
            rows,
            column_names=[
                "time",
                "symbol",
                "trade_id",
                "price",
                "quantity",
                "side",
                "is_buyer_maker",
            ],
            idempotency_key=idempotency_key,
        )

    async def save_funding_rate(self, funding: FundingRate) -> None:
        self._require_initialized()
        await self._insert_rows(
            "funding_rates",
            [[funding.funding_time, funding.symbol, funding.funding_rate, funding.mark_price]],
            column_names=["time", "symbol", "funding_rate", "mark_price"],
        )

    async def save_open_interest(self, oi: OpenInterest) -> None:
        self._require_initialized()
        await self._insert_rows(
            "open_interest",
            [[oi.timestamp, oi.symbol, oi.open_interest]],
            column_names=["time", "symbol", "open_interest"],
        )

    async def save_learning_experience(self, record: ExperienceRecord) -> None:
        self._require_initialized()
        await self._insert_rows(
            "learning_experiences",
            [[
                record.experience_id, record.timestamp, record.source, record.symbol,
                record.decision, record.outcome, record.reward, record.confidence,
                record.quantity, record.price,
                json.dumps(record.features, sort_keys=True, default=str),
                json.dumps(record.market_state, sort_keys=True, default=str),
                json.dumps(record.risk_state, sort_keys=True, default=str),
                record.strategy_version, record.model_version,
                json.dumps(record.metadata, sort_keys=True, default=str),
            ]],
            column_names=[
                "experience_id", "timestamp", "source", "symbol", "decision",
                "outcome", "reward", "confidence", "quantity", "price",
                "features_json", "market_state_json", "risk_state_json",
                "strategy_version", "model_version", "metadata_json",
            ],
            settings={
                "async_insert_deduplicate": 1,
                "insert_deduplication_token": str(record.experience_id),
            },
        )

    async def load_versioned_market_events(
        self,
        *,
        market_type: str,
        instrument_id: str,
        event_types: tuple[str, ...] = ("ticker",),
        start_time: datetime,
        end_time: datetime,
        limit: int = 200_000,
    ) -> list[dict[str, Any]]:
        """Load point-in-time canonical events with explicit market identity."""
        if not market_type or not instrument_id:
            raise ValueError("market_type and instrument_id are required")
        if (
            start_time.tzinfo is None
            or end_time.tzinfo is None
            or end_time <= start_time
        ):
            raise ValueError("event history requires an ordered timezone-aware range")
        if not event_types or limit < 1:
            raise ValueError("event_types and a positive limit are required")
        rows = await self._query(
            """
            SELECT event_time, ingest_time, event_id, event_revision,
                   exchange, market, venue, market_type, instrument_id, symbol,
                   event_type, source, sequence, schema_version,
                   correlation_id, trace_id, payload_json
            FROM market_event_versions FINAL
            WHERE market_type = {market_type:String}
              AND instrument_id = {instrument_id:String}
              AND event_type IN {event_types:Array(String)}
              AND event_time >= {start_time:DateTime64(3, 'UTC')}
              AND event_time < {end_time:DateTime64(3, 'UTC')}
            ORDER BY event_time ASC, event_id ASC
            LIMIT {limit:UInt32}
            """,
            {
                "market_type": market_type,
                "instrument_id": instrument_id,
                "event_types": list(event_types),
                "start_time": start_time,
                "end_time": end_time,
                "limit": limit,
            },
        )
        for row in rows:
            payload_json = row.pop("payload_json", "{}")
            try:
                row["payload"] = json.loads(payload_json or "{}")
            except (TypeError, json.JSONDecodeError):
                row["payload"] = {}
        return rows

    async def get_recent_klines(
        self, symbol: str, timeframe: str, limit: int = 500
    ) -> list[dict[str, Any]]:
        self._require_initialized()
        result = await self._client.query(
            "SELECT * FROM market_ohlcv WHERE symbol = {symbol:String} AND timeframe = {timeframe:String} ORDER BY time DESC LIMIT {limit:UInt32}",
            parameters={"symbol": symbol, "timeframe": timeframe, "limit": limit},
            settings={
                "max_execution_time": max(1, math.ceil(self._query_timeout_seconds))
            },
        )
        return [dict(zip(result.column_names, row)) for row in result.result_rows]

    async def _query(
        self, sql: str, parameters: dict[str, Any]
    ) -> list[dict[str, Any]]:
        self._require_initialized()
        result = await self._client.query(
            sql,
            parameters=parameters,
            settings={
                "max_execution_time": max(1, math.ceil(self._query_timeout_seconds))
            },
        )
        return [dict(zip(result.column_names, row)) for row in result.result_rows]

    async def _insert_rows(
        self,
        table: str,
        rows: list[list[Any]],
        column_names: list[str],
        settings: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> None:
        """Insert bounded batches with stable retry deduplication tokens.

        ClickHouse deduplication is bounded by the server's configured
        deduplication window; this is not an eternal exactly-once ledger.
        """
        self._require_initialized()
        if not rows:
            return
        samples_by_table = getattr(self, "_insert_latency_samples_ms", None)
        if samples_by_table is None:
            samples_by_table = defaultdict(lambda: deque(maxlen=512))
            self._insert_latency_samples_ms = samples_by_table

        context_key = (table, tuple(column_names))
        contexts = getattr(self, "_insert_contexts", None)
        if contexts is None:
            contexts = {}
            self._insert_contexts = contexts
        locks = getattr(self, "_insert_context_locks", None)
        if locks is None:
            locks = {}
            self._insert_context_locks = locks
        context_lock = locks.get(context_key)
        if context_lock is None:
            context_lock = asyncio.Lock()
            locks[context_key] = context_lock

        async with context_lock:
            context = contexts.get(context_key)
            context_creation_ms = 0.0
            create_context = getattr(self._client, "create_insert_context", None)
            if context is not None:
                hits = getattr(self, "_insert_context_cache_hits", None)
                if hits is None:
                    hits = defaultdict(int)
                    self._insert_context_cache_hits = hits
                hits[table] += 1
                reuse_count = getattr(self, "_insert_context_reuse_count", None)
                if reuse_count is None:
                    reuse_count = defaultdict(int)
                    self._insert_context_reuse_count = reuse_count
                reuse_count[table] += 1
            elif callable(create_context):
                misses = getattr(self, "_insert_context_cache_misses", None)
                if misses is None:
                    misses = defaultdict(int)
                    self._insert_context_cache_misses = misses
                misses[table] += 1
                context_started = time.perf_counter()
                try:
                    context = await create_context(table, column_names=column_names)
                finally:
                    context_creation_ms = (
                        time.perf_counter() - context_started
                    ) * 1000.0
                    creation_samples = getattr(
                        self, "_insert_context_creation_samples_ms", None
                    )
                    if creation_samples is None:
                        creation_samples = defaultdict(
                            lambda: deque(maxlen=512)
                        )
                        self._insert_context_creation_samples_ms = creation_samples
                    creation_samples[table].append(context_creation_ms)
                contexts[context_key] = context

            batch_size = max(1, int(getattr(self, "_batch_size", len(rows))))
            for offset in range(0, len(rows), batch_size):
                batch = rows[offset : offset + batch_size]
                if context is not None and offset > 0:
                    reuse_count = getattr(self, "_insert_context_reuse_count", None)
                    if reuse_count is None:
                        reuse_count = defaultdict(int)
                        self._insert_context_reuse_count = reuse_count
                    reuse_count[table] += 1
                # Canonical persistence ACKs are issued only after ClickHouse
                # has flushed the async insert. Never fall back to fire-and-forget.
                # A fresh comment identifies each insert without passing the
                # unsupported query_id keyword to clickhouse-connect.
                correlation_id = f"aitos:{table}:{uuid.uuid4().hex}"
                correlation_ids = getattr(self, "_insert_correlation_ids", None)
                if correlation_ids is None:
                    correlation_ids = defaultdict(lambda: deque(maxlen=16))
                    self._insert_correlation_ids = correlation_ids
                correlation_ids[table].append(correlation_id)
                query_ids = getattr(self, "_insert_query_ids", None)
                if query_ids is None:
                    query_ids = defaultdict(lambda: deque(maxlen=16))
                    self._insert_query_ids = query_ids
                correlation_records = getattr(
                    self, "_insert_correlation_records", None
                )
                if correlation_records is None:
                    correlation_records = defaultdict(lambda: deque(maxlen=16))
                    self._insert_correlation_records = correlation_records

                insert_settings = {
                    "async_insert": 1,
                    "wait_for_async_insert": 1,
                    "async_insert_use_adaptive_busy_timeout": 1,
                    "async_insert_busy_timeout_ms": CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS,
                    **(settings or {}),
                    **(
                        {
                            "async_insert_deduplicate": 1,
                            "insert_deduplication_token": (
                                f"{idempotency_key}:{offset // batch_size}"
                            ),
                        }
                        if idempotency_key
                        else {}
                    ),
                    "log_comment": correlation_id,
                }
                started = time.perf_counter()
                query_id = None
                try:
                    if context is not None:
                        # AsyncClient.data_insert clears context.data in its
                        # finally block. The table lock prevents concurrent
                        # batches from overwriting this mutable insert buffer.
                        context.data = batch
                        context.settings = insert_settings
                        summary = await self._client.insert(context=context)
                    else:
                        # Compatibility path for older clients and lightweight
                        # test doubles without reusable insert-context support.
                        summary = await self._client.insert(
                            table,
                            batch,
                            column_names=column_names,
                            settings=insert_settings,
                        )
                    query_id_value = getattr(summary, "query_id", None)
                    if callable(query_id_value):
                        query_id_value = query_id_value()
                    query_id = str(query_id_value) if query_id_value else None
                    if query_id:
                        query_ids[table].append(query_id)
                finally:
                    round_trip_ms = (time.perf_counter() - started) * 1000.0
                    if offset == 0:
                        round_trip_ms += context_creation_ms
                    samples_by_table[table].append(round_trip_ms)
                    correlation_records[table].append(
                        {
                            "correlation_id": correlation_id,
                            "query_id": query_id,
                            "client_round_trip_ms": round(round_trip_ms, 3),
                        }
                    )

    def _context_creation_latency_snapshot(self, table: str) -> dict[str, Any]:
        samples = sorted(
            getattr(self, "_insert_context_creation_samples_ms", {}).get(table, ())
        )
        if not samples:
            return {"count": 0, "p50_ms": None, "p95_ms": None, "max_ms": None}

        def percentile(fraction: float) -> float:
            index = min(
                len(samples) - 1,
                max(0, math.ceil(len(samples) * fraction) - 1),
            )
            return round(samples[index], 3)

        return {
            "count": len(samples),
            "p50_ms": percentile(0.50),
            "p95_ms": percentile(0.95),
            "max_ms": round(samples[-1], 3),
        }

    def insert_latency_snapshot(self) -> dict[str, dict[str, Any]]:
        """Client round-trip latency to compare with server-side system.query_log."""
        result = {}
        for table, samples in getattr(self, "_insert_latency_samples_ms", {}).items():
            ordered = sorted(samples)

            def percentile(fraction: float) -> float | None:
                if not ordered:
                    return None
                index = min(
                    len(ordered) - 1,
                    max(0, math.ceil(len(ordered) * fraction) - 1),
                )
                return round(ordered[index], 3)

            correlation_ids = getattr(self, "_insert_correlation_ids", {}).get(
                table, ()
            )
            query_ids = getattr(self, "_insert_query_ids", {}).get(table, ())
            correlation_records = getattr(
                self, "_insert_correlation_records", {}
            ).get(table, ())
            result[table] = {
                "count": len(ordered),
                "p50_ms": percentile(0.50),
                "p95_ms": percentile(0.95),
                "p99_ms": percentile(0.99),
                "max_ms": round(ordered[-1], 3) if ordered else None,
                "last_correlation_id": (
                    correlation_ids[-1] if correlation_ids else None
                ),
                "recent_correlation_ids": list(correlation_ids),
                "last_query_id": query_ids[-1] if query_ids else None,
                "recent_query_ids": list(query_ids),
                "recent_insert_correlations": list(correlation_records),
                "insert_context_cache_hits": getattr(
                    self, "_insert_context_cache_hits", {}
                ).get(table, 0),
                "insert_context_cache_misses": getattr(
                    self, "_insert_context_cache_misses", {}
                ).get(table, 0),
                "insert_context_reuse_count": getattr(
                    self, "_insert_context_reuse_count", {}
                ).get(table, 0),
                "insert_context_creation": self._context_creation_latency_snapshot(
                    table
                ),
            }
        return result

    async def insert_server_latency_snapshot(self) -> dict[str, dict[str, Any]]:
        """Correlate recent client INSERT query IDs with ClickHouse server logs.

        This is an opt-in diagnostic query, deliberately separate from the
        synchronous hot-path snapshot. Missing system-table privileges or
        disabled query logging are returned as per-table evidence, never as a
        reason to fail canonical market-data persistence.
        """
        if self._client is None:
            return {}
        result: dict[str, dict[str, Any]] = {}
        database = str(self._conn_params.get("database", "aitos"))
        for table, recent_ids in getattr(self, "_insert_query_ids", {}).items():
            query_ids = list(dict.fromkeys(str(value) for value in recent_ids if value))
            if not query_ids:
                continue
            try:
                source_result = await self._client.query(
                    """
                    SELECT
                        query_id,
                        query_duration_ms,
                        written_rows,
                        exception_code
                    FROM system.query_log
                    WHERE type = 'QueryFinish'
                      AND query_id IN {query_ids:Array(String)}
                    ORDER BY event_time_microseconds DESC
                    """,
                    parameters={"query_ids": query_ids},
                )
                source_rows = list(source_result.result_rows or [])
                async_result = await self._client.query(
                    """
                    SELECT
                        query_id,
                        flush_query_id,
                        status,
                        rows,
                        exception
                    FROM system.asynchronous_insert_log
                    WHERE database = {database:String}
                      AND `table` = {table:String}
                      AND query_id IN {query_ids:Array(String)}
                    ORDER BY event_time_microseconds DESC
                    """,
                    parameters={
                        "database": database,
                        "table": table,
                        "query_ids": query_ids,
                    },
                )
                async_rows = list(async_result.result_rows or [])
                flush_ids = list(
                    dict.fromkeys(
                        str(row[1]) for row in async_rows if len(row) > 1 and row[1]
                    )
                )
                flush_rows = []
                if flush_ids:
                    flush_result = await self._client.query(
                        """
                        SELECT query_id, query_duration_ms, exception_code
                        FROM system.query_log
                        WHERE type = 'QueryFinish'
                          AND query_id IN {flush_ids:Array(String)}
                        ORDER BY event_time_microseconds DESC
                        """,
                        parameters={"flush_ids": flush_ids},
                    )
                    flush_rows = list(flush_result.result_rows or [])
                source_query_rows = [
                    {
                        "query_id": str(row[0]),
                        "query_duration_ms": float(row[1] or 0.0),
                        "written_rows": int(row[2] or 0),
                        "exception_code": int(row[3] or 0),
                    }
                    for row in source_rows
                ]
                flush_query_rows = [
                    {
                        "query_id": str(row[0]),
                        "query_duration_ms": float(row[1] or 0.0),
                        "exception_code": int(row[2] or 0),
                    }
                    for row in flush_rows
                ]

                def latency_summary(values: list[float]) -> dict[str, Any]:
                    ordered = sorted(float(value) for value in values)
                    if not ordered:
                        return {
                            "count": 0,
                            "p50_ms": None,
                            "p95_ms": None,
                            "p99_ms": None,
                            "max_ms": None,
                        }

                    def percentile(fraction: float) -> float:
                        index = min(
                            len(ordered) - 1,
                            max(0, math.ceil(len(ordered) * fraction) - 1),
                        )
                        return round(ordered[index], 3)

                    return {
                        "count": len(ordered),
                        "p50_ms": percentile(0.50),
                        "p95_ms": percentile(0.95),
                        "p99_ms": percentile(0.99),
                        "max_ms": round(ordered[-1], 3),
                    }

                result[table] = {
                    "status": "correlated" if source_rows or async_rows else "no_server_log_rows",
                    "client_query_ids": query_ids,
                    "source_query_latency": latency_summary(
                        [row["query_duration_ms"] for row in source_query_rows]
                    ),
                    "flush_query_latency": latency_summary(
                        [row["query_duration_ms"] for row in flush_query_rows]
                    ),
                    "source_query_rows": source_query_rows,
                    "async_insert_rows": [
                        {
                            "query_id": str(row[0]),
                            "flush_query_id": str(row[1] or ""),
                            "status": str(row[2]),
                            "rows": int(row[3] or 0),
                            "exception": str(row[4] or ""),
                        }
                        for row in async_rows
                    ],
                    "flush_query_rows": flush_query_rows,
                }
            except Exception as exc:  # noqa: BLE001
                result[table] = {
                    "status": "server_log_unavailable",
                    "client_query_ids": query_ids,
                    "error": f"{type(exc).__name__}: {str(exc)[:300]}",
                }
        return result

    def _require_initialized(self) -> None:
        if not self._initialized:
            raise ModuleNotInitializedError(
                "MarketDataRepository.initialize() must be called first"
            )
