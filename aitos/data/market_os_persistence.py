"""Durable persistence for Market OS and live trading analytics.

Events are accumulated in bounded batches. The dedicated persistence consumer
holds its Redis acknowledgement until the corresponding ClickHouse batch is
confirmed, so transient storage failures apply backpressure instead of silently
discarding or prematurely acknowledging analytics events.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Any

from aitos.core.contracts import (
    AITOSModule,
    Event,
    EventResponse,
    HealthStatus,
    ModuleStatus,
)
from aitos.data.repository import MarketDataRepository
from aitos.eventbus.redis_bus import EventBus, Subscription
from aitos.logging_setup import get_logger

logger = get_logger("aitos.data.market_os_persistence")
BATCH_SIZE = 500
BATCH_FLUSH_INTERVAL_SECONDS = 1.0
RECENT_EVENT_ID_CACHE_SIZE = 100_000

CREATE_MARKET_ORDERFLOW = """
CREATE TABLE IF NOT EXISTS market_orderflow (
    time DateTime64(3, 'UTC'), event_id String, symbol LowCardinality(String),
    trade_count UInt64, buy_volume Float64, sell_volume Float64, delta Float64,
    cvd Float64, buy_ratio Float64, aggression Float64, imbalance Float64,
    vwap Float64, last_price Float64, direction String
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time)
ORDER BY (symbol, time, event_id)
"""
CREATE_MARKET_LIQUIDITY = """
CREATE TABLE IF NOT EXISTS market_liquidity_events (
    time DateTime64(3, 'UTC'), event_id String, symbol LowCardinality(String),
    kind LowCardinality(String), side LowCardinality(String), score Float64,
    price Float64, details_json String, last_update_id UInt64
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time)
ORDER BY (symbol, time, event_id)
"""
CREATE_MARKET_LIVE_STATE = """
CREATE TABLE IF NOT EXISTS market_live_state (
    time DateTime64(3, 'UTC'), event_id String, symbol LowCardinality(String),
    trade_count UInt64, order_flow_json String, liquidity_events_json String,
    best_bid Nullable(Float64), best_ask Nullable(Float64),
    state_timestamp Nullable(DateTime64(3, 'UTC'))
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time)
ORDER BY (symbol, time, event_id)
"""
CREATE_ORDER_BOOK_EVENTS = """
CREATE TABLE IF NOT EXISTS order_book_events (
    time DateTime64(3, 'UTC'), event_id String, symbol LowCardinality(String),
    bid_levels String, ask_levels String, spread Float64, depth_ratio Float64,
    last_update_id UInt64
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time)
ORDER BY (symbol, time, event_id)
"""


class MarketOSPersistence(AITOSModule):
    """Persist Market OS events and live trading-intelligence analytics."""

    LIVE_ANALYTICS_TOPICS = (
        "decision.*",
        "risk.*",
        "trade.*",
        "execution.*",
        "journey.*",
        "intelligence.*",
        "statistics.*",
        "scanner.*",
        "journal.*",
        "market.opportunity_scanned",
    )

    def __init__(
        self,
        event_bus: EventBus,
        repository: MarketDataRepository | None,
        batch_size: int = BATCH_SIZE,
        flush_interval_seconds: float = BATCH_FLUSH_INTERVAL_SECONDS,
        max_pending_rows: int | None = None,
    ) -> None:
        self._event_bus = event_bus
        self._repository = repository
        self._subscriptions: list[Subscription] = []
        self._initialized = False
        self._events_persisted = 0
        self._errors = 0
        self._failed_tables: set[str] = set()
        self._retry_attempts = 0
        self._last_error_type: str | None = None
        self._last_failed_table: str | None = None
        self._last_failed_rows = 0
        self._last_retry_outcome = "none"
        self._last_retry_at: str | None = None
        self._last_successful_flush_at: str | None = None
        self._table_write_samples_ms: dict[str, deque[float]] = defaultdict(
            lambda: deque(maxlen=2048)
        )
        self._last_event_time: str | None = None
        self._batch_size = max(1, batch_size)
        self._max_pending_rows = max(
            1,
            int(max_pending_rows)
            if max_pending_rows is not None
            else self._batch_size * 4,
        )
        self._flush_interval_seconds = max(0.05, flush_interval_seconds)
        self._buffers: dict[str, list[list[Any]]] = {
            "market_orderflow": [],
            "market_liquidity_events": [],
            "market_live_state": [],
            "order_book_events": [],
            "live_analytics_events": [],
            "market_events": [],
        }
        self._inflight_rows: dict[str, int] = {
            table: 0 for table in self._buffers
        }
        # EventBus ACKs only after the corresponding row is durably flushed.
        # Keep one waiter per event ID so Redis redelivery after a failed flush
        # attaches to the existing buffered row instead of duplicating it.
        self._buffer_waiters: dict[str, list[asyncio.Future[None]]] = {
            table: [] for table in self._buffers
        }
        self._buffer_event_ids: dict[str, list[str]] = {
            table: [] for table in self._buffers
        }
        self._buffer_event_waiters: dict[str, dict[str, asyncio.Future[None]]] = {
            table: {} for table in self._buffers
        }
        # Suppress a Redis redelivery that arrives after a successful ClickHouse
        # insert but before its ACK is observed. This bounded cache complements
        # the pending-buffer map; it is process-local, not a crash-safe ledger.
        self._persisted_event_ids: dict[str, set[str]] = {
            table: set() for table in self._buffers
        }
        self._persisted_event_id_order: dict[str, deque[str]] = {
            table: deque() for table in self._buffers
        }
        self._column_names = {
            "market_orderflow": [
                "time",
                "event_id",
                "symbol",
                "trade_count",
                "buy_volume",
                "sell_volume",
                "delta",
                "cvd",
                "buy_ratio",
                "aggression",
                "imbalance",
                "vwap",
                "last_price",
                "direction",
            ],
            "market_liquidity_events": [
                "time",
                "event_id",
                "symbol",
                "kind",
                "side",
                "score",
                "price",
                "details_json",
                "last_update_id",
            ],
            "market_live_state": [
                "time",
                "event_id",
                "symbol",
                "trade_count",
                "order_flow_json",
                "liquidity_events_json",
                "best_bid",
                "best_ask",
                "state_timestamp",
            ],
            "order_book_events": [
                "time",
                "event_id",
                "symbol",
                "bid_levels",
                "ask_levels",
                "spread",
                "depth_ratio",
                "last_update_id",
            ],
            "live_analytics_events": [
                "event_time",
                "ingest_time",
                "event_id",
                "category",
                "exchange",
                "market",
                "symbol",
                "source_module",
                "correlation_id",
                "schema_version",
                "payload_json",
            ],
            "market_events": [
                "event_time",
                "ingest_time",
                "event_id",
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
        }
        self._flush_lock = asyncio.Lock()
        # Serialize writes per table. Buffer mutation stays short under the
        # shared lock, while each table preserves batch order across retries.
        self._table_flush_locks = {
            table: asyncio.Lock() for table in self._buffers
        }
        self._flush_task: asyncio.Task[None] | None = None

    @property
    def module_id(self) -> str:
        return "market-os-persistence"

    @property
    def version(self) -> str:
        return "1.3.1"

    async def initialize(self, config: dict[str, Any]) -> None:
        if self._initialized:
            return
        if self._repository is None:
            logger.warning(
                "Market OS persistence disabled: ClickHouse repository unavailable"
            )
            self._initialized = True
            return

        self._subscriptions.clear()
        try:
            self._subscriptions.append(
                await self._event_bus.subscribe(
                    "market.orderflow.*",
                    self._handle_orderflow,
                    group="market-os-orderflow",
                )
            )
            self._subscriptions.append(
                await self._event_bus.subscribe(
                    "market.liquidity.*",
                    self._handle_liquidity,
                    group="market-os-liquidity",
                )
            )
            self._subscriptions.append(
                await self._event_bus.subscribe(
                    "market.live_state.*",
                    self._handle_live_state,
                    group="market-os-live-state",
                )
            )
            self._subscriptions.append(
                await self._event_bus.subscribe(
                    "market.orderbook.*",
                    self._handle_orderbook,
                    group="clickhouse-orderbook-history-v1",
                    start_id="0",
                )
            )
            # Persist canonical Spot events independently of Futures feature tables.
            # Identity columns prevent BTCUSDT Spot/Futures history collisions.
            self._subscriptions.append(
                await self._event_bus.subscribe(
                    "market.spot.*",
                    self._handle_spot_market_event,
                    group="clickhouse-spot-market-events-v1",
                    start_id="0",
                )
            )
            for topic in self.LIVE_ANALYTICS_TOPICS:
                self._subscriptions.append(
                    await self._event_bus.subscribe(
                        topic,
                        self._handle_live_analytics,
                        group=f"clickhouse-live-analytics-{topic.replace('.', '-')}",
                        live_only=True,
                    )
                )
            self._flush_task = asyncio.create_task(self._flush_loop())
            self._initialized = True
        except Exception:
            for subscription in self._subscriptions:
                subscription.cancel()
            self._subscriptions.clear()
            if self._flush_task is not None:
                self._flush_task.cancel()
                try:
                    await self._flush_task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.exception("Market OS flush task failed during shutdown")
                self._flush_task = None
            self._initialized = False
            raise

        logger.info(
            "Market OS persistence initialized (batch_size=%s, flush_interval=%.2fs, analytics_topics=%s)",
            self._batch_size,
            self._flush_interval_seconds,
            len(self.LIVE_ANALYTICS_TOPICS),
        )

    async def health_check(self) -> HealthStatus:
        if not self._initialized:
            status = ModuleStatus.UNHEALTHY
        elif self._repository is None:
            status = ModuleStatus.DEGRADED
        elif self._flush_task is None or self._flush_task.done():
            status = ModuleStatus.UNHEALTHY
        elif self._failed_tables:
            status = ModuleStatus.DEGRADED
        else:
            status = ModuleStatus.HEALTHY
        return HealthStatus(
            module_id=self.module_id,
            status=status,
            latency_ms=0.0,
            last_event_time=self._last_event_time,
            details={
                "events_persisted": self._events_persisted,
                "errors": self._errors,
                "failed_rows_total": self._errors,
                "failed_tables": sorted(self._failed_tables),
                "pending_rows": sum(
                    len(self._buffers[table]) + self._inflight_rows[table]
                    for table in self._buffers
                ),
                "pending_rows_by_table": {
                    table: len(self._buffers[table]) + self._inflight_rows[table]
                    for table in self._buffers
                },
                "inflight_rows_by_table": dict(self._inflight_rows),
                "max_pending_rows_per_table": self._max_pending_rows,
                "pending_batches": sum(bool(rows) for rows in self._buffers.values()),
                "retry_attempts": self._retry_attempts,
                "last_error_type": self._last_error_type,
                "last_failed_table": self._last_failed_table,
                "last_failed_rows": self._last_failed_rows,
                "last_retry_outcome": self._last_retry_outcome,
                "last_retry_at": self._last_retry_at,
                "last_successful_flush_at": self._last_successful_flush_at,
                "table_write_latency": {
                    table: self._latency_summary(samples)
                    for table, samples in self._table_write_samples_ms.items()
                },
                "analytics_topics": len(self.LIVE_ANALYTICS_TOPICS),
                "flush_task_alive": (
                    self._flush_task is not None and not self._flush_task.done()
                ),
            },
        )

    async def shutdown(self, grace_period_seconds: float = 30.0) -> None:
        try:
            for subscription in self._subscriptions:
                subscription.cancel()
            self._subscriptions.clear()
            if self._flush_task is not None:
                self._flush_task.cancel()
                try:
                    await self._flush_task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.exception("Market OS flush task failed during shutdown")
                self._flush_task = None
            await self._flush_all()
            # If ClickHouse remains unavailable at shutdown, release every
            # blocked consumer explicitly. The rows stay buffered for restart
            # recovery; no handler is allowed to wait forever.
            for table, waiters in self._buffer_waiters.items():
                for waiter in waiters:
                    if not waiter.done():
                        # The Redis consumer remains unacked and will recover
                        # this event after restart; cancel only the in-process
                        # waiter rather than emitting an unobserved exception.
                        waiter.cancel()
        finally:
            self._initialized = False

    async def emit_events(self):
        return
        yield

    async def handle_event(self, event: Event) -> EventResponse | None:
        return None

    async def _handle_orderflow(self, event: Event) -> EventResponse | None:
        p = event.payload
        row = [
            _parse_timestamp(event.created_at),
            event.event_id,
            _symbol_from_topic(event.topic),
            int(p.get("trade_count", 0)),
            float(p.get("buy_volume", 0.0)),
            float(p.get("sell_volume", 0.0)),
            float(p.get("delta", 0.0)),
            float(p.get("cvd", 0.0)),
            float(p.get("buy_ratio", 0.0)),
            float(p.get("aggression", 0.0)),
            float(p.get("imbalance", 0.0)),
            float(p.get("vwap", 0.0)),
            float(p.get("last_price", 0.0)),
            str(p.get("direction", "")),
        ]
        await self._enqueue("market_orderflow", row, event)
        return None

    async def _handle_liquidity(self, event: Event) -> EventResponse | None:
        p = event.payload
        row = [
            _parse_timestamp(event.created_at),
            event.event_id,
            _symbol_from_topic(event.topic),
            str(p.get("kind", "")),
            str(p.get("side", "")),
            float(p.get("score", 0.0)),
            float(p.get("price", 0.0)),
            json.dumps(p.get("details", {}), sort_keys=True, default=str),
            int(p.get("last_update_id", 0)),
        ]
        await self._enqueue("market_liquidity_events", row, event)
        return None

    async def _handle_live_state(self, event: Event) -> EventResponse | None:
        p = event.payload
        row = [
            _parse_timestamp(event.created_at),
            event.event_id,
            _symbol_from_topic(event.topic),
            int(p.get("trade_count", 0)),
            json.dumps(p.get("order_flow"), sort_keys=True, default=str),
            json.dumps(p.get("liquidity_events", []), sort_keys=True, default=str),
            _optional_float(p.get("best_bid")),
            _optional_float(p.get("best_ask")),
            _parse_timestamp(p.get("timestamp")),
        ]
        await self._enqueue("market_live_state", row, event)
        return None

    async def _handle_orderbook(self, event: Event) -> EventResponse | None:
        p = event.payload
        row = [
            _parse_timestamp(event.created_at),
            event.event_id,
            _symbol_from_topic(event.topic),
            json.dumps(p.get("bids", []), sort_keys=True, default=str),
            json.dumps(p.get("asks", []), sort_keys=True, default=str),
            float(p.get("spread", 0.0)),
            float(p.get("depth_ratio", 0.0)),
            int(p.get("last_update_id", 0)),
        ]
        await self._enqueue("order_book_events", row, event)
        return None

    async def _handle_spot_market_event(self, event: Event) -> EventResponse | None:
        """Batch-persist canonical Spot events with durable market identity."""
        p = event.payload
        event_time = _parse_timestamp(p.get("event_time") or p.get("source_ts"))
        ingest_time = _parse_timestamp(p.get("ingest_time") or p.get("received_ts"))
        if event_time is None or ingest_time is None:
            raise ValueError("canonical Spot event is missing source/ingest timestamps")
        symbol = str(p.get("symbol") or _symbol_from_topic(event.topic)).upper()
        market_type = str(p.get("market_type") or p.get("market") or "spot").lower()
        if market_type != "spot":
            raise ValueError("market.spot channel carried a non-Spot event")
        instrument_id = str(p.get("instrument_id") or f"binance:spot:{symbol}")
        if not instrument_id:
            raise ValueError("canonical Spot event requires instrument identity")
        row = [
            event_time,
            ingest_time,
            str(p.get("event_id") or event.event_id),
            str(p.get("exchange") or "unknown"),
            str(p.get("market") or "spot"),
            str(p.get("venue") or p.get("exchange") or "unknown"),
            market_type,
            instrument_id,
            symbol,
            str(p.get("event_type") or "unknown"),
            str(p.get("source") or "unknown"),
            int(p["sequence"]) if p.get("sequence") is not None else None,
            int(p.get("schema_version", 1)),
            str(p.get("correlation_id") or event.correlation_id or event.event_id),
            str(p.get("trace_id") or event.event_id),
            json.dumps(p.get("payload") or {}, sort_keys=True, default=str),
        ]
        await self._enqueue("market_events", row, event)
        return None

    async def _handle_live_analytics(self, event: Event) -> EventResponse | None:
        """Persist live analytics without replaying stale events."""
        symbol = str(event.payload.get("symbol") or _symbol_from_topic(event.topic))
        category = _analytics_category(event.topic)
        event_time = _parse_timestamp(event.created_at)
        row = [
            event_time,
            datetime.now(timezone.utc),
            event.event_id,
            category,
            str(event.payload.get("exchange", "unknown")),
            str(event.payload.get("market", "unknown")),
            symbol,
            event.source_module or "unknown",
            event.correlation_id or event.event_id,
            str(event.payload.get("schema_version", event.schema_version or "1.0")),
            json.dumps(event.payload, sort_keys=True, default=str),
        ]
        await self._enqueue("live_analytics_events", row, event)
        return None

    async def _enqueue(self, table: str, row: list[Any], event: Event) -> None:
        if self._repository is None:
            return
        async with self._flush_lock:
            if event.event_id in self._persisted_event_ids[table]:
                return
            waiter = self._buffer_event_waiters[table].get(event.event_id)
            if waiter is None:
                if (
                    len(self._buffers[table]) + self._inflight_rows[table]
                    >= self._max_pending_rows
                ):
                    # Fail the handler so Redis retains/retries the event. Do
                    # not grow an unbounded in-memory queue during DB outages.
                    raise RuntimeError(
                        f"Market OS pending buffer is full for {table} "
                        f"({self._max_pending_rows} rows)"
                    )
                waiter = asyncio.get_running_loop().create_future()
                self._buffers[table].append(row)
                self._buffer_waiters[table].append(waiter)
                self._buffer_event_ids[table].append(event.event_id)
                self._buffer_event_waiters[table][event.event_id] = waiter
            # A retry for an event already buffered reuses its original row
            # and completion future. It must not append a duplicate projection.
            flush_now = len(self._buffers[table]) >= self._batch_size
        if flush_now:
            await self._flush_table(table, event)
        # The Redis consumer handler remains pending until ClickHouse confirms
        # the insert. A periodic flush handles batches below the size threshold.
        await asyncio.shield(waiter)

    async def _flush_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self._flush_interval_seconds)
                await self._flush_all()
        except asyncio.CancelledError:
            raise

    async def _flush_all(self) -> None:
        for table in tuple(self._buffers):
            await self._flush_table(table, None)

    async def _flush_table(self, table: str, event: Event | None) -> None:
        if self._repository is None:
            return
        async with self._table_flush_locks[table]:
            await self._flush_table_serialized(table, event)

    async def _flush_table_serialized(
        self, table: str, event: Event | None
    ) -> None:
        if self._repository is None:
            return
        async with self._flush_lock:
            rows = self._buffers[table]
            if not rows:
                return
            waiters = self._buffer_waiters[table]
            event_ids = self._buffer_event_ids[table]
            self._buffers[table] = []
            self._buffer_waiters[table] = []
            self._buffer_event_ids[table] = []
            self._inflight_rows[table] += len(rows)
        write_started = time.perf_counter()
        try:
            repository_insert = getattr(self._repository, "_insert_rows", None)
            if callable(repository_insert):
                await repository_insert(table, rows, self._column_names[table])
            else:
                await self._repository._client.insert(
                    table, rows, column_names=self._column_names[table]
                )
            self._table_write_samples_ms[table].append(
                (time.perf_counter() - write_started) * 1000.0
            )
            self._events_persisted += len(rows)
            self._last_event_time = datetime.now(timezone.utc).isoformat()
            self._last_successful_flush_at = self._last_event_time
            if table in self._failed_tables:
                self._failed_tables.discard(table)
                self._last_retry_outcome = "recovered"
            else:
                self._last_retry_outcome = "persisted"
            async with self._flush_lock:
                self._inflight_rows[table] -= len(rows)
                for event_id, waiter in zip(event_ids, waiters):
                    if self._buffer_event_waiters[table].get(event_id) is waiter:
                        self._buffer_event_waiters[table].pop(event_id, None)
                    if event_id not in self._persisted_event_ids[table]:
                        self._persisted_event_ids[table].add(event_id)
                        order = self._persisted_event_id_order[table]
                        order.append(event_id)
                        while len(order) > RECENT_EVENT_ID_CACHE_SIZE:
                            expired = order.popleft()
                            self._persisted_event_ids[table].discard(expired)
                    if not waiter.done():
                        waiter.set_result(None)
        except asyncio.CancelledError:
            # Cancellation can arrive during shutdown or task supervision.
            # The insert outcome may be unknown, so preserve the exact batch
            # and its waiters for retry instead of silently dropping it.
            async with self._flush_lock:
                self._inflight_rows[table] -= len(rows)
                self._buffers[table][0:0] = rows
                self._buffer_waiters[table][0:0] = waiters
                self._buffer_event_ids[table][0:0] = event_ids
            raise
        except Exception as exc:
            self._table_write_samples_ms[table].append(
                (time.perf_counter() - write_started) * 1000.0
            )
            self._errors += len(rows)
            self._retry_attempts += 1
            self._failed_tables.add(table)
            self._last_error_type = type(exc).__name__
            self._last_failed_table = table
            self._last_failed_rows = len(rows)
            self._last_retry_outcome = "requeued"
            self._last_retry_at = datetime.now(timezone.utc).isoformat()
            async with self._flush_lock:
                self._inflight_rows[table] -= len(rows)
                self._buffers[table][0:0] = rows
                self._buffer_waiters[table][0:0] = waiters
                self._buffer_event_ids[table][0:0] = event_ids
            logger.exception(
                "failed to persist Market OS batch",
                extra={
                    "aitos_extra": {
                        "table": table,
                        "operation": "clickhouse_insert",
                        "rows": len(rows),
                        "error_type": type(exc).__name__,
                        "retry_outcome": self._last_retry_outcome,
                        "event_id": getattr(event, "event_id", None),
                    }
                },
            )
            if event is not None:
                raise

    @staticmethod
    def _latency_summary(samples: deque[float]) -> dict[str, float | int | None]:
        if not samples:
            return {
                "count": 0,
                "p50_ms": None,
                "p95_ms": None,
                "p99_ms": None,
                "max_ms": None,
            }
        ordered = sorted(samples)

        def percentile(fraction: float) -> float:
            index = max(
                0, min(len(ordered) - 1, int((len(ordered) - 1) * fraction + 0.5))
            )
            return round(ordered[index], 3)

        return {
            "count": len(ordered),
            "p50_ms": percentile(0.50),
            "p95_ms": percentile(0.95),
            "p99_ms": percentile(0.99),
            "max_ms": round(ordered[-1], 3),
        }

    def _record_success(self, event: Event) -> None:
        self._last_event_time = datetime.now(timezone.utc).isoformat()


def _analytics_category(topic: str) -> str:
    parts = topic.split(".")
    return ".".join(parts[:2]) if len(parts) >= 2 else topic


def _symbol_from_topic(topic: str) -> str:
    return topic.rsplit(".", 1)[-1]


def _optional_float(value: Any) -> float | None:
    return None if value is None else float(value)


def _parse_timestamp(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
