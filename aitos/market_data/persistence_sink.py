"""Durable historical market-data persistence isolated from live socket ingestion."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import os
import time
from collections import defaultdict, deque
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any

from aitos.data.repository import MarketDataRepository
from aitos.eventbus.redis_bus import EventBus, Subscription
from aitos.models.market import OrderBookSnapshot, TradeTick

from .bus import MarketDataBus
from .channels import GROUP_PERSISTENCE
from .contracts import MarketEvent, MarketEventType


class CanonicalMarketDataPersistenceSink:
    """Bounded durable writer whose Redis ACK follows the ClickHouse commit.

    Redis Streams decouple exchange socket ingestion from historical storage.
    The persistence consumer deliberately waits for the durable batch result
    before acknowledging its source entry, preserving replay on queue or store
    failures. Only configured event types and symbols enter this boundary.
    """

    def __init__(
        self,
        event_bus: EventBus,
        repository: MarketDataRepository | None,
        *,
        historical_book_symbols: tuple[str, ...] = ("BTCUSDT", "LTCUSDT"),
        historical_trade_symbols: tuple[str, ...] = ("BTCUSDT", "LTCUSDT"),
        book_interval_seconds: float = 1.0,
        historical_orderbook_levels: int = 100,
        queue_capacity: int = 10_000,
        workers: int = 1,
        batch_size: int = 100,
        batch_wait_seconds: float = 0.05,
        consumer_max_in_flight: int = 8,
        persist_event_types: tuple[MarketEventType, ...] = (
            MarketEventType.TRADE,
            MarketEventType.BOOK_DELTA,
            MarketEventType.BOOK_SNAPSHOT,
            MarketEventType.TICKER,
            MarketEventType.KLINE,
        ),
        market_types: tuple[str, ...] | None = None,
        canonical_only: bool = False,
        shutdown_flush_seconds: float = 10.0,
    ) -> None:
        self._bus = MarketDataBus(event_bus)
        self._repository = repository
        self._historical_books = {s.upper() for s in historical_book_symbols}
        self._historical_trades = {s.upper() for s in historical_trade_symbols}
        self._book_interval = max(0.1, book_interval_seconds)
        self._historical_orderbook_levels = max(
            1, min(1000, historical_orderbook_levels)
        )
        self._queue: asyncio.Queue[tuple[MarketEvent, asyncio.Future[None]]] = (
            asyncio.Queue(maxsize=queue_capacity)
        )
        self._queue_enqueued_at: dict[int, float] = {}
        self._queue_wait_samples_ms: deque[float] = deque(maxlen=2048)
        self._batch_fill_wait_samples_ms: deque[float] = deque(maxlen=2048)
        self._batch_write_samples_ms: deque[float] = deque(maxlen=2048)
        self._durable_completion_samples_ms: deque[float] = deque(maxlen=2048)
        self._failed_completion_samples_ms: deque[float] = deque(maxlen=2048)
        self._batch_size_samples: deque[int] = deque(maxlen=2048)
        self._table_write_samples_ms: dict[str, deque[float]] = defaultdict(
            lambda: deque(maxlen=2048)
        )
        self._workers_count = max(1, workers)
        self._consumer_max_in_flight = max(1, consumer_max_in_flight)
        self._batch_size = max(1, batch_size)
        self._batch_wait = max(0.0, batch_wait_seconds)
        self._persist_event_types = set(persist_event_types)
        self._market_types = (
            tuple(item.lower() for item in market_types)
            if market_types is not None
            else None
        )
        self._canonical_only = canonical_only
        self._shutdown_flush_seconds = max(0.0, shutdown_flush_seconds)
        self._shutdown_dropped = 0
        self._subscriptions: list[Subscription] = []
        self._workers: list[asyncio.Task] = []
        self._last_book_persist: dict[str, datetime] = {}
        self._pending_book_persist: dict[str, str] = {}
        self._processed = 0
        self._errors = 0
        self._rejected = 0
        self._filtered = 0
        self._batches = 0
        self._versioned_events = 0
        self._initialized = False
        self._server_latency_snapshot: dict[str, Any] = {}
        self._server_latency_snapshot_at = 0.0
        self._server_latency_task: asyncio.Task | None = None

    async def initialize(self) -> None:
        if self._initialized or self._repository is None:
            self._initialized = True
            return
        self._subscriptions = []
        for event_type in sorted(
            self._persist_event_types, key=lambda item: item.value
        ):
            market_types = self._market_types or (None,)
            for market_type in market_types:
                self._subscriptions.append(
                    await self._bus.subscribe(
                        event_type,
                        self._persist_before_ack,
                        group=GROUP_PERSISTENCE,
                        live_only=False,
                        market_type=market_type,
                        max_in_flight=self._consumer_max_in_flight,
                        # Durable ACK-after-persistence work must not be
                        # starved by optional shadow/analytics consumers.
                        concurrency_class="critical",
                    )
                )
        self._workers = [
            asyncio.create_task(self._worker(i), name=f"market-data-persistence-{i}")
            for i in range(self._workers_count)
        ]
        if self._server_latency_diagnostics_enabled():
            self._server_latency_task = asyncio.create_task(
                self._server_latency_diagnostics_loop(),
                name="clickhouse-server-latency-diagnostics",
            )
        self._initialized = True

    async def shutdown(self) -> None:
        if self._server_latency_task is not None:
            self._server_latency_task.cancel()
            await asyncio.gather(self._server_latency_task, return_exceptions=True)
            self._server_latency_task = None
        for subscription in self._subscriptions:
            subscription.cancel()
        if self._subscriptions:
            await asyncio.gather(
                *(self._wait(s) for s in self._subscriptions), return_exceptions=True
            )
        self._subscriptions.clear()
        if self._workers:
            try:
                await asyncio.wait_for(
                    self._queue.join(), timeout=self._shutdown_flush_seconds
                )
            except asyncio.TimeoutError:
                # A bounded shutdown is more important than hanging service teardown.
                pass
        for worker in self._workers:
            worker.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()
        while True:
            try:
                item = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                if isinstance(item, tuple) and len(item) == 2:
                    event, completion = item
                    self._queue_enqueued_at.pop(id(completion), None)
                    self._finalize_book_snapshot(event, persisted=False)
                    if not completion.done():
                        completion.cancel()
                self._shutdown_dropped += 1
                self._queue.task_done()
        self._initialized = False

    async def _wait(self, subscription: Subscription) -> None:
        try:
            await subscription._task
        except asyncio.CancelledError:
            pass

    async def _persist_before_ack(self, event: MarketEvent) -> None:
        """Return to Redis only after the event has reached durable storage."""
        completion = await self._enqueue(event)
        if completion is not None:
            from aitos.eventbus.consumer_concurrency import record_persistence_wait

            wait_started = time.perf_counter()
            try:
                await completion
            finally:
                record_persistence_wait(time.perf_counter() - wait_started)

    async def _enqueue(self, event: MarketEvent) -> asyncio.Future[None] | None:
        """Admit a historical event and expose its durable-write completion."""
        if self._repository is None:
            return
        if event.event_type not in self._persist_event_types:
            self._filtered += 1
            return
        if event.event_type is MarketEventType.TRADE:
            if event.symbol.upper() not in self._historical_trades:
                self._filtered += 1
                return
        elif event.event_type is MarketEventType.BOOK_DELTA:
            if event.symbol.upper() not in self._historical_books:
                self._filtered += 1
                return
        elif event.event_type in {MarketEventType.TICKER, MarketEventType.KLINE}:
            if event.symbol.upper() not in self._historical_trades:
                self._filtered += 1
                return
        elif event.event_type is MarketEventType.BOOK_SNAPSHOT:
            if event.symbol.upper() not in self._historical_books:
                self._filtered += 1
                return
            now = datetime.now(timezone.utc)
            previous = self._last_book_persist.get(event.symbol)
            pending_event_id = self._pending_book_persist.get(event.symbol)
            if (
                previous is not None
                and (now - previous).total_seconds() < self._book_interval
            ) or pending_event_id is not None:
                self._filtered += 1
                return
        else:
            self._filtered += 1
            return
        completion: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        try:
            self._queue.put_nowait((event, completion))
            self._queue_enqueued_at[id(completion)] = asyncio.get_running_loop().time()
            if event.event_type is MarketEventType.BOOK_SNAPSHOT:
                # Throttle competing snapshots while this one is in flight,
                # but mark it persisted only after the durable batch succeeds.
                self._pending_book_persist[event.symbol] = event.event_id
        except asyncio.QueueFull:
            # Fail the Redis handler so the source entry is retried/DLQ'd, never ACKed.
            self._rejected += 1
            try:
                from aitos.forensics.data_flow_hooks import record_drop
                from aitos.forensics.data_flow_schema import (
                    DataIssueClass,
                    PipelineStage,
                )

                record_drop(
                    PipelineStage.PERSISTENCE.value,
                    symbol=event.symbol,
                    issue=DataIssueClass.DROPPED_BACKPRESSURE.value,
                )
            except Exception:
                pass
            raise RuntimeError("canonical market-data persistence queue is full")
        try:
            from aitos.forensics.data_flow_hooks import (
                note_trace,
                record_input,
                set_queue,
            )
            from aitos.forensics.data_flow_schema import PipelineStage

            record_input(
                PipelineStage.PERSISTENCE.value,
                symbol=event.symbol,
                source_age_ms=event.source_age_seconds * 1000.0,
            )
            note_trace(
                trace_id=event.trace_id,
                stage=PipelineStage.PERSISTENCE.value,
                symbol=event.symbol,
                event_id=event.event_id,
                extra={"phase": "queued"},
            )
            set_queue(
                PipelineStage.PERSISTENCE.value,
                depth=self._pending_queue_depth(),
                symbol=event.symbol,
            )
        except Exception:
            # Telemetry must never interfere with the durable persistence path.
            pass
        return completion

    def _finalize_book_snapshot(self, event: MarketEvent, *, persisted: bool) -> None:
        if event.event_type is not MarketEventType.BOOK_SNAPSHOT:
            return
        if self._pending_book_persist.get(event.symbol) == event.event_id:
            self._pending_book_persist.pop(event.symbol, None)
        if persisted:
            self._last_book_persist[event.symbol] = datetime.now(timezone.utc)

    def _pending_queue_depth(self) -> int:
        return self._queue.qsize()

    async def _worker(self, worker_id: int) -> None:
        while True:
            event, completion = await self._queue.get()
            loop = asyncio.get_running_loop()
            first_dequeued_at = loop.time()
            first_queued_at = self._queue_enqueued_at.pop(
                id(completion), first_dequeued_at
            )
            queued_at_values = [first_queued_at]
            self._queue_wait_samples_ms.append(
                max(0.0, first_dequeued_at - first_queued_at) * 1000.0
            )
            batch = [event]
            completions = [completion]
            try:
                deadline = first_dequeued_at + self._batch_wait
                while len(batch) < self._batch_size:
                    timeout = max(0.0, deadline - loop.time())
                    if timeout == 0:
                        break
                    try:
                        next_event, next_completion = await asyncio.wait_for(
                            self._queue.get(), timeout
                        )
                        next_dequeued_at = loop.time()
                        next_queued_at = self._queue_enqueued_at.pop(
                            id(next_completion), next_dequeued_at
                        )
                        self._queue_wait_samples_ms.append(
                            max(0.0, next_dequeued_at - next_queued_at) * 1000.0
                        )
                        queued_at_values.append(next_queued_at)
                        batch.append(next_event)
                        completions.append(next_completion)
                    except asyncio.TimeoutError:
                        break
                write_started_at = loop.time()
                self._batch_fill_wait_samples_ms.append(
                    max(0.0, write_started_at - first_dequeued_at) * 1000.0
                )
                self._batch_size_samples.append(len(batch))
                write_started = time.perf_counter()
                try:
                    await self._persist_batch(batch)
                except asyncio.CancelledError:
                    failure = RuntimeError(
                        "persistence worker cancelled before durable completion"
                    )
                    for cancelled_event in batch:
                        self._finalize_book_snapshot(cancelled_event, persisted=False)
                    for future in completions:
                        if not future.done():
                            future.set_exception(failure)
                    raise
                except Exception as exc:
                    self._batch_write_samples_ms.append(
                        (time.perf_counter() - write_started) * 1000.0
                    )
                    self._errors += len(batch)
                    completed_at = loop.time()
                    for queued_at in queued_at_values:
                        self._failed_completion_samples_ms.append(
                            max(0.0, completed_at - queued_at) * 1000.0
                        )
                    for failed_event in batch:
                        self._finalize_book_snapshot(failed_event, persisted=False)
                    for future in completions:
                        if not future.done():
                            future.set_exception(exc)
                    try:
                        from aitos.forensics.data_flow_hooks import record_error
                        from aitos.forensics.data_flow_schema import PipelineStage

                        for event in batch:
                            record_error(
                                PipelineStage.PERSISTENCE.value,
                                symbol=event.symbol,
                                issue="processing_error",
                            )
                    except Exception:
                        pass
                else:
                    self._batch_write_samples_ms.append(
                        (time.perf_counter() - write_started) * 1000.0
                    )
                    completed_at = loop.time()
                    for queued_at in queued_at_values:
                        self._durable_completion_samples_ms.append(
                            max(0.0, completed_at - queued_at) * 1000.0
                        )
                    self._processed += len(batch)
                    self._batches += 1
                    for persisted_event in batch:
                        self._finalize_book_snapshot(persisted_event, persisted=True)
                    for future in completions:
                        if not future.done():
                            future.set_result(None)
            except asyncio.CancelledError:
                # Cancellation can arrive during batch coalescing as well as
                # during the durable write. Every dequeued event must receive
                # a terminal completion so Redis handlers cannot wait forever.
                failure = RuntimeError(
                    "persistence worker cancelled before durable completion"
                )
                for cancelled_event in batch:
                    self._finalize_book_snapshot(cancelled_event, persisted=False)
                for future in completions:
                    if not future.done():
                        future.set_exception(failure)
                raise
            finally:
                for _ in batch:
                    self._queue.task_done()

    @staticmethod
    def _batch_idempotency_key(table: str, events: list[MarketEvent]) -> str:
        """Stable token for retrying the exact same logical table batch."""
        event_ids = sorted({str(event.event_id) for event in events})
        material = "\n".join(event_ids).encode("utf-8")
        digest = hashlib.sha256(material).hexdigest()
        return f"aitos:{table}:{digest}"

    async def _record_table_write(
        self, table: str, writer, payload, *, idempotency_key: str | None = None
    ) -> None:
        started = time.perf_counter()
        try:
            # Keep lightweight repository doubles and legacy adapters
            # compatible; the production repository accepts the stable key.
            writer_identity = getattr(writer, "__func__", writer)
            parameters = self._WRITER_PARAM_CACHE.get(id(writer_identity))
            if parameters is None:
                parameters = frozenset(inspect.signature(writer).parameters)
                self._WRITER_PARAM_CACHE[id(writer_identity)] = parameters
            if idempotency_key and "idempotency_key" in parameters:
                await writer(payload, idempotency_key=idempotency_key)
            else:
                await writer(payload)
        finally:
            self._table_write_samples_ms[table].append(
                (time.perf_counter() - started) * 1000.0
            )

    async def _persist_batch(self, events: list[MarketEvent]) -> None:
        if self._repository is None or not events:
            return
        batch_started = time.perf_counter()
        grouped: dict[MarketEventType, list[MarketEvent]] = defaultdict(list)
        for event in events:
            grouped[event.event_type].append(event)

        versioned_batch_writer = getattr(
            self._repository, "save_market_events_versioned", None
        )
        versioned_writer = getattr(
            self._repository, "save_market_event_versioned", None
        )
        writes = []
        expected_versioned = False
        if versioned_batch_writer is not None:
            writes.append(
                self._record_table_write(
                    "market_event_versions",
                    versioned_batch_writer,
                    events,
                    idempotency_key=self._batch_idempotency_key(
                        "market_event_versions", events
                    ),
                )
            )
            expected_versioned = True
        elif versioned_writer is not None and len(events) == 1:
            # Compatibility is safe only for a singleton. Falling back to one
            # INSERT per event inside a multi-event batch recreates the
            # ClickHouse N+1 write amplification seen in staging.
            writes.append(
                self._record_table_write(
                    "market_event_versions", versioned_writer, events[0]
                )
            )
            expected_versioned = True
        elif self._canonical_only or versioned_writer is not None:
            raise RuntimeError(
                "versioned market-event persistence requires the bulk "
                "save_market_events_versioned(events) writer for batches"
            )

        if self._canonical_only:
            trades = []
            deltas = []
            books = []
        else:
            trades = grouped.get(MarketEventType.TRADE, [])
        if trades:
            writes.append(
                self._record_table_write(
                    "trade_ticks",
                    self._repository.save_trade_ticks,
                    [TradeTick.from_dict(dict(event.payload)) for event in trades],
                    idempotency_key=self._batch_idempotency_key("trade_ticks", trades),
                )
            )

        if not self._canonical_only:
            deltas = grouped.get(MarketEventType.BOOK_DELTA, [])
        if deltas:
            writes.append(
                self._record_table_write(
                    "depth_events",
                    self._repository.save_depth_events,
                    [
                        {
                            "symbol": event.symbol,
                            "event_time": event.event_time,
                            "payload": dict(event.payload),
                        }
                        for event in deltas
                    ],
                    idempotency_key=self._batch_idempotency_key("depth_events", deltas),
                )
            )

        if not self._canonical_only:
            books = grouped.get(MarketEventType.BOOK_SNAPSHOT, [])
        if books:
            snapshots: list[OrderBookSnapshot] = []
            for event in books:
                payload: dict[str, Any] = dict(event.payload)
                payload["symbol"] = event.symbol
                payload["timestamp"] = event.event_time.isoformat()
                snapshot = OrderBookSnapshot.from_dict(payload)
                snapshots.append(
                    replace(
                        snapshot,
                        bids=snapshot.bids[: self._historical_orderbook_levels],
                        asks=snapshot.asks[: self._historical_orderbook_levels],
                    )
                )
            writes.append(
                self._record_table_write(
                    "order_book_snapshots",
                    self._repository.save_order_book_snapshots,
                    snapshots,
                    idempotency_key=self._batch_idempotency_key(
                        "order_book_snapshots", books
                    ),
                )
            )

        if writes:
            # Independent tables have independent insert locks; serialize only
            # per table, not the whole batch. Every write must finish before
            # the completion futures are resolved (ACK after durability).
            results = await asyncio.gather(*writes, return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    raise result
        if expected_versioned:
            self._versioned_events += len(events)

        try:
            from aitos.forensics.data_flow_hooks import (
                note_trace,
                record_output,
                set_queue,
            )
            from aitos.forensics.data_flow_schema import PipelineStage

            # Stage latency measures the actual durable batch write, not the
            # age of an event replayed from a Redis backlog (which could be
            # hours old and previously inflated p95 to ~68,000,000 ms).
            write_latency_ms = max(0.0, (time.perf_counter() - batch_started) * 1000.0)
            for event in events:
                event_age_ms = max(
                    0.0,
                    (datetime.now(timezone.utc) - event.ingest_time).total_seconds()
                    * 1000.0,
                )
                record_output(
                    PipelineStage.PERSISTENCE.value,
                    symbol=event.symbol,
                    latency_ms=write_latency_ms,
                )
                note_trace(
                    trace_id=event.trace_id,
                    stage=PipelineStage.PERSISTENCE.value,
                    symbol=event.symbol,
                    event_id=event.event_id,
                    latency_ms=event_age_ms,
                    extra={"phase": "persisted", "event_type": event.event_type.value},
                )
            # Queue depth is a batch-level gauge; recording it once avoids a
            # registry lock per persisted event.
            set_queue(
                PipelineStage.PERSISTENCE.value,
                depth=self._pending_queue_depth(),
            )
        except Exception:
            # Observability must not turn successful persistence into a failure.
            pass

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

    _WRITER_PARAM_CACHE: dict[int, frozenset[str]] = {}

    def _server_latency_diagnostics_enabled(self) -> bool:
        return os.getenv(
            "AITOS_CLICKHOUSE_SERVER_LATENCY_DIAGNOSTICS", ""
        ).strip().lower() in {"1", "true", "yes", "on"}

    @staticmethod
    def _positive_env_float(name: str, default: float) -> float:
        try:
            value = float(os.getenv(name, str(default)))
        except ValueError:
            return default
        return value if value > 0 and value < float("inf") else default

    async def _server_latency_diagnostics_loop(self) -> None:
        initial_delay = self._positive_env_float(
            "AITOS_CLICKHOUSE_SERVER_LATENCY_DIAGNOSTICS_INITIAL_DELAY_SECONDS", 5.0
        )
        interval = self._positive_env_float(
            "AITOS_CLICKHOUSE_SERVER_LATENCY_DIAGNOSTICS_INTERVAL_SECONDS", 60.0
        )
        await asyncio.sleep(initial_delay)
        while True:
            await self.refresh_server_latency_snapshot(force=True)
            await asyncio.sleep(interval)

    async def refresh_server_latency_snapshot(self, *, force: bool = False) -> None:
        """Refresh ClickHouse query-log joins periodically, never in the write path."""
        if (
            not self._server_latency_diagnostics_enabled()
            or self._repository is None
            or not callable(
                getattr(self._repository, "insert_server_latency_snapshot", None)
            )
        ):
            return
        interval = self._positive_env_float(
            "AITOS_CLICKHOUSE_SERVER_LATENCY_DIAGNOSTICS_INTERVAL_SECONDS", 60.0
        )
        now = time.monotonic()
        if not force and now - self._server_latency_snapshot_at < interval:
            return
        timeout = self._positive_env_float(
            "AITOS_CLICKHOUSE_SERVER_LATENCY_DIAGNOSTICS_TIMEOUT_SECONDS", 5.0
        )
        try:
            snapshot = await asyncio.wait_for(
                self._repository.insert_server_latency_snapshot(), timeout=timeout
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._server_latency_snapshot = {
                "_diagnostics": {
                    "status": "unavailable",
                    "error": f"{type(exc).__name__}: {str(exc)[:300]}",
                }
            }
        else:
            self._server_latency_snapshot = snapshot
        self._server_latency_snapshot_at = time.monotonic()

    def snapshot(self) -> dict[str, object]:
        return {
            "initialized": self._initialized,
            "queue_depth": self._pending_queue_depth(),
            "queue_capacity": self._queue.maxsize,
            "total_queue_capacity": self._queue.maxsize,
            "queue_wait": self._latency_summary(self._queue_wait_samples_ms),
            "batch_fill_wait": self._latency_summary(self._batch_fill_wait_samples_ms),
            "batch_write": self._latency_summary(self._batch_write_samples_ms),
            "durable_completion": self._latency_summary(
                self._durable_completion_samples_ms
            ),
            "failed_completion": self._latency_summary(
                self._failed_completion_samples_ms
            ),
            "batch_size_observed": {
                "count": len(self._batch_size_samples),
                "min": (
                    min(self._batch_size_samples) if self._batch_size_samples else None
                ),
                "max": (
                    max(self._batch_size_samples) if self._batch_size_samples else None
                ),
            },
            "table_write_latency": {
                table: self._latency_summary(samples)
                for table, samples in self._table_write_samples_ms.items()
            },
            "repository_insert_round_trip": (
                self._repository.insert_latency_snapshot()
                if callable(getattr(self._repository, "insert_latency_snapshot", None))
                else {}
            ),
            "server_latency_diagnostics_enabled": (
                self._server_latency_diagnostics_enabled()
            ),
            "server_latency_snapshot_age_seconds": (
                round(time.monotonic() - self._server_latency_snapshot_at, 3)
                if self._server_latency_snapshot_at
                else None
            ),
            "server_latency_snapshot": self._server_latency_snapshot,
            "processed": self._processed,
            "errors": self._errors,
            "rejected": self._rejected,
            "filtered": self._filtered,
            "workers": len(self._workers),
            "batch_size": self._batch_size,
            "batch_wait_seconds": self._batch_wait,
            "consumer_max_in_flight": self._consumer_max_in_flight,
            "batches": self._batches,
            "versioned_events": self._versioned_events,
            "persist_event_types": sorted(
                item.value for item in self._persist_event_types
            ),
            "market_types": list(self._market_types or ()),
            "canonical_only": self._canonical_only,
            "shutdown_flush_seconds": self._shutdown_flush_seconds,
            "shutdown_dropped": self._shutdown_dropped,
            "historical_book_symbols": sorted(self._historical_books),
            "historical_orderbook_levels": self._historical_orderbook_levels,
            "historical_trade_symbols": sorted(self._historical_trades),
            "backpressure_policy": "single_bounded_durable_queue_drop_history_never_block_live",
        }
