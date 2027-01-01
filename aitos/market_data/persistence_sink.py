"""Durable historical market-data persistence isolated from live socket ingestion."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import os
import socket
import time
import uuid
from collections import defaultdict, deque
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any

from aitos.data.repository import MarketDataRepository
from aitos.eventbus.redis_bus import EventBus, Subscription
from aitos.models.market import OrderBookSnapshot, TradeTick

from .bus import (
    MarketDataBus,
    market_event_from_wire,
    market_event_to_wire,
)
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
        self._durable_inbox_repository = None
        self._owns_durable_inbox_repository = False
        self._inbox_lease_owner = (
            f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex}"
        )
        self._durable_inbox_required = os.getenv(
            "AITOS_DURABLE_MARKET_INBOX_REQUIRED", "false"
        ).strip().lower() in {"1", "true", "yes", "on"}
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
        self._inbox_register_samples_ms: deque[float] = deque(maxlen=2048)
        self._inbox_batch_freeze_samples_ms: deque[float] = deque(maxlen=2048)
        self._inbox_freeze_claim_samples_ms: deque[float] = deque(maxlen=2048)
        self._inbox_claim_samples_ms: deque[float] = deque(maxlen=2048)
        self._projection_samples_ms: deque[float] = deque(maxlen=2048)
        self._inbox_complete_samples_ms: deque[float] = deque(maxlen=2048)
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
        self._worker_states: dict[int, dict[str, Any]] = {}
        self._durable_inbox_recovery_task: asyncio.Task | None = None
        self._durable_inbox_cleanup_task: asyncio.Task | None = None
        self._durable_inbox_cleanup_runs = 0
        self._durable_inbox_cleanup_batches = 0
        self._durable_inbox_cleanup_rows = 0
        self._durable_inbox_cleanup_errors = 0
        self._durable_inbox_cleanup_last_error: str | None = None
        self._durable_inbox_cleanup_last_success: float | None = None
        self._durable_inbox_cleanup_last_duration_ms: float | None = None
        self._durable_inbox_recovery_batches = 0
        self._durable_inbox_recovery_events = 0
        self._durable_inbox_recovery_errors = 0
        self._durable_inbox_recovery_last_error: str | None = None
        self._durable_inbox_recovery_last_success: float | None = None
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
        if self._initialized:
            return
        if self._repository is None:
            if self._durable_inbox_required:
                raise RuntimeError(
                    "durable market inbox is required but ClickHouse repository is unavailable"
                )
            self._initialized = True
            return
        postgres_dsn = os.getenv("AITOS_POSTGRES_OMS_DSN", "").strip()
        if postgres_dsn:
            from aitos.data.postgres_repository import PostgresMarketDataRepository

            self._durable_inbox_repository = PostgresMarketDataRepository(
                postgres_dsn, min_size=1, max_size=5
            )
            await self._durable_inbox_repository.initialize({})
            self._owns_durable_inbox_repository = True
        elif self._durable_inbox_required:
            raise RuntimeError(
                "durable market inbox is required but AITOS_POSTGRES_OMS_DSN is unset"
            )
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
        if self._durable_inbox_repository is not None:
            self._durable_inbox_recovery_task = asyncio.create_task(
                self._durable_inbox_recovery_loop(),
                name="durable-market-inbox-recovery",
            )
            self._durable_inbox_cleanup_task = asyncio.create_task(
                self._durable_inbox_cleanup_loop(),
                name="durable-market-inbox-retention-cleanup",
            )
        self._initialized = True

    async def shutdown(self) -> None:
        if self._durable_inbox_cleanup_task is not None:
            self._durable_inbox_cleanup_task.cancel()
            await asyncio.gather(
                self._durable_inbox_cleanup_task, return_exceptions=True
            )
            self._durable_inbox_cleanup_task = None
        if self._durable_inbox_recovery_task is not None:
            self._durable_inbox_recovery_task.cancel()
            await asyncio.gather(
                self._durable_inbox_recovery_task, return_exceptions=True
            )
            self._durable_inbox_recovery_task = None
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
        if (
            self._owns_durable_inbox_repository
            and self._durable_inbox_repository is not None
        ):
            await self._durable_inbox_repository.shutdown()
            self._durable_inbox_repository = None
            self._owns_durable_inbox_repository = False
        self._initialized = False

    async def _durable_inbox_cleanup_loop(self) -> None:
        """Incrementally prune only projected delivery history outside replay retention."""
        repository = self._durable_inbox_repository
        if repository is None:
            return
        retention_seconds = self._positive_env_float(
            "AITOS_DURABLE_INBOX_RETENTION_SECONDS", 86_400.0
        )
        interval_seconds = self._positive_env_float(
            "AITOS_DURABLE_INBOX_CLEANUP_INTERVAL_SECONDS", 900.0
        )
        batch_limit = self._bounded_env_int(
            "AITOS_DURABLE_INBOX_CLEANUP_BATCH_SIZE", 2_000, minimum=1, maximum=10_000
        )
        max_batches = self._bounded_env_int(
            "AITOS_DURABLE_INBOX_CLEANUP_MAX_BATCHES", 25, minimum=1, maximum=500
        )
        while True:
            started = time.perf_counter()
            deleted_batches = 0
            deleted_items = 0
            deleted_rows = 0
            try:
                for _ in range(max_batches):
                    result = await repository.purge_projected_market_event_history(
                        retention_seconds=retention_seconds,
                        batch_limit=batch_limit,
                    )
                    count = int(result.get("batches_deleted", 0))
                    if count <= 0:
                        break
                    deleted_batches += count
                    deleted_items += int(result.get("batch_items_deleted", 0))
                    deleted_rows += int(result.get("inbox_rows_deleted", 0))
                    # Yield to ACK-critical persistence/recovery work between
                    # bounded transactions; retention cleanup is background work.
                    await asyncio.sleep(0.05)
                self._durable_inbox_cleanup_runs += 1
                self._durable_inbox_cleanup_batches += deleted_batches
                self._durable_inbox_cleanup_rows += deleted_rows
                self._durable_inbox_cleanup_last_duration_ms = round(
                    (time.perf_counter() - started) * 1000.0, 3
                )
                self._durable_inbox_cleanup_last_success = time.time()
                self._durable_inbox_cleanup_last_error = None
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._durable_inbox_cleanup_errors += 1
                self._durable_inbox_cleanup_last_error = (
                    f"{type(exc).__name__}: {str(exc)[:300]}"
                )
            await asyncio.sleep(interval_seconds)

    async def _wait(self, subscription: Subscription) -> None:
        try:
            await subscription._task
        except asyncio.CancelledError:
            pass

    def _is_persistable_event(self, event: MarketEvent) -> bool:
        """Apply the sink's retention policy before creating durable inbox rows."""
        if (
            self._repository is None
            or event.event_type not in self._persist_event_types
        ):
            self._filtered += 1
            return False
        if event.event_type is MarketEventType.TRADE:
            allowed = event.symbol.upper() in self._historical_trades
        elif event.event_type in {MarketEventType.TICKER, MarketEventType.KLINE}:
            allowed = event.symbol.upper() in self._historical_trades
        elif event.event_type in {
            MarketEventType.BOOK_DELTA,
            MarketEventType.BOOK_SNAPSHOT,
        }:
            allowed = event.symbol.upper() in self._historical_books
        else:
            allowed = False
        if not allowed:
            self._filtered += 1
            return False
        if event.event_type is MarketEventType.BOOK_SNAPSHOT:
            now = datetime.now(timezone.utc)
            previous = self._last_book_persist.get(event.symbol)
            pending = self._pending_book_persist.get(event.symbol)
            if (
                previous is not None
                and (now - previous).total_seconds() < self._book_interval
            ) or (pending is not None and pending != event.event_id):
                self._filtered += 1
                return False
            # Reserve this symbol before the asynchronous inbox round-trip.
            self._pending_book_persist[event.symbol] = event.event_id
        return True

    async def _persist_before_ack(self, event: MarketEvent) -> None:
        """Queue the delivery; the worker durably registers and projects it before ACK."""
        if not self._is_persistable_event(event):
            return
        inbox = self._durable_inbox_repository
        if inbox is not None:
            context = dict(event.delivery_context or {})
            required = {"stream_key", "consumer_group", "entry_id"}
            if not required.issubset(context):
                self._finalize_book_snapshot(event, persisted=False)
                raise RuntimeError(
                    "Redis delivery identity missing before durable inbox registration"
                )
        completion = await self._enqueue(event, prevalidated=True)
        if inbox is not None and completion is None:
            raise RuntimeError(
                "durable inbox delivery was not admitted to the persistence queue"
            )
        if completion is not None:
            from aitos.eventbus.consumer_concurrency import record_persistence_wait

            wait_started = time.perf_counter()
            try:
                # Redis ACK is downstream of this future. The worker commits the
                # durable inbox row and ClickHouse projection before resolving it.
                await completion
            finally:
                record_persistence_wait(time.perf_counter() - wait_started)

    async def _enqueue(
        self, event: MarketEvent, *, prevalidated: bool = False
    ) -> asyncio.Future[None] | None:
        """Admit a historical event and expose its durable-write completion."""
        if not prevalidated and not self._is_persistable_event(event):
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
            if self._pending_book_persist.get(event.symbol) == event.event_id:
                self._pending_book_persist.pop(event.symbol, None)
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
        self._worker_states[worker_id] = {"state": "waiting_for_queue"}
        while True:
            event, completion = await self._queue.get()
            loop = asyncio.get_running_loop()
            first_dequeued_at = loop.time()
            self._worker_states[worker_id] = {
                "state": "collecting_batch",
                "started_monotonic": first_dequeued_at,
                "batch_size": 1,
                "symbols": [event.symbol],
                "event_types": [event.event_type.value],
                "event_ids": [event.event_id],
            }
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
                self._worker_states[worker_id] = {
                    "state": "persisting_batch",
                    "started_monotonic": write_started_at,
                    "batch_size": len(batch),
                    "symbols": sorted({item.symbol for item in batch}),
                    "event_types": sorted({item.event_type.value for item in batch}),
                    "event_ids": [item.event_id for item in batch],
                }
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
                self._worker_states[worker_id] = {"state": "waiting_for_queue"}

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
            parameters = self._WRITER_PARAM_CACHE.get(writer_identity)
            if parameters is None:
                parameters = frozenset(inspect.signature(writer).parameters)
                self._WRITER_PARAM_CACHE[writer_identity] = parameters
            if idempotency_key and "idempotency_key" in parameters:
                await writer(payload, idempotency_key=idempotency_key)
            else:
                await writer(payload)
        finally:
            self._table_write_samples_ms[table].append(
                (time.perf_counter() - started) * 1000.0
            )

    async def _persist_batch(self, events: list[MarketEvent]) -> None:
        inbox = self._durable_inbox_repository
        claims: list[dict[str, Any]] = []
        if inbox is not None:
            # Events already carrying a durable batch ID came from a frozen
            # inbox batch (recovery/retry); do not register them a second time.
            # Fresh Redis deliveries are bulk-registered once per stream/group.
            grouped: dict[tuple[str, str, str | None], list[MarketEvent]] = defaultdict(
                list
            )
            pending_by_stream_group: dict[tuple[str, str], list[MarketEvent]] = (
                defaultdict(list)
            )
            for event in events:
                context = dict(event.delivery_context or {})
                required = {"stream_key", "consumer_group", "entry_id"}
                if not required.issubset(context):
                    raise RuntimeError(
                        "durable inbox enabled but event has no Redis delivery identity"
                    )
                stream_key = str(context["stream_key"])
                consumer_group = str(context["consumer_group"])
                existing_batch_id = (
                    str(context["batch_id"]) if context.get("batch_id") else None
                )
                if existing_batch_id is not None:
                    grouped[(stream_key, consumer_group, existing_batch_id)].append(
                        event
                    )
                else:
                    pending_by_stream_group[(stream_key, consumer_group)].append(event)

            for (
                stream_key,
                consumer_group,
            ), batch_events in pending_by_stream_group.items():
                deliveries = [
                    {
                        "entry_id": str(dict(event.delivery_context or {})["entry_id"]),
                        "event_id": str(event.event_id),
                        "payload": market_event_to_wire(event),
                    }
                    for event in batch_events
                ]
                bulk_register = getattr(inbox, "record_market_event_deliveries", None)
                register_started = time.perf_counter()
                try:
                    if callable(bulk_register):
                        registered = await bulk_register(
                            stream_key=stream_key,
                            consumer_group=consumer_group,
                            deliveries=deliveries,
                        )
                    else:
                        # Compatibility for older repository adapters and test doubles.
                        registered = []
                        for delivery in deliveries:
                            registered.append(
                                await inbox.record_market_event_delivery(
                                    stream_key=stream_key,
                                    consumer_group=consumer_group,
                                    **delivery,
                                )
                            )
                finally:
                    self._inbox_register_samples_ms.append(
                        (time.perf_counter() - register_started) * 1000.0
                    )
                if len(registered) != len(batch_events):
                    raise RuntimeError(
                        "durable inbox registration returned an incomplete batch"
                    )
                for event, delivery in zip(batch_events, registered):
                    if delivery.get("status") == "projected":
                        self._finalize_book_snapshot(event, persisted=True)
                        continue
                    context = dict(event.delivery_context or {})
                    context["entry_id"] = str(delivery["entry_id"])
                    context["batch_id"] = delivery.get("batch_id")
                    existing_batch_id = (
                        str(delivery["batch_id"]) if delivery.get("batch_id") else None
                    )
                    grouped[(stream_key, consumer_group, existing_batch_id)].append(
                        replace(event, delivery_context=context)
                    )

            seen_batch_ids: set[str] = set()
            for (
                stream_key,
                consumer_group,
                existing_batch_id,
            ), batch_events in grouped.items():
                batch_id = existing_batch_id
                lease_owner = self._inbox_lease_owner
                claim = None
                combined_claim = False
                if batch_id is None:
                    entry_ids = list(
                        dict.fromkeys(
                            str(dict(event.delivery_context or {})["entry_id"])
                            for event in batch_events
                        )
                    )
                    freeze_and_claim = getattr(
                        inbox, "freeze_and_claim_market_event_batch", None
                    )
                    if callable(freeze_and_claim):
                        combined_claim = True
                        combined_started = time.perf_counter()
                        try:
                            claim = await freeze_and_claim(
                                stream_key=stream_key,
                                consumer_group=consumer_group,
                                entry_ids=entry_ids,
                                lease_owner=lease_owner,
                                lease_seconds=120.0,
                            )
                        finally:
                            self._inbox_freeze_claim_samples_ms.append(
                                (time.perf_counter() - combined_started) * 1000.0
                            )
                        if claim is None:
                            raise RuntimeError(
                                "could not freeze exact Redis entries into a durable batch"
                            )
                        batch_id = str(claim["batch_id"])
                        if not claim.get("claimed", False):
                            claim = None
                    else:
                        freeze_started = time.perf_counter()
                        try:
                            frozen = await inbox.create_market_event_batch(
                                stream_key=stream_key,
                                consumer_group=consumer_group,
                                entry_ids=entry_ids,
                            )
                        finally:
                            self._inbox_batch_freeze_samples_ms.append(
                                (time.perf_counter() - freeze_started) * 1000.0
                            )
                        if frozen is None:
                            raise RuntimeError(
                                "could not freeze exact Redis entries into a durable batch"
                            )
                        batch_id = str(frozen["batch_id"])
                if batch_id in seen_batch_ids:
                    continue
                seen_batch_ids.add(batch_id)
                if not combined_claim:
                    claim_started = time.perf_counter()
                    try:
                        claim = await inbox.claim_market_event_batch(
                            batch_id=batch_id,
                            lease_owner=lease_owner,
                            lease_seconds=120.0,
                        )
                    finally:
                        self._inbox_claim_samples_ms.append(
                            (time.perf_counter() - claim_started) * 1000.0
                        )
                lease_fence = int(claim["lease_fence"]) if claim is not None else None
                if claim is None:
                    # Another consumer may already be projecting this fixed batch.
                    # Wait for its durable completion or lease expiry; never ACK early.
                    deadline = time.monotonic() + 125.0
                    state = await inbox.get_market_event_batch_state(batch_id=batch_id)
                    while (
                        claim is None
                        and state != "projected"
                        and time.monotonic() < deadline
                    ):
                        await asyncio.sleep(0.25)
                        state = await inbox.get_market_event_batch_state(
                            batch_id=batch_id
                        )
                        if state == "projected":
                            break
                        claim_started = time.perf_counter()
                        try:
                            claim = await inbox.claim_market_event_batch(
                                batch_id=batch_id,
                                lease_owner=lease_owner,
                                lease_seconds=120.0,
                            )
                        finally:
                            self._inbox_claim_samples_ms.append(
                                (time.perf_counter() - claim_started) * 1000.0
                            )
                        lease_fence = (
                            int(claim["lease_fence"]) if claim is not None else None
                        )
                    if state == "projected":
                        continue
                if claim is None:
                    raise RuntimeError(
                        "durable inbox batch lease could not be acquired"
                    )
                # The frozen PostgreSQL membership is authoritative. A redelivered
                # event may reference a batch containing siblings that are not in
                # this process's in-memory queue; always project every stored item.
                claimed_events: list[MarketEvent] = []
                for item in claim["items"]:
                    stored_event = market_event_from_wire(item["payload"])
                    delivery_context = dict(stored_event.delivery_context or {})
                    delivery_context.update(
                        {
                            "stream_key": stream_key,
                            "consumer_group": consumer_group,
                            "entry_id": str(item["entry_id"]),
                            "batch_id": batch_id,
                        }
                    )
                    claimed_events.append(
                        replace(stored_event, delivery_context=delivery_context)
                    )
                claims.append(
                    {
                        "batch_id": batch_id,
                        "lease_owner": lease_owner,
                        "lease_fence": int(claim["lease_fence"]),
                        "expected_count": int(claim["expected_count"]),
                        "events": claimed_events,
                        "completed": False,
                    }
                )
        try:
            if inbox is None:
                await self._persist_batch_without_inbox(events)
            else:
                # A ClickHouse idempotency token represents exactly one immutable
                # PostgreSQL batch. Never merge separate batches into one insert:
                # recovery must be able to replay each batch with the same token.
                for claim in claims:
                    await self._project_claimed_market_event_batch(
                        batch_id=claim["batch_id"],
                        lease_owner=claim["lease_owner"],
                        lease_fence=claim["lease_fence"],
                        expected_count=int(claim["expected_count"]),
                        events=claim["events"],
                    )
                    claim["completed"] = True
        except BaseException as exc:
            if inbox is not None:
                for claim in claims:
                    if claim["completed"]:
                        continue
                    try:
                        await inbox.release_market_event_batch(
                            batch_id=claim["batch_id"],
                            lease_owner=claim["lease_owner"],
                            lease_fence=claim["lease_fence"],
                            error=f"{type(exc).__name__}: {exc}",
                        )
                    except Exception:
                        pass
            raise

    async def _persist_batch_without_inbox(self, events: list[MarketEvent]) -> None:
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

    _WRITER_PARAM_CACHE: dict[Any, frozenset[str]] = {}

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

    @staticmethod
    def _bounded_env_int(name: str, default: int, *, minimum: int, maximum: int) -> int:
        try:
            value = int(os.getenv(name, str(default)))
        except (TypeError, ValueError):
            return default
        return max(minimum, min(maximum, value))

    async def _project_claimed_market_event_batch(
        self,
        *,
        batch_id: str,
        lease_owner: str,
        lease_fence: int,
        expected_count: int,
        events: list[MarketEvent],
    ) -> int:
        """Project one immutable batch while renewing its fenced lease."""
        inbox = self._durable_inbox_repository
        if inbox is None:
            raise RuntimeError("durable inbox repository is unavailable")
        lease_seconds = 120.0
        renew = getattr(inbox, "renew_market_event_batch_lease", None)
        stop_heartbeat = asyncio.Event()
        lease_lost = False

        async def heartbeat() -> None:
            nonlocal lease_lost
            if not callable(renew):
                return
            while True:
                try:
                    await asyncio.wait_for(
                        stop_heartbeat.wait(), timeout=lease_seconds / 3.0
                    )
                    return
                except asyncio.TimeoutError:
                    try:
                        renewed = await renew(
                            batch_id=batch_id,
                            lease_owner=lease_owner,
                            lease_fence=lease_fence,
                            lease_seconds=lease_seconds,
                        )
                    except Exception:
                        lease_lost = True
                        return
                    if not renewed:
                        lease_lost = True
                        return

        heartbeat_task = asyncio.create_task(
            heartbeat(), name=f"durable-inbox-lease-{batch_id[:12]}"
        )
        try:
            projection_started = time.perf_counter()
            try:
                await self._persist_batch_without_inbox(events)
            finally:
                self._projection_samples_ms.append(
                    (time.perf_counter() - projection_started) * 1000.0
                )
            if lease_lost:
                raise RuntimeError("durable inbox batch lease renewal was lost")
            completion_started = time.perf_counter()
            try:
                completed = await inbox.complete_market_event_batch(
                    batch_id=batch_id,
                    lease_owner=lease_owner,
                    lease_fence=lease_fence,
                )
            finally:
                self._inbox_complete_samples_ms.append(
                    (time.perf_counter() - completion_started) * 1000.0
                )
            if int(completed) != int(expected_count):
                raise RuntimeError("durable inbox projection completion count mismatch")
            return int(completed)
        finally:
            stop_heartbeat.set()
            heartbeat_task.cancel()
            await asyncio.gather(heartbeat_task, return_exceptions=True)

    async def _durable_inbox_recovery_loop(self) -> None:
        """Recover old inbox rows and expired batches independently of Redis ACKs."""
        interval = self._positive_env_float(
            "AITOS_DURABLE_INBOX_RECOVERY_INTERVAL_SECONDS", 5.0
        )
        min_age = self._positive_env_float(
            "AITOS_DURABLE_INBOX_RECOVERY_MIN_AGE_SECONDS", 30.0
        )
        while True:
            progressed = False
            try:
                inbox = self._durable_inbox_repository
                if inbox is None:
                    return
                recoverable = await inbox.list_recoverable_market_event_batches(
                    min_age_seconds=min_age, limit=50
                )
                for batch in recoverable:
                    progressed = (
                        await self._project_durable_inbox_batch(str(batch["batch_id"]))
                    ) or progressed
                streams = await inbox.list_pending_market_event_streams(
                    min_age_seconds=min_age, limit=100
                )
                for stream in streams:
                    frozen = await inbox.create_market_event_batch(
                        stream_key=str(stream["stream_key"]),
                        consumer_group=str(stream["consumer_group"]),
                        limit=self._batch_size,
                    )
                    if frozen is not None:
                        progressed = (
                            await self._project_durable_inbox_batch(
                                str(frozen["batch_id"])
                            )
                        ) or progressed
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._durable_inbox_recovery_errors += 1
                self._durable_inbox_recovery_last_error = (
                    f"{type(exc).__name__}: {str(exc)[:300]}"
                )
            if progressed:
                await asyncio.sleep(0.1)
            else:
                await asyncio.sleep(interval)

    async def _project_durable_inbox_batch(self, batch_id: str) -> bool:
        """Claim, project, and complete one persisted batch using its fixed payloads."""
        inbox = self._durable_inbox_repository
        if inbox is None:
            return False
        lease_owner = self._inbox_lease_owner
        claim = await inbox.claim_market_event_batch(
            batch_id=batch_id,
            lease_owner=lease_owner,
            lease_seconds=120.0,
        )
        if claim is None:
            return False
        lease_fence = int(claim["lease_fence"])
        events: list[MarketEvent] = []
        for item in claim["items"]:
            event = market_event_from_wire(item["payload"])
            event = replace(
                event,
                delivery_context={
                    "stream_key": str(claim["stream_key"]),
                    "consumer_group": str(claim["consumer_group"]),
                    "entry_id": str(item["entry_id"]),
                    "batch_id": batch_id,
                },
            )
            events.append(event)
        try:
            completed = await self._project_claimed_market_event_batch(
                batch_id=batch_id,
                lease_owner=lease_owner,
                lease_fence=lease_fence,
                expected_count=int(claim["expected_count"]),
                events=events,
            )
        except BaseException as exc:
            try:
                await inbox.release_market_event_batch(
                    batch_id=batch_id,
                    lease_owner=lease_owner,
                    lease_fence=lease_fence,
                    error=f"{type(exc).__name__}: {exc}",
                )
            except Exception:
                pass
            raise
        self._durable_inbox_recovery_batches += 1
        self._durable_inbox_recovery_events += completed
        self._durable_inbox_recovery_last_error = None
        self._durable_inbox_recovery_last_success = time.time()
        return True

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
            "durable_inbox": {
                "enabled": self._durable_inbox_repository is not None,
                "required": self._durable_inbox_required,
                "recovery_running": (
                    self._durable_inbox_recovery_task is not None
                    and not self._durable_inbox_recovery_task.done()
                ),
                "recovery_batches": self._durable_inbox_recovery_batches,
                "recovery_events": self._durable_inbox_recovery_events,
                "recovery_errors": self._durable_inbox_recovery_errors,
                "recovery_last_error": self._durable_inbox_recovery_last_error,
                "recovery_last_success": self._durable_inbox_recovery_last_success,
                "cleanup_running": (
                    self._durable_inbox_cleanup_task is not None
                    and not self._durable_inbox_cleanup_task.done()
                ),
                "cleanup_runs": self._durable_inbox_cleanup_runs,
                "cleanup_batches_deleted": self._durable_inbox_cleanup_batches,
                "cleanup_inbox_rows_deleted": self._durable_inbox_cleanup_rows,
                "cleanup_errors": self._durable_inbox_cleanup_errors,
                "cleanup_last_error": self._durable_inbox_cleanup_last_error,
                "cleanup_last_success": self._durable_inbox_cleanup_last_success,
                "cleanup_last_duration_ms": self._durable_inbox_cleanup_last_duration_ms,
            },
            "queue_depth": self._pending_queue_depth(),
            "queue_capacity": self._queue.maxsize,
            "total_queue_capacity": self._queue.maxsize,
            "queue_wait": self._latency_summary(self._queue_wait_samples_ms),
            "batch_fill_wait": self._latency_summary(self._batch_fill_wait_samples_ms),
            "batch_write": self._latency_summary(self._batch_write_samples_ms),
            "inbox_stage_latency": {
                "registration": self._latency_summary(self._inbox_register_samples_ms),
                "batch_freeze": self._latency_summary(
                    self._inbox_batch_freeze_samples_ms
                ),
                "freeze_and_claim": self._latency_summary(
                    self._inbox_freeze_claim_samples_ms
                ),
                "claim": self._latency_summary(self._inbox_claim_samples_ms),
                "projection": self._latency_summary(self._projection_samples_ms),
                "completion": self._latency_summary(self._inbox_complete_samples_ms),
            },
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
            "worker_states": {
                str(worker_id): {
                    **{
                        key: value
                        for key, value in state.items()
                        if key != "started_monotonic"
                    },
                    "age_ms": round(
                        max(
                            0.0,
                            time.monotonic()
                            - float(state.get("started_monotonic", time.monotonic())),
                        )
                        * 1000.0,
                        3,
                    ),
                }
                for worker_id, state in self._worker_states.items()
            },
            "stalled_workers": [
                worker_id
                for worker_id, state in self._worker_states.items()
                if state.get("state") == "persisting_batch"
                and time.monotonic()
                - float(state.get("started_monotonic", time.monotonic()))
                > 15.0
            ],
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
