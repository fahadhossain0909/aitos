"""Canonical semantic market-data API over a pluggable event transport."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import datetime
from typing import Any

from aitos.core.contracts import Event
from aitos.core.immutable import freeze_scalar_mapping_sequence
from aitos.eventbus.contracts import EventBusProtocol, SubscriptionProtocol

from .channels import (
    CHANNEL_BOOK_DELTA,
    CHANNEL_BOOK_SNAPSHOT,
    CHANNEL_FUNDING,
    CHANNEL_INSTRUMENT,
    CHANNEL_KLINE,
    CHANNEL_LIQUIDATION,
    CHANNEL_OPEN_INTEREST,
    CHANNEL_OPTIONS,
    CHANNEL_SPOT_BOOK_DELTA,
    CHANNEL_SPOT_BOOK_SNAPSHOT,
    CHANNEL_SPOT_KLINE,
    CHANNEL_SPOT_TICKER,
    CHANNEL_SPOT_TRADE,
    CHANNEL_TICKER,
    CHANNEL_TRADE,
)
from .contracts import MarketEvent, MarketEventType, MarketSource

_CHANNEL_BY_TYPE = {
    MarketEventType.TRADE: CHANNEL_TRADE,
    MarketEventType.BOOK_DELTA: CHANNEL_BOOK_DELTA,
    MarketEventType.BOOK_SNAPSHOT: CHANNEL_BOOK_SNAPSHOT,
    MarketEventType.TICKER: CHANNEL_TICKER,
    MarketEventType.KLINE: CHANNEL_KLINE,
    MarketEventType.FUNDING: CHANNEL_FUNDING,
    MarketEventType.OPEN_INTEREST: CHANNEL_OPEN_INTEREST,
    MarketEventType.LIQUIDATION: CHANNEL_LIQUIDATION,
    MarketEventType.OPTIONS: CHANNEL_OPTIONS,
    MarketEventType.INSTRUMENT: CHANNEL_INSTRUMENT,
}


_SPOT_CHANNEL_BY_TYPE = {
    MarketEventType.TRADE: CHANNEL_SPOT_TRADE,
    MarketEventType.BOOK_DELTA: CHANNEL_SPOT_BOOK_DELTA,
    MarketEventType.BOOK_SNAPSHOT: CHANNEL_SPOT_BOOK_SNAPSHOT,
    MarketEventType.TICKER: CHANNEL_SPOT_TICKER,
    MarketEventType.KLINE: CHANNEL_SPOT_KLINE,
}


def channel_for(event_type: MarketEventType, market_type: str | None = None) -> str:
    mapping = (
        _SPOT_CHANNEL_BY_TYPE
        if str(market_type or "").lower() == "spot"
        else _CHANNEL_BY_TYPE
    )
    try:
        return mapping[event_type]
    except KeyError as exc:
        raise ValueError(
            f"unsupported market event type for {market_type or 'default'}: {event_type}"
        ) from exc


def _datetime_from_wire(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def market_event_to_wire(event: MarketEvent) -> dict[str, Any]:
    return {
        "event_type": event.event_type.value,
        "exchange": event.exchange,
        "venue": event.venue,
        "market": event.market,
        "market_type": event.market_type,
        "symbol": event.symbol,
        "instrument_id": event.instrument_id,
        "event_time": event.event_time.isoformat(),
        "source_ts": event.source_ts.isoformat(),
        "ingest_time": event.ingest_time.isoformat(),
        "received_ts": event.received_ts.isoformat(),
        "source": event.source.value,
        "event_id": event.event_id,
        "sequence": event.sequence,
        "correlation_id": event.correlation_id,
        "trace_id": event.trace_id,
        "schema_version": event.schema_version,
        "event_revision": event.event_revision,
        "stage_timestamps": dict(event.stage_timestamps),
        "payload": event.payload,
    }


def market_event_from_wire(payload: dict[str, Any]) -> MarketEvent:
    event_type = MarketEventType(payload["event_type"])
    event_payload = dict(payload.get("payload") or {})
    if event_type is MarketEventType.BOOK_SNAPSHOT:
        # The wire decoder receives mutable JSON lists. Freeze the known
        # scalar-only price/quantity rows in one validated pass before the
        # general MarketEvent deep-freeze walks the rest of the payload.
        for side in ("bids", "asks"):
            levels = event_payload.get(side)
            if type(levels) is list and levels:
                try:
                    event_payload[side] = freeze_scalar_mapping_sequence(levels)
                except TypeError:
                    # Preserve compatibility with legacy/alternate level shapes.
                    pass
        depth_event = event_payload.get("depth_event")
        if type(depth_event) is dict:
            reductions = depth_event.get("reductions")
            if type(reductions) is list and reductions:
                try:
                    frozen_reductions = freeze_scalar_mapping_sequence(reductions)
                except TypeError:
                    pass
                else:
                    depth_event = dict(depth_event)
                    depth_event["reductions"] = frozen_reductions
                    event_payload["depth_event"] = depth_event

    event_time_raw = payload.get("event_time") or payload.get("source_ts")
    ingest_time_raw = payload.get("ingest_time") or payload.get("received_ts")
    if event_time_raw is None or ingest_time_raw is None:
        raise ValueError(
            "market event wire payload requires event/source and ingest/received timestamps"
        )
    event_time = _datetime_from_wire(event_time_raw)
    ingest_time = _datetime_from_wire(ingest_time_raw)
    return MarketEvent(
        event_type=event_type,
        exchange=str(payload["exchange"]),
        venue=str(payload.get("venue") or payload["exchange"]),
        market=str(payload["market"]),
        market_type=str(payload.get("market_type") or payload["market"]),
        symbol=str(payload["symbol"]),
        instrument_id=str(payload.get("instrument_id") or payload["symbol"]),
        event_time=event_time,
        payload=event_payload,
        source=MarketSource(payload["source"]),
        ingest_time=ingest_time,
        event_id=str(payload["event_id"]),
        sequence=(
            int(payload["sequence"]) if payload.get("sequence") is not None else None
        ),
        correlation_id=payload.get("correlation_id"),
        trace_id=payload.get("trace_id"),
        schema_version=int(payload.get("schema_version", 1)),
        event_revision=int(payload.get("event_revision", 1)),
        stage_timestamps=dict(payload.get("stage_timestamps") or {}),
    )


MarketEventHandler = Callable[[MarketEvent], Awaitable[Any]]
logger = logging.getLogger(__name__)
LOCAL_DISPATCH_QUEUE_CAPACITY = 4096
LOCAL_DISPATCH_WORKERS = 4
LOCAL_DISPATCH_YIELD_BUDGET_SECONDS = 0.005


class MarketDataBus:
    """Semantic market-data API backed by the configured event transport."""

    def __init__(self, event_bus: EventBusProtocol) -> None:
        self._event_bus = event_bus
        self._local_dispatcher: MarketEventHandler | None = None
        self._local_dispatch_errors = 0
        self._local_dispatch_slow_handlers = 0
        # Redis is durable; this bounded queue keeps scanner/cache work off the publisher path.
        self._local_dispatch_queue: asyncio.Queue[tuple[MarketEvent, float]] = (
            asyncio.Queue(maxsize=LOCAL_DISPATCH_QUEUE_CAPACITY)
        )
        self._local_dispatch_task: asyncio.Task | None = None
        self._local_dispatch_tasks: set[asyncio.Task] = set()
        # Multiple workers drain one bounded queue. Per-symbol locks preserve
        # the original FIFO order for trades/book updates while allowing
        # independent symbols to progress concurrently.
        self._local_dispatch_symbol_locks: dict[str, asyncio.Lock] = {}
        self._local_dispatch_enqueued = 0
        self._local_dispatch_completed = 0
        self._local_dispatch_skipped = 0
        self._local_dispatch_queue_wait_ms: deque[float] = deque(maxlen=2048)
        self._local_dispatch_handler_samples_ms: deque[float] = deque(maxlen=2048)

    def set_local_dispatcher(self, dispatcher: MarketEventHandler | None) -> None:
        """Attach a best-effort in-process fast path after transport acceptance.

        Redis publication remains first and authoritative for cross-process
        delivery/recovery. The local dispatcher is an acceleration path only;
        failures are counted and left for the existing Redis consumer to retry.
        """
        self._local_dispatcher = dispatcher

    @property
    def local_dispatch_errors(self) -> int:
        return self._local_dispatch_errors

    async def _dispatch_local(self, event: MarketEvent) -> None:
        dispatcher = self._local_dispatcher
        if dispatcher is None:
            return
        started = time.perf_counter()
        symbol = str(event.symbol or "")
        try:
            await dispatcher(event)
        except Exception:
            self._local_dispatch_errors += 1
            if (
                self._local_dispatch_errors == 1
                or self._local_dispatch_errors % 100 == 0
            ):
                logger.exception(
                    "in-process market-data fast path failed; Redis consumer remains fallback",
                    extra={
                        "aitos_extra": {
                            "symbol": symbol,
                            "event_id": event.event_id,
                            "event_type": event.event_type.value,
                            "local_dispatch_errors": self._local_dispatch_errors,
                        }
                    },
                )
            try:
                from aitos.forensics.data_flow_hooks import record_error

                record_error(
                    "market_data_local_dispatch",
                    symbol=symbol,
                    issue="local_dispatch_error",
                )
            except Exception:
                pass
        finally:
            latency_ms = (time.perf_counter() - started) * 1000.0
            try:
                from aitos.forensics.data_flow_hooks import (
                    note_trace,
                    record_input,
                    record_output,
                )

                record_input("market_data_local_dispatch", symbol=symbol)
                record_output(
                    "market_data_local_dispatch",
                    symbol=symbol,
                    latency_ms=latency_ms,
                )
                note_trace(
                    trace_id=event.trace_id,
                    stage="market_data_local_dispatch",
                    symbol=symbol,
                    event_id=event.event_id,
                    latency_ms=latency_ms,
                    extra={
                        "event_type": event.event_type.value,
                        "source": event.source.value,
                    },
                )
            except Exception:
                pass

    async def _run_local_dispatch_worker(self) -> None:
        processed_since_yield = 0
        last_yield_at = time.perf_counter()
        while True:
            event, queued_at = await self._local_dispatch_queue.get()
            started = time.perf_counter()
            try:
                self._local_dispatch_queue_wait_ms.append(
                    max(0.0, started - queued_at) * 1000.0
                )
                # asyncio.Lock wakes waiters FIFO. Since workers acquire the
                # symbol lock immediately after dequeue, same-symbol events
                # retain queue order even when different symbols run in parallel.
                symbol = str(event.symbol or "").upper()
                symbol_lock = self._local_dispatch_symbol_locks.setdefault(
                    symbol, asyncio.Lock()
                )
                async with symbol_lock:
                    await self._dispatch_local(event)
                self._local_dispatch_completed += 1
            except asyncio.CancelledError:
                raise
            finally:
                handler_ms = max(0.0, time.perf_counter() - started) * 1000.0
                self._local_dispatch_handler_samples_ms.append(handler_ms)
                if handler_ms >= 50.0:
                    self._local_dispatch_slow_handlers += 1
                    if (
                        self._local_dispatch_slow_handlers == 1
                        or self._local_dispatch_slow_handlers % 100 == 0
                    ):
                        logger.warning(
                            "local market-data scanner dispatch exceeded latency budget",
                            extra={
                                "aitos_extra": {
                                    "event_id": event.event_id,
                                    "symbol": event.symbol,
                                    "handler_latency_ms": round(handler_ms, 3),
                                    "slow_handler_count": self._local_dispatch_slow_handlers,
                                }
                            },
                        )
                self._local_dispatch_queue.task_done()
            processed_since_yield += 1
            elapsed_since_yield = time.perf_counter() - last_yield_at
            if (
                processed_since_yield >= 32
                or elapsed_since_yield >= LOCAL_DISPATCH_YIELD_BUDGET_SECONDS
            ):
                processed_since_yield = 0
                last_yield_at = time.perf_counter()
                await asyncio.sleep(0)

    def _queue_local_dispatch(self, event: MarketEvent) -> None:
        if self._local_dispatcher is None:
            return
        active = {task for task in self._local_dispatch_tasks if not task.done()}
        self._local_dispatch_tasks = active
        if not active:
            for worker_index in range(LOCAL_DISPATCH_WORKERS):
                task = asyncio.create_task(
                    self._run_local_dispatch_worker(),
                    name=f"aitos-market-data-local-dispatch-{worker_index}",
                )
                self._local_dispatch_tasks.add(task)
            self._local_dispatch_task = next(iter(self._local_dispatch_tasks))
        try:
            self._local_dispatch_queue.put_nowait((event, time.perf_counter()))
            self._local_dispatch_enqueued += 1
        except asyncio.QueueFull:
            # Redis has already accepted the event. A skipped fast-path delivery
            # is recovered by the durable Redis consumer; never drop Redis data.
            self._local_dispatch_skipped += 1
            if (
                self._local_dispatch_skipped == 1
                or self._local_dispatch_skipped % 100 == 0
            ):
                logger.warning(
                    "local market-data fast path queue full; Redis consumer fallback active",
                    extra={
                        "aitos_extra": {
                            "queue_depth": self._local_dispatch_queue.qsize(),
                            "queue_capacity": self._local_dispatch_queue.maxsize,
                            "skipped": self._local_dispatch_skipped,
                            "event_id": event.event_id,
                            "symbol": event.symbol,
                        }
                    },
                )

    def local_dispatch_snapshot(self) -> dict[str, Any]:
        samples = sorted(self._local_dispatch_queue_wait_ms)

        def percentile(fraction: float) -> float | None:
            if not samples:
                return None
            index = min(
                len(samples) - 1,
                int((len(samples) - 1) * fraction + 0.5),
            )
            return round(samples[index], 3)

        handler_samples = sorted(self._local_dispatch_handler_samples_ms)

        def handler_percentile(fraction: float) -> float | None:
            if not handler_samples:
                return None
            index = min(
                len(handler_samples) - 1,
                int((len(handler_samples) - 1) * fraction + 0.5),
            )
            return round(handler_samples[index], 3)

        return {
            "queue_depth": self._local_dispatch_queue.qsize(),
            "queue_capacity": self._local_dispatch_queue.maxsize,
            "worker_count": len(
                [task for task in self._local_dispatch_tasks if not task.done()]
            ),
            "symbol_ordering": "fifo_per_symbol",
            "enqueued": self._local_dispatch_enqueued,
            "completed": self._local_dispatch_completed,
            "skipped_fallback_to_redis": self._local_dispatch_skipped,
            "errors": self._local_dispatch_errors,
            "slow_handlers_over_50ms": self._local_dispatch_slow_handlers,
            "queue_wait_p50_ms": percentile(0.50),
            "queue_wait_p95_ms": percentile(0.95),
            "queue_wait_max_ms": round(samples[-1], 3) if samples else None,
            "handler_latency": {
                "count": len(handler_samples),
                "p50_ms": handler_percentile(0.50),
                "p95_ms": handler_percentile(0.95),
                "max_ms": round(handler_samples[-1], 3) if handler_samples else None,
            },
        }

    async def shutdown_local_dispatcher(
        self, grace_period_seconds: float = 1.0
    ) -> None:
        tasks = {task for task in self._local_dispatch_tasks if not task.done()}
        if not tasks:
            self._local_dispatch_task = None
            self._local_dispatch_tasks.clear()
            return
        try:
            await asyncio.wait_for(
                self._local_dispatch_queue.join(),
                timeout=max(0.0, float(grace_period_seconds)),
            )
        except asyncio.TimeoutError:
            logger.warning(
                "local market-data dispatch did not drain before shutdown; Redis replay remains authoritative",
                extra={"aitos_extra": self.local_dispatch_snapshot()},
            )
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._local_dispatch_task = None
        self._local_dispatch_tasks.clear()
        # Undelivered fast-path items remain in Redis for normal consumer replay.
        while True:
            try:
                self._local_dispatch_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                self._local_dispatch_queue.task_done()

    @property
    def event_bus(self) -> EventBusProtocol:
        """Expose the transport for sibling durable consumers."""
        return self._event_bus

    async def publish(self, event: MarketEvent) -> None:
        channel = channel_for(event.event_type, event.market_type)
        payload = market_event_to_wire(event)
        # Production contract checkpoint. Findings are observed and classified;
        # the checkpoint does not silently discard traffic during rollout.
        try:
            from aitos.forensics.data_contract import (
                check_orderbook_payload,
                check_trade_payload,
            )
            from aitos.forensics.data_flow_hooks import (
                note_trace,
                record_error,
                record_input,
                record_output,
            )
            from aitos.forensics.data_flow_schema import DataIssueClass, PipelineStage

            symbol = str(event.symbol or "")
            record_input(
                PipelineStage.NORMALIZE.value,
                symbol=symbol,
                source_age_ms=event.source_age_seconds * 1000.0,
            )
            record_output(PipelineStage.NORMALIZE.value, symbol=symbol)
            note_trace(
                trace_id=event.trace_id,
                stage=PipelineStage.NORMALIZE.value,
                symbol=symbol,
                event_id=event.event_id,
                extra={"event_type": event.event_type.value},
            )
            result = None
            checked_payload = dict(event.payload)
            checked_payload.setdefault("symbol", event.symbol)
            if event.event_type == MarketEventType.TRADE:
                checked_payload.setdefault("T", event.event_time.timestamp() * 1000.0)
                result = check_trade_payload(
                    checked_payload, now_ms=time.time() * 1000.0
                )
            elif event.event_type in (
                MarketEventType.BOOK_SNAPSHOT,
                MarketEventType.BOOK_DELTA,
            ):
                result = check_orderbook_payload(checked_payload)
            if result is not None and not result.ok:
                record_error(
                    PipelineStage.NORMALIZE.value,
                    symbol=symbol,
                    issue=result.issue.value,
                )
                note_trace(
                    trace_id=event.trace_id,
                    stage=PipelineStage.NORMALIZE.value,
                    symbol=symbol,
                    event_id=event.event_id,
                    extra={
                        "contract_ok": False,
                        "issue": result.issue.value,
                        "detail": result.detail,
                    },
                )
            elif result is not None and result.issue != DataIssueClass.NONE:
                record_error(
                    PipelineStage.NORMALIZE.value,
                    symbol=symbol,
                    issue=result.issue.value,
                )
        except Exception:
            # Telemetry and validation must never interrupt the trading path.
            pass
        symbol = str(event.symbol or "")
        started = time.perf_counter()
        try:
            from aitos.forensics.data_flow_hooks import record_input
            from aitos.forensics.data_flow_schema import PipelineStage

            # Downstream of gateway drain: consumer-side ingress onto Redis stream.
            record_input(PipelineStage.REDIS_PUBLISH.value, symbol=symbol)
        except Exception:
            pass
        await self._event_bus.publish(
            Event(
                topic=channel,
                payload=payload,
                event_id=event.event_id,
                source_module="market-data-gateway",
                correlation_id=event.correlation_id,
                schema_version=event.schema_version,
            )
        )
        redis_latency_ms = (time.perf_counter() - started) * 1000.0
        try:
            from aitos.forensics.data_flow_hooks import note_trace, record_output
            from aitos.forensics.data_flow_schema import PipelineStage

            record_output(
                PipelineStage.REDIS_PUBLISH.value,
                symbol=symbol,
                latency_ms=redis_latency_ms,
            )
            note_trace(
                trace_id=event.trace_id,
                stage=PipelineStage.REDIS_PUBLISH.value,
                symbol=symbol,
                latency_ms=redis_latency_ms,
                event_id=event.event_id,
                extra={
                    "event_type": event.event_type.value,
                    "source": event.source.value,
                },
            )
        except Exception:
            pass
        self._queue_local_dispatch(event)

    async def publish_many(self, events: list[MarketEvent]) -> None:
        """Validate and publish a gateway batch through the transport pipeline."""
        if not events:
            return
        batch_publisher = getattr(self._event_bus, "publish_many", None)
        if not callable(batch_publisher):
            for event in events:
                await self.publish(event)
            return
        started = time.perf_counter()
        prepared: list[Event] = []
        for event in events:
            channel = channel_for(event.event_type, event.market_type)
            payload = market_event_to_wire(event)
            symbol = str(event.symbol or "")
            try:
                from aitos.forensics.data_contract import (
                    check_orderbook_payload,
                    check_trade_payload,
                )
                from aitos.forensics.data_flow_hooks import (
                    note_trace,
                    record_error,
                    record_input,
                    record_output,
                )
                from aitos.forensics.data_flow_schema import (
                    DataIssueClass,
                    PipelineStage,
                )

                record_input(
                    PipelineStage.NORMALIZE.value,
                    symbol=symbol,
                    source_age_ms=event.source_age_seconds * 1000.0,
                )
                record_output(PipelineStage.NORMALIZE.value, symbol=symbol)
                note_trace(
                    trace_id=event.trace_id,
                    stage=PipelineStage.NORMALIZE.value,
                    symbol=symbol,
                    event_id=event.event_id,
                    extra={"event_type": event.event_type.value},
                )
                checked_payload = dict(event.payload)
                checked_payload.setdefault("symbol", event.symbol)
                result = None
                if event.event_type == MarketEventType.TRADE:
                    checked_payload.setdefault(
                        "T", event.event_time.timestamp() * 1000.0
                    )
                    result = check_trade_payload(
                        checked_payload, now_ms=time.time() * 1000.0
                    )
                elif event.event_type in (
                    MarketEventType.BOOK_SNAPSHOT,
                    MarketEventType.BOOK_DELTA,
                ):
                    result = check_orderbook_payload(checked_payload)
                if result is not None and not result.ok:
                    record_error(
                        PipelineStage.NORMALIZE.value,
                        symbol=symbol,
                        issue=result.issue.value,
                    )
                    note_trace(
                        trace_id=event.trace_id,
                        stage=PipelineStage.NORMALIZE.value,
                        symbol=symbol,
                        event_id=event.event_id,
                        extra={
                            "contract_ok": False,
                            "issue": result.issue.value,
                            "detail": result.detail,
                        },
                    )
                elif result is not None and result.issue != DataIssueClass.NONE:
                    record_error(
                        PipelineStage.NORMALIZE.value,
                        symbol=symbol,
                        issue=result.issue.value,
                    )
            except Exception:
                pass
            try:
                from aitos.forensics.data_flow_hooks import record_input
                from aitos.forensics.data_flow_schema import PipelineStage

                record_input(PipelineStage.REDIS_PUBLISH.value, symbol=symbol)
            except Exception:
                pass
            prepared.append(
                Event(
                    topic=channel,
                    payload=payload,
                    event_id=event.event_id,
                    source_module="market-data-gateway",
                    correlation_id=event.correlation_id,
                    schema_version=event.schema_version,
                )
            )
        await batch_publisher(prepared)
        redis_latency_ms = (time.perf_counter() - started) * 1000.0
        for event in events:
            try:
                from aitos.forensics.data_flow_hooks import note_trace, record_output
                from aitos.forensics.data_flow_schema import PipelineStage

                symbol = str(event.symbol or "")
                record_output(
                    PipelineStage.REDIS_PUBLISH.value,
                    symbol=symbol,
                    latency_ms=redis_latency_ms,
                )
                note_trace(
                    trace_id=event.trace_id,
                    stage=PipelineStage.REDIS_PUBLISH.value,
                    symbol=symbol,
                    latency_ms=redis_latency_ms,
                    event_id=event.event_id,
                    extra={
                        "event_type": event.event_type.value,
                        "source": event.source.value,
                        "batch_size": len(events),
                    },
                )
            except Exception:
                pass
        for event in events:
            self._queue_local_dispatch(event)

    async def subscribe(
        self,
        event_type: MarketEventType,
        handler: MarketEventHandler,
        *,
        group: str,
        live_only: bool = True,
        market_type: str | None = None,
        max_in_flight: int = 1,
        recover_pending: bool = False,
        concurrency_class: str = "default",
        single_active_group: bool = False,
        serialize_handlers: bool | None = None,
    ) -> SubscriptionProtocol:
        if concurrency_class not in {"default", "critical"}:
            raise ValueError("concurrency_class must be 'default' or 'critical'")
        if (
            isinstance(max_in_flight, bool)
            or not isinstance(max_in_flight, int)
            or max_in_flight < 1
            or max_in_flight > 128
        ):
            raise ValueError("max_in_flight must be between 1 and 128")
        channel = channel_for(event_type, market_type)

        async def _handle(event: Event) -> Any:
            started = time.perf_counter()
            market_event = market_event_from_wire(event.payload)
            if event.delivery_context is not None:
                market_event = replace(
                    market_event, delivery_context=dict(event.delivery_context)
                )
            symbol = str(market_event.symbol or "")
            try:
                from aitos.forensics.data_flow_hooks import note_trace, record_input
                from aitos.forensics.data_flow_schema import PipelineStage

                record_input(PipelineStage.REDIS_CONSUMER.value, symbol=symbol)
                note_trace(
                    trace_id=market_event.trace_id,
                    stage=PipelineStage.REDIS_CONSUMER.value,
                    symbol=symbol,
                    event_id=market_event.event_id,
                    extra={
                        "event_type": market_event.event_type.value,
                        "source": market_event.source.value,
                    },
                )
            except Exception:
                pass
            try:
                result = await handler(market_event)
            except Exception:
                try:
                    from aitos.forensics.data_flow_hooks import record_error
                    from aitos.forensics.data_flow_schema import PipelineStage

                    record_error(
                        PipelineStage.REDIS_CONSUMER.value,
                        symbol=symbol,
                        issue="handler_error",
                    )
                except Exception:
                    pass
                raise
            try:
                from aitos.forensics.data_flow_hooks import record_output
                from aitos.forensics.data_flow_schema import PipelineStage

                consumer_latency_ms = (time.perf_counter() - started) * 1000.0
                record_output(
                    PipelineStage.REDIS_CONSUMER.value,
                    symbol=symbol,
                    latency_ms=consumer_latency_ms,
                )
                note_trace(
                    trace_id=market_event.trace_id,
                    stage=PipelineStage.REDIS_CONSUMER.value,
                    symbol=symbol,
                    latency_ms=consumer_latency_ms,
                    event_id=market_event.event_id,
                )
            except Exception:
                pass
            return result

        subscribe_kwargs: dict[str, Any] = {
            "group": group,
            "start_id": "$" if live_only else "0",
        }
        if max_in_flight > 1:
            subscribe_kwargs["max_in_flight"] = max_in_flight
        if recover_pending:
            subscribe_kwargs["recover_pending"] = True
        if concurrency_class != "default":
            subscribe_kwargs["concurrency_class"] = concurrency_class
        if single_active_group:
            subscribe_kwargs["single_active_group"] = True
        if serialize_handlers is not None:
            subscribe_kwargs["serialize_handlers"] = serialize_handlers
        return await self._event_bus.subscribe(channel, _handle, **subscribe_kwargs)
