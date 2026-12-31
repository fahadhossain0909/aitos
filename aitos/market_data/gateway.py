"""Canonical market-data gateway boundary."""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from aitos.logging_setup import get_logger

from .backpressure import BoundedMarketQueue
from .contracts import MarketEvent, MarketEventType, MarketSource
from .gateway_health import GatewayHealth

logger = get_logger("aitos.market_data.gateway")


class GatewayState(str, Enum):
    STOPPED = "stopped"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    DEGRADED = "degraded"
    RECONNECTING = "reconnecting"


@dataclass(frozen=True, slots=True)
class GatewayConfig:
    queue_capacity: int = 8192
    max_source_age_seconds: float = 15.0
    max_future_skew_seconds: float = 2.0
    max_queue_age_seconds: float = 10.0
    publish_timeout_seconds: float = 5.0
    backpressure_poll_seconds: float = 0.005
    publish_batch_size: int = 64
    publish_batch_window_seconds: float = 0.002


class MarketDataGateway:
    """Transport-independent gateway with freshness-first backpressure."""

    def __init__(
        self,
        venue: str,
        market_type: str,
        publisher: Any,
        config: GatewayConfig | None = None,
        transport_snapshot_provider: Any | None = None,
    ) -> None:
        self.config = config or GatewayConfig()
        self.queue = BoundedMarketQueue[MarketEvent](self.config.queue_capacity)
        self.health = GatewayHealth(venue, market_type)
        self.state = GatewayState.STOPPED
        self._publisher = publisher
        publisher_owner = getattr(publisher, "__self__", None)
        self._batch_publisher = getattr(publisher_owner, "publish_many", None)
        self._drain_lock = asyncio.Lock()
        self._transport_snapshot_provider = transport_snapshot_provider
        self._publisher_latency_samples_ms: deque[float] = deque(maxlen=2048)
        self._publisher_slow_operations = 0
        self._queue_enqueued_monotonic: OrderedDict[int, float] = OrderedDict()
        self._queue_wait_samples_ms: deque[float] = deque(maxlen=2048)
        self._batch_fill_samples_ms: deque[float] = deque(maxlen=2048)
        self._publish_retry_batch: deque[MarketEvent] = deque()
        self._latency_summary_cache_at = 0.0
        self._latency_summary_cache: dict[str, dict[str, float | int | None]] | None = (
            None
        )

    def begin_connect(self) -> None:
        self.state = GatewayState.CONNECTING
        self.health.connected = False
        self.health.degraded = False

    def mark_connected(self) -> None:
        self.health.connected = True
        # Clear only stale-feed degradation after the rolling window recovers.
        # Other transport/sequence errors must remain visible.
        stale_ratio = self.health.stale_event_ratio_60s
        if stale_ratio >= 0.10:
            self.health.degraded = True
        elif self.health.last_error_stage == "stale_websocket":
            self.health.degraded = False
        self.state = (
            GatewayState.DEGRADED if self.health.degraded else GatewayState.CONNECTED
        )

    def mark_reconnecting(self) -> None:
        self.state = GatewayState.RECONNECTING
        self.health.reconnect()

    def stop(self) -> None:
        self.state = GatewayState.STOPPED
        self.health.connected = False

    @staticmethod
    def _source_freshness_age_seconds(event: MarketEvent) -> float:
        """Return the wall-clock age of the exchange event itself."""
        return (datetime.now(timezone.utc) - event.event_time).total_seconds()

    def _data_flow_symbol(self, event: MarketEvent) -> str:
        return str(getattr(event, "symbol", "") or "")

    def _validate_event(self, event: MarketEvent) -> bool:
        now = datetime.now(timezone.utc)
        age = (now - event.event_time).total_seconds()
        stale_websocket = (
            event.source == MarketSource.WEBSOCKET
            and age > self.config.max_source_age_seconds
        )
        self.health.record_event(event.event_time, stale=stale_websocket)
        symbol = self._data_flow_symbol(event)
        ingest_delay_ms = max(
            0.0, (event.ingest_time - event.event_time).total_seconds() * 1000.0
        )
        post_ingest_age_ms = max(
            0.0,
            (now - event.ingest_time).total_seconds() * 1000.0,
        )
        stage_timestamps = event.stage_timestamps or {}
        frame_received_monotonic = stage_timestamps.get("ws_frame_received_monotonic")
        decode_started_monotonic = stage_timestamps.get("ws_decode_started_monotonic")
        decode_completed_monotonic = stage_timestamps.get(
            "ws_decode_completed_monotonic"
        )
        normalized_monotonic = stage_timestamps.get("event_normalized_monotonic")
        frame_received_epoch_ms = stage_timestamps.get("ws_frame_received_epoch_ms")
        now_monotonic = time.monotonic()
        source_to_receive_ms = (
            frame_received_epoch_ms - event.event_time.timestamp() * 1000.0
            if isinstance(frame_received_epoch_ms, (int, float))
            else None
        )
        receive_to_gateway_ms = (
            max(0.0, now_monotonic - frame_received_monotonic) * 1000.0
            if isinstance(frame_received_monotonic, (int, float))
            else None
        )
        decode_duration_ms = (
            max(0.0, decode_completed_monotonic - decode_started_monotonic) * 1000.0
            if isinstance(decode_started_monotonic, (int, float))
            and isinstance(decode_completed_monotonic, (int, float))
            else None
        )
        normalize_duration_ms = (
            max(0.0, normalized_monotonic - decode_completed_monotonic) * 1000.0
            if isinstance(normalized_monotonic, (int, float))
            and isinstance(decode_completed_monotonic, (int, float))
            else None
        )
        try:
            from aitos.forensics.data_flow_hooks import note_trace, record_input
            from aitos.forensics.data_flow_schema import PipelineStage

            record_input(
                PipelineStage.GATEWAY_QUEUE.value,
                symbol=symbol,
                source_age_ms=age * 1000.0,
            )
            note_trace(
                trace_id=event.trace_id,
                stage=PipelineStage.GATEWAY_QUEUE.value,
                symbol=symbol,
                event_id=event.event_id,
                extra={
                    "phase": "ingress",
                    "event_age_ms": age * 1000.0,
                    "source_to_receive_ms": source_to_receive_ms,
                    "receive_to_gateway_ms": receive_to_gateway_ms,
                    "websocket_decode_ms": decode_duration_ms,
                    "decode_to_normalize_ms": normalize_duration_ms,
                    "source_to_ingest_ms": ingest_delay_ms,
                    "ingest_to_gateway_ms": post_ingest_age_ms,
                },
            )
        except Exception:
            pass
        # Binance kline events use candle close_time, which is expected to be
        # ahead of wall-clock time while the candle is still forming. All other
        # exchange event timestamps must remain within the measured clock-skew
        # tolerance; clamping negative ages to zero would make bad timestamps
        # look fresh.
        future_skew_limit = max(0.0, self.config.max_future_skew_seconds)
        if event.event_type != MarketEventType.KLINE and age < -future_skew_limit:
            future_skew = -age
            self.health.record_reject(
                "future_timestamp",
                f"source timestamp {future_skew:.3f}s ahead of clock exceeds "
                f"{future_skew_limit:.3f}s tolerance",
            )
            self.state = GatewayState.DEGRADED
            self.health.degraded = True
            return False
        if (
            event.source == MarketSource.WEBSOCKET
            and age > self.config.max_source_age_seconds
        ):
            self.health.record_reject(
                "stale_websocket", f"source age {age:.3f}s exceeded limit"
            )
            self.state = GatewayState.DEGRADED
            try:
                from aitos.forensics.data_flow_hooks import record_drop
                from aitos.forensics.data_flow_schema import (
                    DataIssueClass,
                    PipelineStage,
                )

                record_drop(
                    PipelineStage.GATEWAY_QUEUE.value,
                    symbol=symbol,
                    issue=DataIssueClass.STALE.value,
                )
            except Exception:
                pass
            return False
        if event.source == MarketSource.REST and event.event_type not in {
            # These channels are intentionally REST-polled by the auxiliary
            # adapter; they are not substitutes for a failed live WebSocket.
            MarketEventType.OPEN_INTEREST,
            MarketEventType.INSTRUMENT,
        }:
            self.health.record_error("rest_fallback", "REST fallback source is active")
            if self.state == GatewayState.CONNECTED:
                self.state = GatewayState.DEGRADED
        return True

    def _accept_latest(self, event: MarketEvent) -> bool:
        replaced_before = self.queue.stats.replaced_oldest
        sequence_critical = event.event_type in {
            MarketEventType.BOOK_DELTA,
            MarketEventType.BOOK_SNAPSHOT,
        }
        can_replace = lambda queued: queued.event_type not in {
            MarketEventType.BOOK_DELTA,
            MarketEventType.BOOK_SNAPSHOT,
        }
        if event.event_type == MarketEventType.TICKER:
            accepted = self.queue.put_coalesced_nowait(
                event,
                key=lambda queued: str(queued.symbol or "").upper(),
                can_replace=can_replace,
            )
        else:
            accepted = self.queue.put_latest_nowait(
                event,
                can_replace=can_replace,
                indexed_only=True,
            )
        if accepted:
            self.health.record_accept()
            symbol = self._data_flow_symbol(event)
            # Keep enqueue metadata bounded even when coalescing/overflow evicts
            # queued events before the drain owner can consume them.
            self._queue_enqueued_monotonic[id(event)] = time.monotonic()
            self._queue_enqueued_monotonic.move_to_end(id(event))
            max_metadata = max(self.config.queue_capacity * 2, 128)
            while len(self._queue_enqueued_monotonic) > max_metadata:
                self._queue_enqueued_monotonic.popitem(last=False)
            try:
                from aitos.forensics.data_flow_hooks import record_input

                record_input("gateway_event_queue_wait", symbol=symbol)
            except Exception:
                pass
            try:
                from aitos.forensics.data_flow_hooks import (
                    note_trace,
                    record_output,
                    set_queue,
                )
                from aitos.forensics.data_flow_schema import PipelineStage

                record_output(PipelineStage.GATEWAY_QUEUE.value, symbol=symbol)
                note_trace(
                    trace_id=event.trace_id,
                    stage=PipelineStage.GATEWAY_QUEUE.value,
                    symbol=symbol,
                    event_id=event.event_id,
                    extra={"phase": "enqueued"},
                )
                qsnap = self.queue.snapshot()
                depth = int(qsnap.get("depth", qsnap.get("size", 0)) or 0)
                set_queue(PipelineStage.GATEWAY_QUEUE.value, depth=depth, symbol=symbol)
            except Exception:
                pass
            if self.queue.stats.replaced_oldest > replaced_before:
                self.health.backpressure_events += 1
                self.health.dropped_events += 1
                try:
                    from aitos.forensics.data_flow_hooks import record_drop
                    from aitos.forensics.data_flow_schema import (
                        DataIssueClass,
                        PipelineStage,
                    )

                    record_drop(
                        PipelineStage.GATEWAY_QUEUE.value,
                        symbol=self._data_flow_symbol(event),
                        issue=DataIssueClass.DROPPED_BACKPRESSURE.value,
                    )
                except Exception:
                    pass
            return True
        if sequence_critical:
            # A dropped sequence-critical event invalidates incremental book
            # continuity. Mark the gateway degraded so downstream recovery can
            # request a fresh snapshot; never evict an older book delta to hide it.
            self.state = GatewayState.DEGRADED
            self.health.degraded = True
            self.health.record_reject(
                "orderbook_queue_saturated",
                "sequence-critical event rejected; order-book resynchronization required",
            )
        self.health.record_freshness_drop("unable to enqueue newest market event")
        try:
            from aitos.forensics.data_flow_hooks import record_drop
            from aitos.forensics.data_flow_schema import DataIssueClass, PipelineStage

            record_drop(
                PipelineStage.GATEWAY_QUEUE.value,
                symbol=self._data_flow_symbol(event),
                issue=DataIssueClass.DROPPED_BACKPRESSURE.value,
            )
        except Exception:
            pass
        return False

    def accept(self, event: MarketEvent) -> bool:
        """Accept synchronously without allowing an old queue to stall live data."""
        if not self._validate_event(event):
            return False
        return self._accept_latest(event)

    async def accept_async(self, event: MarketEvent) -> bool:
        """Accept immediately; replace old queued data instead of waiting."""
        if not self._validate_event(event):
            return False
        return self._accept_latest(event)

    def _stopped_for_accept(self) -> bool:
        return self.state is GatewayState.STOPPED

    @staticmethod
    def _queue_age_seconds(event: MarketEvent) -> float:
        return max(
            0.0, (datetime.now(timezone.utc) - event.ingest_time).total_seconds()
        )

    def _record_drain_stage(self, stage: str, started: float) -> None:
        recorder = getattr(self, "record_drain_stage", None)
        if recorder is not None:
            try:
                recorder(stage, (time.perf_counter() - started) * 1000)
            except Exception:
                pass

    def _record_event_queue_wait(self, event: MarketEvent) -> None:
        enqueued_at = self._queue_enqueued_monotonic.get(id(event))
        if enqueued_at is None:
            return
        latency_ms = max(0.0, time.monotonic() - enqueued_at) * 1000.0
        self._queue_wait_samples_ms.append(latency_ms)
        try:
            from aitos.forensics.data_flow_hooks import note_trace, record_output

            symbol = self._data_flow_symbol(event)
            record_output(
                "gateway_event_queue_wait", symbol=symbol, latency_ms=latency_ms
            )
            note_trace(
                trace_id=event.trace_id,
                stage="gateway_event_queue_wait",
                symbol=symbol,
                event_id=event.event_id,
                latency_ms=latency_ms,
                extra={"queue_depth_after_dequeue": self.queue.qsize()},
            )
        except Exception:
            pass

    def _remember_publish_retry_batch(self, events: list[MarketEvent]) -> None:
        """Keep at most one bounded failed batch ahead of newly-ingested events."""
        limit = max(1, self.config.publish_batch_size)
        if len(events) > limit:
            raise ValueError(
                f"publish retry batch exceeds configured bound: {len(events)} > {limit}"
            )
        self._publish_retry_batch = deque(events)
        enqueued_at = time.monotonic()
        for event in events:
            self._queue_enqueued_monotonic.setdefault(id(event), enqueued_at)
            self._queue_enqueued_monotonic.move_to_end(id(event))
        max_metadata = max(self.config.queue_capacity * 2, limit, 128)
        while len(self._queue_enqueued_monotonic) > max_metadata:
            self._queue_enqueued_monotonic.popitem(last=False)

    async def drain_once(self) -> bool:
        """Serialize bounded queue drains to preserve FIFO publication order."""
        async with self._drain_lock:
            return await self._drain_once_locked()

    async def _drain_once_locked(self) -> bool:
        """Publish one bounded batch, retrying failed events before newer frames."""
        queue_started = time.perf_counter()
        from_retry = bool(self._publish_retry_batch)
        events: list[MarketEvent] = (
            list(self._publish_retry_batch) if from_retry else []
        )
        if from_retry:
            self._record_drain_stage("queue_get", queue_started)
        else:
            try:
                # The hot path normally has queued market data already. Avoid
                # allocating a wait_for task for every non-empty drain; retain
                # the bounded wait only when the queue is actually empty.
                first = self.queue.get_nowait()
            except asyncio.QueueEmpty:
                try:
                    first = await asyncio.wait_for(self.queue.get(), timeout=0.01)
                except asyncio.TimeoutError:
                    return False
                except asyncio.CancelledError:
                    raise
            events.append(first)
            self._record_event_queue_wait(first)
            self._record_drain_stage("queue_get", queue_started)
            batch_fill_started = time.perf_counter()
            batch_limit = max(1, self.config.publish_batch_size)
            # A tiny bounded coalescing window allows adjacent frames to share a
            # Redis pipeline without imposing a meaningful market-data delay.
            window_seconds = max(0.0, self.config.publish_batch_window_seconds)
            deadline = asyncio.get_running_loop().time() + window_seconds
            try:
                while len(events) < batch_limit:
                    try:
                        next_event = self.queue.get_nowait()
                        events.append(next_event)
                        self._record_event_queue_wait(next_event)
                        continue
                    except asyncio.QueueEmpty:
                        remaining = deadline - asyncio.get_running_loop().time()
                        if remaining <= 0:
                            break
                    try:
                        next_event = await asyncio.wait_for(
                            self.queue.get(), timeout=remaining
                        )
                        events.append(next_event)
                        self._record_event_queue_wait(next_event)
                    except asyncio.TimeoutError:
                        break
            except asyncio.CancelledError:
                self._remember_publish_retry_batch(events)
                raise
            batch_fill_ms = max(0.0, time.perf_counter() - batch_fill_started) * 1000.0
            self._batch_fill_samples_ms.append(batch_fill_ms)
            self._record_drain_stage("batch_fill", batch_fill_started)
            try:
                from aitos.forensics.data_flow_hooks import record_input, record_output

                record_input("gateway_batch_fill")
                record_output("gateway_batch_fill", latency_ms=batch_fill_ms)
            except Exception:
                pass

        publishable: list[MarketEvent] = []
        for event in events:
            symbol = self._data_flow_symbol(event)
            try:
                from aitos.forensics.data_flow_hooks import record_input
                from aitos.forensics.data_flow_schema import PipelineStage

                record_input(PipelineStage.REDIS_PUBLISH.value, symbol=symbol)
            except Exception:
                pass
            age_started = time.perf_counter()
            queue_age = self._queue_age_seconds(event)
            self._record_drain_stage("queue_age_check", age_started)
            if queue_age > self.config.max_queue_age_seconds:
                self.health.record_freshness_drop(
                    f"queued market event age {queue_age:.3f}s exceeded "
                    f"{self.config.max_queue_age_seconds:.3f}s"
                )
                try:
                    from aitos.forensics.data_flow_hooks import record_drop
                    from aitos.forensics.data_flow_schema import (
                        DataIssueClass,
                        PipelineStage,
                    )

                    record_drop(
                        PipelineStage.REDIS_PUBLISH.value,
                        symbol=symbol,
                        issue=DataIssueClass.STALE.value,
                    )
                except Exception:
                    pass
                continue
            publishable.append(event)

        # Hold the queue's unfinished-task accounting while events live in the
        # retry buffer. A new ingress batch cannot overtake an ambiguous XADD.
        self._remember_publish_retry_batch(publishable)
        try:
            if not publishable:
                return False
            publish_started = time.perf_counter()
            try:
                if self._batch_publisher is not None and len(publishable) > 1:
                    await asyncio.wait_for(
                        self._batch_publisher(publishable),
                        timeout=self.config.publish_timeout_seconds,
                    )
                else:
                    for event in publishable:
                        await asyncio.wait_for(
                            self._publisher(event),
                            timeout=self.config.publish_timeout_seconds,
                        )
            except asyncio.CancelledError:
                # A cancelled Redis await has an unknown XADD outcome. Keep the
                # original IDs; downstream idempotency handles ambiguous ACKs.
                self._remember_publish_retry_batch(publishable)
                raise
            except Exception as exc:
                self._remember_publish_retry_batch(publishable)
                for event in publishable:
                    symbol = self._data_flow_symbol(event)
                    self.health.record_publish_error(str(exc))
                    try:
                        from aitos.forensics.data_flow_hooks import record_error
                        from aitos.forensics.data_flow_schema import PipelineStage

                        record_error(
                            PipelineStage.REDIS_PUBLISH.value,
                            symbol=symbol,
                            issue="publish_error",
                        )
                    except Exception:
                        pass
                self.state = GatewayState.DEGRADED
                logger.warning(
                    "gateway batch publish failed",
                    extra={
                        "aitos_extra": {
                            "stage": "gateway_publish_error",
                            "error": str(exc),
                            "error_type": type(exc).__name__,
                            "batch_size": len(publishable),
                            "retry_buffered_events": len(self._publish_retry_batch),
                            "retry_buffer_capacity": max(
                                1, self.config.publish_batch_size
                            ),
                            "dropped_events": 0,
                        }
                    },
                )
                raise
            else:
                self._publish_retry_batch.clear()
            finally:
                publisher_latency_ms = (time.perf_counter() - publish_started) * 1000.0
                self._publisher_latency_samples_ms.append(publisher_latency_ms)
                if publisher_latency_ms > 100.0:
                    self._publisher_slow_operations += 1
                self._record_drain_stage("publisher", publish_started)
            latency_ms = (time.perf_counter() - queue_started) * 1000.0
            for event in publishable:
                self.health.record_publish()
                try:
                    from aitos.forensics.data_flow_hooks import (
                        note_trace,
                        record_output,
                    )
                    from aitos.forensics.data_flow_schema import PipelineStage

                    symbol = self._data_flow_symbol(event)
                    record_output(
                        PipelineStage.REDIS_PUBLISH.value,
                        symbol=symbol,
                        latency_ms=latency_ms,
                    )
                    note_trace(
                        trace_id=getattr(event, "trace_id", None),
                        stage=PipelineStage.REDIS_PUBLISH.value,
                        symbol=symbol,
                        latency_ms=latency_ms,
                        event_id=event.event_id,
                        extra={"phase": "gateway_drain_to_publish"},
                    )
                except Exception:
                    pass
            return True
        finally:
            pending_retry_ids = {id(event) for event in self._publish_retry_batch}
            task_started = time.perf_counter()
            for event in events:
                if id(event) not in pending_retry_ids:
                    self.queue.task_done()
                    self._queue_enqueued_monotonic.pop(id(event), None)
            self._record_drain_stage("queue_task_done", task_started)

    @staticmethod
    def _latency_summary(samples: deque[float]) -> dict[str, float | int | None]:
        if not samples:
            return {
                "count": 0,
                "p50_ms": None,
                "p95_ms": None,
                "avg_ms": None,
                "max_ms": None,
            }
        ordered = sorted(samples)

        def percentile(fraction: float) -> float:
            index = max(
                0, min(len(ordered) - 1, int((len(ordered) - 1) * fraction + 0.5))
            )
            return ordered[index]

        return {
            "count": len(ordered),
            "p50_ms": round(percentile(0.50), 3),
            "p95_ms": round(percentile(0.95), 3),
            "avg_ms": round(sum(ordered) / len(ordered), 3),
            "max_ms": round(ordered[-1], 3),
        }

    def _latency_summaries(self) -> dict[str, dict[str, float | int | None]]:
        """Cache percentile sorting briefly so health snapshots do not sort per call."""
        now = time.monotonic()
        cached = self._latency_summary_cache
        if cached is not None and now - self._latency_summary_cache_at < 1.0:
            return cached
        summaries = {
            "publisher": self._latency_summary(self._publisher_latency_samples_ms),
            "queue_wait": self._latency_summary(self._queue_wait_samples_ms),
            "batch_fill": self._latency_summary(self._batch_fill_samples_ms),
        }
        self._latency_summary_cache_at = now
        self._latency_summary_cache = summaries
        return summaries

    def snapshot(self) -> dict[str, object]:
        summaries = self._latency_summaries()
        snapshot: dict[str, object] = {
            "state": self.state.value,
            "publisher_latency": {
                **summaries["publisher"],
                "slow_operations_over_100ms": self._publisher_slow_operations,
                "slow_threshold_ms": 100.0,
                "measurement": "one gateway publish call; may contain a multi-event batch",
            },
            "queue_wait_latency": dict(summaries["queue_wait"]),
            "batch_fill_latency": dict(summaries["batch_fill"]),
            "queue_wait_metadata_pending": len(self._queue_enqueued_monotonic),
            "queue": self.queue.snapshot(),
            "publish_retry": {
                "depth": len(self._publish_retry_batch),
                "capacity": max(1, self.config.publish_batch_size),
            },
            "health": self.health.snapshot(),
            "freshness_policy": {
                "max_queue_age_seconds": self.config.max_queue_age_seconds,
                "publish_timeout_seconds": self.config.publish_timeout_seconds,
                "publish_batch_size": self.config.publish_batch_size,
                "overflow": "replace_oldest_with_newest",
                "failed_publish": "bounded_retry_batch_before_new_events",
            },
        }
        if self._transport_snapshot_provider is not None:
            try:
                snapshot["transport"] = self._transport_snapshot_provider()
            except Exception as exc:
                snapshot["transport"] = {
                    "state": "telemetry_error",
                    "error_type": type(exc).__name__,
                    "error": str(exc)[:500],
                }
        return snapshot
