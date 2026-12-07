"""Event Bus — decoupled, ordered, at-least-once event transport."""

from __future__ import annotations

import asyncio
import fnmatch
import os
import time
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from aitos.core.contracts import (
    AITOSModule,
    Event,
    EventPriority,
    EventResponse,
    HealthStatus,
    ModuleStatus,
)
from aitos.core.exceptions import EventSchemaValidationError, ModuleNotInitializedError
from aitos.logging_setup import get_logger

logger = get_logger("aitos.eventbus")

EventHandler = Callable[[Event], Awaitable[EventResponse | None]]

DLQ_STREAM = "stream:dlq"
MAX_DELIVERY_ATTEMPTS = 5
POLL_INTERVAL_SECONDS = 0.15
CONSUMER_BLOCK_MS = 100
CONSUMER_BATCH_SIZE = 100
PENDING_RECLAIM_IDLE_MS = 15_000
PENDING_RECLAIM_BATCH_SIZE = 100
# Bound recovery work to two XAUTOCLAIM round-trips per consumer cycle. The
# saved cursor resumes on the next cycle, so large PELs still drain fairly while
# a transient Redis stall cannot monopolize the loop with a 1,000-entry sweep.
PENDING_RECLAIM_MAX_PAGES = 2
REDIS_HEALTH_PING_TIMEOUT_SECONDS = 0.75
LIVE_CONSUMER_CLEANUP_IDLE_MS = 60_000
MAX_EVENTBUS_IN_FLIGHT = 32

STREAM_MAXLEN_DEFAULTS = {
    "intelligence.events.normalized": 25_000,
    "market.trade": 25_000,
    "market.book.delta": 25_000,
    "market.book.snapshot": 5_000,
    "market.ticker": 10_000,
    "market.funding": 5_000,
    "market.open_interest": 10_000,
    "market.liquidation": 25_000,
    "market.options": 10_000,
    "market.instrument": 2_000,
    "market.trade.": 25_000,
    "market.orderbook.": 25_000,
    "market.liquidity.": 100_000,
    "market.live_state.": 25_000,
}


def _stream_key(topic: str) -> str:
    return f"stream:{topic}"


def _normalize_fields(fields: dict[Any, Any]) -> dict[str, Any]:
    """Decode bytes keys and values to ``str``.

    The bus is handed a client created without ``decode_responses=True``, so
    stream entries arrive with ``bytes`` keys and values. Retry bookkeeping
    looked ``_delivery_attempts`` up with a ``str`` key, missed every time, and
    pinned the attempt counter at 1: the failed event was re-published forever
    instead of ever reaching the DLQ. Normalizing first also stops ``dict(fields)``
    from carrying both a ``bytes`` and a ``str`` copy of the same field.
    """

    def _s(value: Any) -> Any:
        return value.decode() if isinstance(value, (bytes, bytearray)) else value

    return {_s(key): _s(value) for key, value in fields.items()}


def _stream_maxlen(topic: str) -> int | None:
    for prefix, default in sorted(
        STREAM_MAXLEN_DEFAULTS.items(), key=lambda item: -len(item[0])
    ):
        if (
            topic == prefix
            or topic.startswith(prefix + ".")
            or topic.startswith(prefix)
        ):
            env_name = "REDIS_STREAM_MAXLEN_" + prefix.replace(".", "_").upper().rstrip(
                "_"
            )
            raw_value = os.getenv(env_name)
            if raw_value is None:
                return default
            try:
                value = int(raw_value)
            except ValueError:
                logger.warning(
                    "Invalid %s=%r; using default %d", env_name, raw_value, default
                )
                return default
            if value < 1:
                logger.warning(
                    "Invalid %s=%r; using default %d", env_name, raw_value, default
                )
                return default
            return value
    return None


def validate_event_schema(event: Event) -> None:
    if not event.topic or not isinstance(event.topic, str):
        raise EventSchemaValidationError("Event.topic must be a non-empty string")
    if not isinstance(event.payload, dict):
        raise EventSchemaValidationError("Event.payload must be a dict")


@dataclass
class Subscription:
    topic_pattern: str
    group: str
    consumer: str
    _task: asyncio.Task

    def cancel(self) -> None:
        self._task.cancel()


class EventBus(AITOSModule):
    """Redis Streams backed implementation of the AITOS Event Bus contract."""

    def __init__(self, redis_client: Any, module_id: str = "event-bus") -> None:
        self._redis = redis_client
        self._module_id = module_id
        self._initialized = False
        self._started_at: float | None = None
        self._last_event_time: str | None = None
        self._last_consumed_at: str | None = None
        self._last_acked_at: str | None = None
        self._last_error: str | None = None
        self._known_topics: set[str] = set()
        self._ensured_groups: set[tuple[str, str]] = set()
        self._pending_reclaim_cursors: dict[tuple[str, str, str], str] = {}
        self._subscriptions: list[Subscription] = []
        self._pending_replies: dict[str, asyncio.Future] = {}
        self._published_events = 0
        self._consumed_events = 0
        self._acked_events = 0
        self._handler_failures = 0
        self._retry_events = 0
        self._dlq_events = 0
        self._group_create_busy = 0
        self._publish_latency_samples_ms: deque[float] = deque(maxlen=2048)
        self._publish_prepare_samples_ms: deque[float] = deque(maxlen=2048)
        self._publish_enqueue_samples_ms: deque[float] = deque(maxlen=2048)
        self._publish_execute_samples_ms: deque[float] = deque(maxlen=2048)
        self._publish_retry_samples_ms: deque[float] = deque(maxlen=2048)
        self._publish_batch_sizes: deque[int] = deque(maxlen=2048)
        self._consumer_read_samples_ms: deque[float] = deque(maxlen=2048)
        self._consumer_semaphore_wait_samples_ms: deque[float] = deque(maxlen=2048)
        self._consumer_handler_samples_ms: deque[float] = deque(maxlen=2048)
        self._consumer_handler_completion_samples_ms: deque[float] = deque(maxlen=2048)
        self._consumer_ack_samples_ms: deque[float] = deque(maxlen=2048)
        self._consumer_batch_sizes: deque[int] = deque(maxlen=2048)

    @property
    def module_id(self) -> str:
        return self._module_id

    @property
    def version(self) -> str:
        return "1.0.0"

    async def initialize(self, config: dict[str, Any]) -> None:
        if self._initialized:
            return
        await self._redis.ping()
        self._initialized = True
        self._started_at = time.monotonic()
        logger.info("EventBus initialized")

    async def health_check(self) -> HealthStatus:
        start = time.monotonic()
        try:
            await asyncio.wait_for(
                self._redis.ping(), timeout=REDIS_HEALTH_PING_TIMEOUT_SECONDS
            )
            latency_ms = (time.monotonic() - start) * 1000
            status = ModuleStatus.HEALTHY
        except Exception as exc:
            latency_ms = (time.monotonic() - start) * 1000
            status = ModuleStatus.UNHEALTHY
            self._last_error = str(exc)[:500]
            logger.error("EventBus health check failed: %s", exc)
        return HealthStatus(
            module_id=self.module_id,
            status=status,
            latency_ms=latency_ms,
            last_event_time=self._last_event_time,
            details={
                "known_topics": sorted(self._known_topics),
                "published_events": self._published_events,
                "consumed_events": self._consumed_events,
                "acked_events": self._acked_events,
                "handler_failures": self._handler_failures,
                "retry_events": self._retry_events,
                "dlq_events": self._dlq_events,
                "group_create_busy": self._group_create_busy,
                "last_consumed_at": self._last_consumed_at,
                "last_acked_at": self._last_acked_at,
                "last_error": self._last_error,
                "health_ping_timeout_seconds": REDIS_HEALTH_PING_TIMEOUT_SECONDS,
                "consumer": {
                    "read_latency": self._sample_summary(
                        self._consumer_read_samples_ms
                    ),
                    "semaphore_wait": self._sample_summary(
                        self._consumer_semaphore_wait_samples_ms
                    ),
                    "handler_latency": self._sample_summary(
                        self._consumer_handler_samples_ms
                    ),
                    "ack_latency": self._sample_summary(self._consumer_ack_samples_ms),
                    "batch_size": self._sample_summary(self._consumer_batch_sizes),
                },
                "publisher": {
                    "pipeline_supported": callable(
                        getattr(self._redis, "pipeline", None)
                    ),
                    "batch_size": self._sample_summary(self._publish_batch_sizes),
                    "total_latency": self._sample_summary(
                        self._publish_latency_samples_ms
                    ),
                    "prepare_latency": self._sample_summary(
                        self._publish_prepare_samples_ms
                    ),
                    "pipeline_enqueue_latency": self._sample_summary(
                        self._publish_enqueue_samples_ms
                    ),
                    "redis_execute_latency": self._sample_summary(
                        self._publish_execute_samples_ms
                    ),
                    "retry_latency": self._sample_summary(
                        self._publish_retry_samples_ms
                    ),
                },
            },
        )

    async def queue_lag_seconds(self, *, max_groups: int = 8) -> float | None:
        """Return the oldest observable unread/pending age across active groups.

        Redis 7 XINFO GROUPS exposes lag and last-delivered-id. For a group with
        unread entries, the first entry after last-delivered-id gives the oldest
        unread event's enqueue timestamp. XPENDING supplements this with
        delivery-idle age for already delivered but unacked entries.
        Work is bounded to max_groups, 100 pending entries/group, and one unread
        XRANGE entry/group. Unsupported server/client capabilities return None.
        """
        if (
            isinstance(max_groups, bool)
            or not isinstance(max_groups, int)
            or max_groups < 1
        ):
            raise ValueError("max_groups must be a positive integer")
        pairs: set[tuple[str, str]] = set()
        for subscription in self._subscriptions:
            for topic in self._known_topics:
                if fnmatch.fnmatch(topic, subscription.topic_pattern):
                    pairs.add((_stream_key(topic), subscription.group))
                    if len(pairs) >= max_groups:
                        break
            if len(pairs) >= max_groups:
                break
        if not pairs:
            return None

        now_ms = int(time.time() * 1000)
        max_age_ms = 0
        observed_groups = 0
        for stream_key, group in pairs:
            try:
                groups = await self._redis.xinfo_groups(stream_key)
                group_info = next(
                    (
                        item
                        for item in groups
                        if item.get("name", item.get(b"name"))
                        in (group, group.encode())
                    ),
                    None,
                )
                if group_info is None:
                    continue
                observed_groups += 1
                lag = group_info.get("lag", group_info.get(b"lag"))
                last_id = group_info.get(
                    "last-delivered-id", group_info.get(b"last-delivered-id")
                )
                if (lag is None or int(lag) > 0) and last_id is not None:
                    last_id_text = (
                        last_id.decode() if isinstance(last_id, bytes) else str(last_id)
                    )
                    unread = await self._redis.xrange(
                        stream_key, min=f"({last_id_text}", max="+", count=1
                    )
                    if unread:
                        entry_id = unread[0][0]
                        entry_id_text = (
                            entry_id.decode()
                            if isinstance(entry_id, bytes)
                            else str(entry_id)
                        )
                        event_time_ms = int(entry_id_text.split("-", 1)[0])
                        max_age_ms = max(max_age_ms, now_ms - event_time_ms)

                pending = await self._redis.xpending_range(
                    stream_key, group, min="-", max="+", count=100
                )
                for entry in pending or ():
                    idle_ms = entry.get(
                        "time_since_delivered", entry.get(b"time_since_delivered")
                    )
                    if idle_ms is not None:
                        max_age_ms = max(max_age_ms, int(idle_ms))
            except (AttributeError, NotImplementedError):
                return None
            except (TypeError, ValueError, OverflowError, KeyError, IndexError) as exc:
                self._last_error = str(exc)[:500]
                logger.debug(
                    "queue pressure sample unavailable",
                    extra={
                        "aitos_extra": {
                            "stream": stream_key,
                            "group": group,
                            "error": str(exc),
                        }
                    },
                )
                return None
            except Exception as exc:
                self._last_error = str(exc)[:500]
                logger.debug(
                    "queue pressure sample unavailable",
                    extra={
                        "aitos_extra": {
                            "stream": stream_key,
                            "group": group,
                            "error": str(exc),
                        }
                    },
                )
                return None
        return max(0, max_age_ms) / 1000.0 if observed_groups else None

    async def queue_pressure_snapshot(
        self, *, max_groups: int = 8
    ) -> dict[str, Any] | None:
        """Sample bounded unread lag and PEL pressure for subscribed groups."""
        if (
            isinstance(max_groups, bool)
            or not isinstance(max_groups, int)
            or max_groups < 1
        ):
            raise ValueError("max_groups must be a positive integer")
        pairs: set[tuple[str, str]] = set()
        for subscription in self._subscriptions:
            for topic in self._known_topics:
                if fnmatch.fnmatch(topic, subscription.topic_pattern):
                    pairs.add((_stream_key(topic), subscription.group))
                    if len(pairs) >= max_groups:
                        break
            if len(pairs) >= max_groups:
                break
        if not pairs:
            return None

        now_ms = int(time.time() * 1000)
        groups_observed = 0
        unread_count = 0
        unread_count_exact = True
        pending_count = 0
        pending_count_exact = True
        oldest_unread_ms = 0
        oldest_pending_idle_ms = 0
        for stream_key, group in pairs:
            try:
                groups = await self._redis.xinfo_groups(stream_key)
                group_info = next(
                    (
                        item
                        for item in groups
                        if item.get("name", item.get(b"name"))
                        in (group, group.encode())
                    ),
                    None,
                )
                if group_info is None:
                    continue
                groups_observed += 1
                lag = group_info.get("lag", group_info.get(b"lag"))
                if lag is None:
                    unread_count_exact = False
                else:
                    unread_count += max(0, int(lag))
                last_id = group_info.get(
                    "last-delivered-id", group_info.get(b"last-delivered-id")
                )
                if lag is not None and int(lag) > 0 and last_id is not None:
                    last_id_text = (
                        last_id.decode() if isinstance(last_id, bytes) else str(last_id)
                    )
                    unread = await self._redis.xrange(
                        stream_key, min=f"({last_id_text}", max="+", count=1
                    )
                    if unread:
                        entry_id = unread[0][0]
                        entry_id_text = (
                            entry_id.decode()
                            if isinstance(entry_id, bytes)
                            else str(entry_id)
                        )
                        oldest_unread_ms = max(
                            oldest_unread_ms,
                            now_ms - int(entry_id_text.split("-", 1)[0]),
                        )

                summary_fn = getattr(self._redis, "xpending", None)
                if callable(summary_fn):
                    summary = await summary_fn(stream_key, group)
                    count = summary.get("pending", summary.get(b"pending"))
                    if count is None:
                        pending_count_exact = False
                    else:
                        pending_count += max(0, int(count))
                else:
                    pending_count_exact = False

                pending = await self._redis.xpending_range(
                    stream_key, group, min="-", max="+", count=100
                )
                if not callable(summary_fn):
                    pending_count += len(pending or ())
                for entry in pending or ():
                    idle_ms = entry.get(
                        "time_since_delivered", entry.get(b"time_since_delivered")
                    )
                    if idle_ms is not None:
                        oldest_pending_idle_ms = max(
                            oldest_pending_idle_ms, int(idle_ms)
                        )
            except (AttributeError, NotImplementedError):
                return None
            except (TypeError, ValueError, OverflowError, KeyError, IndexError) as exc:
                self._last_error = str(exc)[:500]
                logger.debug(
                    "queue pressure sample unavailable",
                    extra={
                        "aitos_extra": {
                            "stream": stream_key,
                            "group": group,
                            "error": str(exc),
                        }
                    },
                )
                return None
            except Exception as exc:
                self._last_error = str(exc)[:500]
                logger.debug(
                    "queue pressure sample unavailable",
                    extra={
                        "aitos_extra": {
                            "stream": stream_key,
                            "group": group,
                            "error": str(exc),
                        }
                    },
                )
                return None
        if not groups_observed:
            return None
        max_age_ms = max(oldest_unread_ms, oldest_pending_idle_ms)
        return {
            "groups_observed": groups_observed,
            "unread_count": unread_count if unread_count_exact else None,
            "pending_count": pending_count,
            "pending_count_exact": pending_count_exact,
            "oldest_unread_age_seconds": round(oldest_unread_ms / 1000.0, 3),
            "oldest_pending_idle_seconds": round(
                oldest_pending_idle_ms / 1000.0, 3
            ),
            "max_age_seconds": round(max_age_ms / 1000.0, 3),
        }

    async def shutdown(self, grace_period_seconds: float = 30.0) -> None:
        for sub in self._subscriptions:
            sub.cancel()
        if self._subscriptions:
            await asyncio.wait(
                [
                    asyncio.ensure_future(_await_cancelled(s._task))
                    for s in self._subscriptions
                ],
                timeout=min(grace_period_seconds, 2.0),
            )
        self._subscriptions.clear()
        logger.info("EventBus shut down")

    async def emit_events(self) -> AsyncIterator[Event]:
        return
        yield

    async def handle_event(self, event: Event) -> EventResponse | None:
        return None

    async def publish(
        self, event: Event, priority: EventPriority | None = None
    ) -> None:
        self._require_initialized()
        validate_event_schema(event)
        effective_priority = priority if priority is not None else event.priority
        event = Event(
            topic=event.topic,
            payload=event.payload,
            event_id=event.event_id,
            source_module=event.source_module,
            priority=effective_priority,
            created_at=event.created_at,
            correlation_id=event.correlation_id,
            schema_version=event.schema_version,
        )
        self._known_topics.add(event.topic)
        self._last_event_time = datetime.now(timezone.utc).isoformat()
        maxlen = _stream_maxlen(event.topic)
        if maxlen is None:
            await self._redis.xadd(_stream_key(event.topic), event.to_wire())
        else:
            await self._redis.xadd(
                _stream_key(event.topic),
                event.to_wire(),
                maxlen=maxlen,
                approximate=True,
            )
        self._published_events += 1
        if (
            event.topic.endswith(".reply")
            and event.correlation_id
            and event.correlation_id in self._pending_replies
        ):
            fut = self._pending_replies.pop(event.correlation_id)
            if not fut.done():
                fut.set_result(event)

    @staticmethod
    def _sample_summary(
        samples: deque[float] | deque[int],
    ) -> dict[str, float | int | None]:
        if not samples:
            return {"count": 0, "p50": None, "p95": None, "p99": None, "max": None}
        ordered = sorted(samples)

        def percentile(fraction: float) -> float | int:
            index = max(
                0, min(len(ordered) - 1, int((len(ordered) - 1) * fraction + 0.5))
            )
            return ordered[index]

        return {
            "count": len(ordered),
            "p50": round(float(percentile(0.50)), 3),
            "p95": round(float(percentile(0.95)), 3),
            "p99": round(float(percentile(0.99)), 3),
            "max": round(float(ordered[-1]), 3),
        }

    async def publish_many(self, events: list[Event]) -> None:
        """Append a bounded event batch and expose Redis publisher phase timings."""
        self._require_initialized()
        if not events:
            return
        total_started = time.perf_counter()
        prepare_started = total_started
        normalized: list[Event] = []
        now = datetime.now(timezone.utc).isoformat()
        try:
            for event in events:
                validate_event_schema(event)
                normalized_event = Event(
                    topic=event.topic,
                    payload=event.payload,
                    event_id=event.event_id,
                    source_module=event.source_module,
                    priority=event.priority,
                    created_at=event.created_at,
                    correlation_id=event.correlation_id,
                    schema_version=event.schema_version,
                )
                normalized.append(normalized_event)
                self._known_topics.add(normalized_event.topic)
            self._last_event_time = now
            self._publish_prepare_samples_ms.append(
                (time.perf_counter() - prepare_started) * 1000.0
            )
            self._publish_batch_sizes.append(len(normalized))
            pipeline_factory = getattr(self._redis, "pipeline", None)
            if not callable(pipeline_factory):
                execute_started = time.perf_counter()
                try:
                    for event in normalized:
                        await self.publish(event)
                finally:
                    self._publish_execute_samples_ms.append(
                        (time.perf_counter() - execute_started) * 1000.0
                    )
                return
            enqueue_started = time.perf_counter()
            pipeline = pipeline_factory(transaction=False)
            for event in normalized:
                maxlen = _stream_maxlen(event.topic)
                if maxlen is None:
                    pipeline.xadd(_stream_key(event.topic), event.to_wire())
                else:
                    pipeline.xadd(
                        _stream_key(event.topic),
                        event.to_wire(),
                        maxlen=maxlen,
                        approximate=True,
                    )
            self._publish_enqueue_samples_ms.append(
                (time.perf_counter() - enqueue_started) * 1000.0
            )
            execute_started = time.perf_counter()
            results = await pipeline.execute(raise_on_error=False)
            self._publish_execute_samples_ms.append(
                (time.perf_counter() - execute_started) * 1000.0
            )
            if len(results) != len(normalized):
                raise RuntimeError(
                    "Redis pipeline returned a result count different from the event batch"
                )
            failed: list[Event] = []
            for event, result in zip(normalized, results):
                if isinstance(result, BaseException):
                    failed.append(event)
                    continue
                self._published_events += 1
                if (
                    event.topic.endswith(".reply")
                    and event.correlation_id
                    and event.correlation_id in self._pending_replies
                ):
                    fut = self._pending_replies.pop(event.correlation_id)
                    if not fut.done():
                        fut.set_result(event)
            if failed:
                retry_started = time.perf_counter()
                try:
                    # Retry only commands Redis reported as failed; successful
                    # XADDs are not repeated after partial pipeline errors.
                    for event in failed:
                        await self.publish(event)
                finally:
                    self._publish_retry_samples_ms.append(
                        (time.perf_counter() - retry_started) * 1000.0
                    )
        finally:
            self._publish_latency_samples_ms.append(
                (time.perf_counter() - total_started) * 1000.0
            )

    async def subscribe(
        self,
        topic: str,
        handler: EventHandler,
        group: str = "default",
        start_id: str = "0",
        max_in_flight: int = 1,
        recover_pending: bool = False,
        concurrency_class: str = "default",
    ) -> Subscription:
        """Subscribe to a Redis Stream.

        ``start_id='0'`` preserves replay/durable semantics. ``start_id='$'``
        starts a newly created group at the live tail. By default it is live-only
        and clears abandoned PEL ownership; ``recover_pending=True`` preserves an
        existing group's cursor and reclaims pending entries after restart.
        """
        if concurrency_class not in {"default", "critical"}:
            raise ValueError("concurrency_class must be 'default' or 'critical'")
        self._require_initialized()
        if (
            isinstance(max_in_flight, bool)
            or not isinstance(max_in_flight, int)
            or max_in_flight < 1
            or max_in_flight > MAX_EVENTBUS_IN_FLIGHT
        ):
            raise ValueError(
                f"max_in_flight must be between 1 and {MAX_EVENTBUS_IN_FLIGHT}"
            )
        consumer_name = f"{group}-{id(handler)}"
        # New groups can start at the live tail while existing groups still
        # reclaim their pending entries after restart.
        live_only = start_id == "$" and not recover_pending
        if "*" in topic:
            resolved_topics = [
                t for t in self._known_topics if fnmatch.fnmatch(t, topic)
            ]
        else:
            resolved_topics = [topic]
            self._known_topics.add(topic)
        for t in resolved_topics or [topic]:
            stream_key = _stream_key(t)
            await self._ensure_group(
                stream_key, group, start_id=start_id, reset_existing=live_only
            )
            if live_only:
                await self._cleanup_idle_live_consumers(
                    stream_key, group, consumer_name
                )

        async def measured_handler(event: Event):
            handler_started = time.perf_counter()
            try:
                return await handler(event)
            finally:
                # Measure at the subscription boundary so every invocation
                # (including failures) is observed independently of batch/ACK
                # control flow inside the consumer loop.
                self._consumer_handler_samples_ms.append(
                    (time.perf_counter() - handler_started) * 1000.0
                )

        task = asyncio.create_task(
            self._consume_loop(
                topic_pattern=topic,
                group=group,
                consumer=consumer_name,
                handler=measured_handler,
                live_only=live_only,
                start_id=start_id,
                max_in_flight=max_in_flight,
                concurrency_class=concurrency_class,
            ),
            name=f"eventbus-{group}-{topic}",
        )
        sub = Subscription(
            topic_pattern=topic, group=group, consumer=consumer_name, _task=task
        )
        self._subscriptions.append(sub)
        return sub

    async def request_reply(
        self, event: Event, timeout_ms: float = 5000
    ) -> EventResponse:
        self._require_initialized()
        correlation_id = event.correlation_id or event.event_id
        request_event = Event(
            topic=event.topic,
            payload=event.payload,
            event_id=event.event_id,
            source_module=event.source_module,
            priority=event.priority,
            correlation_id=correlation_id,
        )
        loop = asyncio.get_event_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending_replies[correlation_id] = fut
        await self.publish(request_event, priority=request_event.priority)
        try:
            reply_event: Event = await asyncio.wait_for(fut, timeout=timeout_ms / 1000)
        except asyncio.TimeoutError as exc:
            self._pending_replies.pop(correlation_id, None)
            raise TimeoutError(
                f"request_reply timed out after {timeout_ms}ms for topic {event.topic}"
            ) from exc
        return EventResponse(
            request_event_id=event.event_id,
            responder_module=reply_event.source_module,
            payload=reply_event.payload,
            success=True,
        )

    async def replay(self, topic: str, since: datetime, handler: EventHandler) -> None:
        self._require_initialized()
        since_ms = int(since.timestamp() * 1000)
        entries = await self._redis.xrange(_stream_key(topic), min=f"{since_ms}-0")
        for entry_id, fields in entries:
            event = Event.from_wire(fields)
            await handler(event)

    async def _set_group_to_live(self, stream_key: str, group: str) -> None:
        """Move an existing consumer group to the live tail safely.

        Redis accepts XGROUP SETID '$' on a real stream. fakeredis versions
        used by CI can raise IndexError when the stream is empty, so there is
        nothing to reset in that case and we simply leave the group unchanged.
        """
        if await self._redis.xlen(stream_key) == 0:
            return
        await self._redis.xgroup_setid(stream_key, group, id="$")

    async def _ensure_group(
        self,
        stream_key: str,
        group: str,
        *,
        start_id: str = "0",
        reset_existing: bool = False,
    ) -> None:
        key = (stream_key, group)
        if key in self._ensured_groups:
            if reset_existing:
                await self._set_group_to_live(stream_key, group)
            return
        try:
            await self._redis.xgroup_create(
                stream_key, group, id=start_id, mkstream=True
            )
        except Exception as exc:
            if "BUSYGROUP" not in str(exc):
                raise
            self._group_create_busy += 1
            if reset_existing:
                await self._set_group_to_live(stream_key, group)
        # Cache only confirmed creation (or an existing group whose requested
        # reset completed). Transient failures must remain retryable.
        self._ensured_groups.add(key)

    async def _reclaim_pending(
        self, stream_key: str, group: str, consumer: str
    ) -> list[tuple[Any, dict[str, Any]]]:
        """Reclaim a bounded, cursor-paginated slice of abandoned PEL entries.

        XAUTOCLAIM returns a continuation cursor. Ignoring it and always
        restarting at 0-0 repeatedly inspects the same first page, starving
        later pending IDs whenever the PEL is larger than COUNT.
        """
        read_started = time.perf_counter()
        reclaimed: list[tuple[Any, dict[str, Any]]] = []
        cursor_key = (stream_key, group, consumer)
        cursor = self._pending_reclaim_cursors.get(cursor_key, "0-0")
        try:
            for _ in range(PENDING_RECLAIM_MAX_PAGES):
                result = await self._redis.xautoclaim(
                    stream_key,
                    group,
                    consumer,
                    min_idle_time=PENDING_RECLAIM_IDLE_MS,
                    start_id=cursor,
                    count=PENDING_RECLAIM_BATCH_SIZE,
                )
                if not isinstance(result, (list, tuple)) or len(result) < 2:
                    self._pending_reclaim_cursors.pop(cursor_key, None)
                    break
                reclaimed.extend(list(result[1]))
                next_cursor = result[0]
                if isinstance(next_cursor, bytes):
                    next_cursor = next_cursor.decode()
                if not next_cursor or next_cursor == "0-0":
                    self._pending_reclaim_cursors.pop(cursor_key, None)
                    cursor = "0-0"
                    break
                cursor = str(next_cursor)
                self._pending_reclaim_cursors[cursor_key] = cursor
        except (AttributeError, TypeError):
            # Older Redis clients without XAUTOCLAIM retain the legacy no-op
            # behavior; do not silently fall back to unsafe XPENDING scans.
            self._pending_reclaim_cursors.pop(cursor_key, None)
        except Exception as exc:
            self._pending_reclaim_cursors.pop(cursor_key, None)
            self._last_error = str(exc)[:500]
            logger.warning(
                "pending reclaim failed",
                extra={
                    "aitos_extra": {
                        "stream": stream_key,
                        "group": group,
                        "error": str(exc),
                        "reclaimed_before_error": len(reclaimed),
                    }
                },
            )
        finally:
            self._consumer_read_samples_ms.append(
                (time.perf_counter() - read_started) * 1000.0
            )
        return reclaimed

    async def _cleanup_idle_live_consumers(
        self, stream_key: str, group: str, active_consumer: str
    ) -> None:
        """Discard abandoned PEL entries for live-only subscriptions.

        Live-only consumers intentionally skip historical delivery. Pending
        entries owned by dead consumer identities are therefore not replayed;
        remove only consumers that still own pending entries and have been idle
        beyond the conservative cleanup threshold.
        """
        try:
            consumers = await self._redis.xinfo_consumers(stream_key, group)
            for item in consumers:
                name = item.get("name", item.get(b"name"))
                if isinstance(name, bytes):
                    name = name.decode()
                try:
                    pending = int(item.get("pending", item.get(b"pending", 0)))
                    idle = int(item.get("idle", item.get(b"idle", -1)))
                except (TypeError, ValueError):
                    continue
                if (
                    not name
                    or name == active_consumer
                    or pending <= 0
                    or idle < LIVE_CONSUMER_CLEANUP_IDLE_MS
                ):
                    continue
                await self._redis.xgroup_delconsumer(stream_key, group, name)
                logger.info(
                    "removed abandoned live-only stream consumer",
                    extra={
                        "aitos_extra": {
                            "stream": stream_key,
                            "group": group,
                            "consumer": name,
                            "pending_discarded": int(pending),
                            "idle_ms": int(idle),
                        }
                    },
                )
        except (AttributeError, NotImplementedError):
            return
        except Exception as exc:
            self._last_error = str(exc)[:500]
            logger.warning(
                "live-only consumer cleanup failed",
                extra={
                    "aitos_extra": {
                        "stream": stream_key,
                        "group": group,
                        "error": str(exc),
                    }
                },
            )

    async def _ack_with_telemetry(
        self, stream_key: str, group: str, entry_id: Any
    ) -> float:
        """Acknowledge one stream entry and return its Redis ACK latency.

        Failed and cancelled attempts are sampled here before their exception is
        re-raised. Successful attempts return the elapsed time for the caller to
        record alongside the ACK state transition.
        """
        ack_started = time.perf_counter()
        try:
            await self._redis.xack(stream_key, group, entry_id)
        except BaseException:
            self._consumer_ack_samples_ms.append(
                (time.perf_counter() - ack_started) * 1000.0
            )
            raise
        return (time.perf_counter() - ack_started) * 1000.0

    async def _consume_loop(
        self,
        topic_pattern: str,
        group: str,
        consumer: str,
        handler: EventHandler,
        *,
        live_only: bool = False,
        start_id: str = "0",
        max_in_flight: int = 1,
    ) -> None:
        streams_seen: set[str] = set()
        try:
            while True:
                if "*" in topic_pattern:
                    topics = [
                        t
                        for t in self._known_topics
                        if fnmatch.fnmatch(t, topic_pattern)
                    ]
                else:
                    topics = [topic_pattern]
                stream_names = [_stream_key(t) for t in topics]
                for stream_key in stream_names:
                    if stream_key not in streams_seen:
                        await self._ensure_group(
                            stream_key,
                            group,
                            start_id=start_id,
                            reset_existing=False,
                        )
                        streams_seen.add(stream_key)
                if not stream_names:
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)
                    continue
                pending_entries: list[tuple[str, Any, dict[str, Any]]] = []
                if not live_only:
                    for stream_key in stream_names:
                        for entry_id, fields in await self._reclaim_pending(
                            stream_key, group, consumer
                        ):
                            pending_entries.append((stream_key, entry_id, fields))
                reclaim_more = any(
                    (stream_key, group, consumer) in self._pending_reclaim_cursors
                    for stream_key in stream_names
                )
                if not pending_entries and reclaim_more:
                    # Continue the bounded PEL scan from its saved cursor before
                    # reading new entries; otherwise later PEL pages can starve.
                    continue
                if pending_entries:
                    batches = pending_entries
                else:
                    read_started = time.perf_counter()
                    result = await self._redis.xreadgroup(
                        group,
                        consumer,
                        {s: ">" for s in stream_names},
                        count=CONSUMER_BATCH_SIZE,
                        block=CONSUMER_BLOCK_MS,
                    )
                    self._consumer_read_samples_ms.append(
                        (time.perf_counter() - read_started) * 1000.0
                    )
                    batches = [
                        (stream_key, entry_id, fields)
                        for stream_key, entries in result
                        for entry_id, fields in entries
                    ]

                self._consumer_batch_sizes.append(len(batches))

                async def deliver(entry):
                    _, _, fields = entry
                    self._consumed_events += 1
                    self._last_consumed_at = datetime.now(timezone.utc).isoformat()
                    try:
                        event = Event.from_wire(fields)
                        response = await handler(event)
                        error = None
                    except Exception as exc:
                        event, response, error = None, None, exc
                    return event, response, error

                for offset in range(0, len(batches), max_in_flight):
                    chunk = batches[offset : offset + max_in_flight]
                    outcomes = await asyncio.gather(
                        *(deliver(entry) for entry in chunk)
                    )
                    for entry, outcome in zip(chunk, outcomes):
                        stream_key, entry_id, fields = entry
                        event, response, error = outcome
                        try:
                            if error is not None:
                                raise error
                            ack_latency_ms = await self._ack_with_telemetry(
                                stream_key, group, entry_id
                            )
                            self._consumer_ack_samples_ms.append(ack_latency_ms)
                            self._acked_events += 1
                            self._last_acked_at = datetime.now(timezone.utc).isoformat()
                            if response is not None:
                                await self._maybe_publish_response(event, response)
                        except Exception as exc:
                            self._handler_failures += 1
                            self._last_error = str(exc)[:500]
                            logger.error(
                                "event handler failed",
                                exc_info=(type(exc), exc, exc.__traceback__),
                                extra={
                                    "aitos_extra": {
                                        "stream": stream_key,
                                        "group": group,
                                        "entry_id": entry_id,
                                        "error": str(exc),
                                    }
                                },
                            )
                            await self._handle_failed_event(
                                stream_key, group, entry_id, fields, exc
                            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = str(exc)[:500]
            logger.exception("event consumer stopped: %s", exc)

    async def _maybe_publish_response(
        self, request: Event, response: EventResponse
    ) -> None:
        if not response.success:
            return
        reply_event = Event(
            topic=request.topic + ".reply",
            payload=response.payload,
            source_module=response.responder_module,
            correlation_id=request.correlation_id or request.event_id,
        )
        await self.publish(reply_event)

    async def _handle_failed_event(
        self,
        stream_key: str,
        group: str,
        entry_id: Any,
        fields: dict[str, Any],
        exc: Exception,
    ) -> None:
        """Retry without acknowledging the source until the replacement exists.

        Redis PEL entries cannot be mutated in-place. The replacement is written
        first and only then is the failed entry acknowledged. This preserves
        at-least-once semantics even if Redis rejects the retry write.
        """
        fields = _normalize_fields(fields)
        attempts = int(fields.get("_delivery_attempts", 0)) + 1
        if attempts >= MAX_DELIVERY_ATTEMPTS:
            dlq_fields = dict(fields)
            dlq_fields.update(
                {
                    "original_stream": stream_key,
                    "consumer_group": group,
                    "error": str(exc),
                    "_delivery_attempts": attempts,
                }
            )
            await self._redis.xadd(
                DLQ_STREAM, dlq_fields, maxlen=25_000, approximate=True
            )
            ack_latency_ms = await self._ack_with_telemetry(stream_key, group, entry_id)
            self._consumer_ack_samples_ms.append(ack_latency_ms)
            self._dlq_events += 1
            self._acked_events += 1
            self._last_acked_at = datetime.now(timezone.utc).isoformat()
            return

        retry_fields = dict(fields)
        retry_fields["_delivery_attempts"] = attempts
        maxlen = _stream_maxlen(stream_key.removeprefix("stream:")) or 25_000
        await self._redis.xadd(
            stream_key, retry_fields, maxlen=maxlen, approximate=True
        )
        ack_latency_ms = await self._ack_with_telemetry(stream_key, group, entry_id)
        self._consumer_ack_samples_ms.append(ack_latency_ms)
        self._retry_events += 1
        self._acked_events += 1
        self._last_acked_at = datetime.now(timezone.utc).isoformat()

    def _require_initialized(self) -> None:
        if not self._initialized:
            raise ModuleNotInitializedError(f"{self.module_id} is not initialized")


async def _await_cancelled(task: asyncio.Task) -> None:
    try:
        await task
    except asyncio.CancelledError:
        pass
        self._require_initialized()
        if (
            isinstance(max_in_flight, bool)
            or not isinstance(max_in_flight, int)
            or max_in_flight < 1
            or max_in_flight > MAX_EVENTBUS_IN_FLIGHT
        ):
            raise ValueError(
                f"max_in_flight must be between 1 and {MAX_EVENTBUS_IN_FLIGHT}"
            )
        consumer_name = f"{group}-{id(handler)}"
        # New groups can start at the live tail while existing groups still
        # reclaim their pending entries after restart.
        live_only = start_id == "$" and not recover_pending
        if "*" in topic:
            resolved_topics = [
                t for t in self._known_topics if fnmatch.fnmatch(t, topic)
            ]
        else:
            resolved_topics = [topic]
            self._known_topics.add(topic)
        for t in resolved_topics or [topic]:
            stream_key = _stream_key(t)
            await self._ensure_group(
                stream_key, group, start_id=start_id, reset_existing=live_only
            )
            if live_only:
                await self._cleanup_idle_live_consumers(
                    stream_key, group, consumer_name
                )

        async def measured_handler(event: Event):
            handler_started = time.perf_counter()
            try:
                return await handler(event)
            finally:
                # Measure at the subscription boundary so every invocation
                # (including failures) is observed independently of batch/ACK
                # control flow inside the consumer loop.
                self._consumer_handler_samples_ms.append(
                    (time.perf_counter() - handler_started) * 1000.0
                )

        task = asyncio.create_task(
            self._consume_loop(
                topic_pattern=topic,
                group=group,
                consumer=consumer_name,
                handler=measured_handler,
                live_only=live_only,
                start_id=start_id,
                max_in_flight=max_in_flight,
            ),
            name=f"eventbus-{group}-{topic}",
        )
        sub = Subscription(
            topic_pattern=topic, group=group, consumer=consumer_name, _task=task
        )
        self._subscriptions.append(sub)
        return sub

    async def request_reply(
        self, event: Event, timeout_ms: float = 5000
    ) -> EventResponse:
        self._require_initialized()
        correlation_id = event.correlation_id or event.event_id
        request_event = Event(
            topic=event.topic,
            payload=event.payload,
            event_id=event.event_id,
            source_module=event.source_module,
            priority=event.priority,
            correlation_id=correlation_id,
        )
        loop = asyncio.get_event_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending_replies[correlation_id] = fut
        await self.publish(request_event, priority=request_event.priority)
        try:
            reply_event: Event = await asyncio.wait_for(fut, timeout=timeout_ms / 1000)
        except asyncio.TimeoutError as exc:
            self._pending_replies.pop(correlation_id, None)
            raise TimeoutError(
                f"request_reply timed out after {timeout_ms}ms for topic {event.topic}"
            ) from exc
        return EventResponse(
            request_event_id=event.event_id,
            responder_module=reply_event.source_module,
            payload=reply_event.payload,
            success=True,
        )

    async def replay(self, topic: str, since: datetime, handler: EventHandler) -> None:
        self._require_initialized()
        since_ms = int(since.timestamp() * 1000)
        entries = await self._redis.xrange(_stream_key(topic), min=f"{since_ms}-0")
        for entry_id, fields in entries:
            event = Event.from_wire(fields)
            await handler(event)

    async def _set_group_to_live(self, stream_key: str, group: str) -> None:
        """Move an existing consumer group to the live tail safely.

        Redis accepts XGROUP SETID '$' on a real stream. fakeredis versions
        used by CI can raise IndexError when the stream is empty, so there is
        nothing to reset in that case and we simply leave the group unchanged.
        """
        if await self._redis.xlen(stream_key) == 0:
            return
        await self._redis.xgroup_setid(stream_key, group, id="$")

    async def _ensure_group(
        self,
        stream_key: str,
        group: str,
        *,
        start_id: str = "0",
        reset_existing: bool = False,
    ) -> None:
        key = (stream_key, group)
        if key in self._ensured_groups:
            if reset_existing:
                await self._set_group_to_live(stream_key, group)
            return
        try:
            await self._redis.xgroup_create(
                stream_key, group, id=start_id, mkstream=True
            )
        except Exception as exc:
            if "BUSYGROUP" not in str(exc):
                raise
            self._group_create_busy += 1
            if reset_existing:
                await self._set_group_to_live(stream_key, group)
        # Cache only confirmed creation (or an existing group whose requested
        # reset completed). Transient failures must remain retryable.
        self._ensured_groups.add(key)

    async def _reclaim_pending(
        self, stream_key: str, group: str, consumer: str
    ) -> list[tuple[Any, dict[str, Any]]]:
        """Reclaim a bounded, cursor-paginated slice of abandoned PEL entries.

        XAUTOCLAIM returns a continuation cursor. Ignoring it and always
        restarting at 0-0 repeatedly inspects the same first page, starving
        later pending IDs whenever the PEL is larger than COUNT.
        """
        read_started = time.perf_counter()
        reclaimed: list[tuple[Any, dict[str, Any]]] = []
        cursor_key = (stream_key, group, consumer)
        cursor = self._pending_reclaim_cursors.get(cursor_key, "0-0")
        try:
            for _ in range(PENDING_RECLAIM_MAX_PAGES):
                result = await self._redis.xautoclaim(
                    stream_key,
                    group,
                    consumer,
                    min_idle_time=PENDING_RECLAIM_IDLE_MS,
                    start_id=cursor,
                    count=PENDING_RECLAIM_BATCH_SIZE,
                )
                if not isinstance(result, (list, tuple)) or len(result) < 2:
                    self._pending_reclaim_cursors.pop(cursor_key, None)
                    break
                reclaimed.extend(list(result[1]))
                next_cursor = result[0]
                if isinstance(next_cursor, bytes):
                    next_cursor = next_cursor.decode()
                if not next_cursor or next_cursor == "0-0":
                    self._pending_reclaim_cursors.pop(cursor_key, None)
                    cursor = "0-0"
                    break
                cursor = str(next_cursor)
                self._pending_reclaim_cursors[cursor_key] = cursor
        except (AttributeError, TypeError):
            # Older Redis clients without XAUTOCLAIM retain the legacy no-op
            # behavior; do not silently fall back to unsafe XPENDING scans.
            self._pending_reclaim_cursors.pop(cursor_key, None)
        except Exception as exc:
            self._pending_reclaim_cursors.pop(cursor_key, None)
            self._last_error = str(exc)[:500]
            logger.warning(
                "pending reclaim failed",
                extra={
                    "aitos_extra": {
                        "stream": stream_key,
                        "group": group,
                        "error": str(exc),
                        "reclaimed_before_error": len(reclaimed),
                    }
                },
            )
        finally:
            self._consumer_read_samples_ms.append(
                (time.perf_counter() - read_started) * 1000.0
            )
        return reclaimed

    async def _cleanup_idle_live_consumers(
        self, stream_key: str, group: str, active_consumer: str
    ) -> None:
        """Discard abandoned PEL entries for live-only subscriptions.

        Live-only consumers intentionally skip historical delivery. Pending
        entries owned by dead consumer identities are therefore not replayed;
        remove only consumers that still own pending entries and have been idle
        beyond the conservative cleanup threshold.
        """
        try:
            consumers = await self._redis.xinfo_consumers(stream_key, group)
            for item in consumers:
                name = item.get("name", item.get(b"name"))
                if isinstance(name, bytes):
                    name = name.decode()
                try:
                    pending = int(item.get("pending", item.get(b"pending", 0)))
                    idle = int(item.get("idle", item.get(b"idle", -1)))
                except (TypeError, ValueError):
                    continue
                if (
                    not name
                    or name == active_consumer
                    or pending <= 0
                    or idle < LIVE_CONSUMER_CLEANUP_IDLE_MS
                ):
                    continue
                await self._redis.xgroup_delconsumer(stream_key, group, name)
                logger.info(
                    "removed abandoned live-only stream consumer",
                    extra={
                        "aitos_extra": {
                            "stream": stream_key,
                            "group": group,
                            "consumer": name,
                            "pending_discarded": int(pending),
                            "idle_ms": int(idle),
                        }
                    },
                )
        except (AttributeError, NotImplementedError):
            return
        except Exception as exc:
            self._last_error = str(exc)[:500]
            logger.warning(
                "live-only consumer cleanup failed",
                extra={
                    "aitos_extra": {
                        "stream": stream_key,
                        "group": group,
                        "error": str(exc),
                    }
                },
            )

    async def _ack_with_telemetry(
        self, stream_key: str, group: str, entry_id: Any
    ) -> float:
        """Acknowledge one stream entry and return its Redis ACK latency.

        Failed and cancelled attempts are sampled here before their exception is
        re-raised. Successful attempts return the elapsed time for the caller to
        record alongside the ACK state transition.
        """
        ack_started = time.perf_counter()
        try:
            await self._redis.xack(stream_key, group, entry_id)
        except BaseException:
            self._consumer_ack_samples_ms.append(
                (time.perf_counter() - ack_started) * 1000.0
            )
            raise
        return (time.perf_counter() - ack_started) * 1000.0

    async def _consume_loop(
        self,
        topic_pattern: str,
        group: str,
        consumer: str,
        handler: EventHandler,
        *,
        live_only: bool = False,
        start_id: str = "0",
        max_in_flight: int = 1,
    ) -> None:
        streams_seen: set[str] = set()
        try:
            while True:
                if "*" in topic_pattern:
                    topics = [
                        t
                        for t in self._known_topics
                        if fnmatch.fnmatch(t, topic_pattern)
                    ]
                else:
                    topics = [topic_pattern]
                stream_names = [_stream_key(t) for t in topics]
                for stream_key in stream_names:
                    if stream_key not in streams_seen:
                        await self._ensure_group(
                            stream_key,
                            group,
                            start_id=start_id,
                            reset_existing=False,
                        )
                        streams_seen.add(stream_key)
                if not stream_names:
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)
                    continue
                pending_entries: list[tuple[str, Any, dict[str, Any]]] = []
                if not live_only:
                    for stream_key in stream_names:
                        for entry_id, fields in await self._reclaim_pending(
                            stream_key, group, consumer
                        ):
                            pending_entries.append((stream_key, entry_id, fields))
                reclaim_more = any(
                    (stream_key, group, consumer) in self._pending_reclaim_cursors
                    for stream_key in stream_names
                )
                if not pending_entries and reclaim_more:
                    # Continue the bounded PEL scan from its saved cursor before
                    # reading new entries; otherwise later PEL pages can starve.
                    continue
                if pending_entries:
                    batches = pending_entries
                else:
                    read_started = time.perf_counter()
                    result = await self._redis.xreadgroup(
                        group,
                        consumer,
                        {s: ">" for s in stream_names},
                        count=CONSUMER_BATCH_SIZE,
                        block=CONSUMER_BLOCK_MS,
                    )
                    self._consumer_read_samples_ms.append(
                        (time.perf_counter() - read_started) * 1000.0
                    )
                    batches = [
                        (stream_key, entry_id, fields)
                        for stream_key, entries in result
                        for entry_id, fields in entries
                    ]

                self._consumer_batch_sizes.append(len(batches))

                async def deliver(entry):
                    _, _, fields = entry
                    self._consumed_events += 1
                    self._last_consumed_at = datetime.now(timezone.utc).isoformat()
                    try:
                        event = Event.from_wire(fields)
                        response = await handler(event)
                        error = None
                    except Exception as exc:
                        event, response, error = None, None, exc
                    return event, response, error

                for offset in range(0, len(batches), max_in_flight):
                    chunk = batches[offset : offset + max_in_flight]
                    outcomes = await asyncio.gather(
                        *(deliver(entry) for entry in chunk)
                    )
                    for entry, outcome in zip(chunk, outcomes):
                        stream_key, entry_id, fields = entry
                        event, response, error = outcome
                        try:
                            if error is not None:
                                raise error
                            ack_latency_ms = await self._ack_with_telemetry(
                                stream_key, group, entry_id
                            )
                            self._consumer_ack_samples_ms.append(ack_latency_ms)
                            self._acked_events += 1
                            self._last_acked_at = datetime.now(timezone.utc).isoformat()
                            if response is not None:
                                await self._maybe_publish_response(event, response)
                        except Exception as exc:
                            self._handler_failures += 1
                            self._last_error = str(exc)[:500]
                            logger.error(
                                "event handler failed",
                                exc_info=(type(exc), exc, exc.__traceback__),
                                extra={
                                    "aitos_extra": {
                                        "stream": stream_key,
                                        "group": group,
                                        "entry_id": entry_id,
                                        "error": str(exc),
                                    }
                                },
                            )
                            await self._handle_failed_event(
                                stream_key, group, entry_id, fields, exc
                            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = str(exc)[:500]
            logger.exception("event consumer stopped: %s", exc)

    async def _maybe_publish_response(
        self, request: Event, response: EventResponse
    ) -> None:
        if not response.success:
            return
        reply_event = Event(
            topic=request.topic + ".reply",
            payload=response.payload,
            source_module=response.responder_module,
            correlation_id=request.correlation_id or request.event_id,
        )
        await self.publish(reply_event)

    async def _handle_failed_event(
        self,
        stream_key: str,
        group: str,
        entry_id: Any,
        fields: dict[str, Any],
        exc: Exception,
    ) -> None:
        """Retry without acknowledging the source until the replacement exists.

        Redis PEL entries cannot be mutated in-place. The replacement is written
        first and only then is the failed entry acknowledged. This preserves
        at-least-once semantics even if Redis rejects the retry write.
        """
        fields = _normalize_fields(fields)
        attempts = int(fields.get("_delivery_attempts", 0)) + 1
        if attempts >= MAX_DELIVERY_ATTEMPTS:
            dlq_fields = dict(fields)
            dlq_fields.update(
                {
                    "original_stream": stream_key,
                    "consumer_group": group,
                    "error": str(exc),
                    "_delivery_attempts": attempts,
                }
            )
            await self._redis.xadd(
                DLQ_STREAM, dlq_fields, maxlen=25_000, approximate=True
            )
            ack_latency_ms = await self._ack_with_telemetry(stream_key, group, entry_id)
            self._consumer_ack_samples_ms.append(ack_latency_ms)
            self._dlq_events += 1
            self._acked_events += 1
            self._last_acked_at = datetime.now(timezone.utc).isoformat()
            return

        retry_fields = dict(fields)
        retry_fields["_delivery_attempts"] = attempts
        maxlen = _stream_maxlen(stream_key.removeprefix("stream:")) or 25_000
        await self._redis.xadd(
            stream_key, retry_fields, maxlen=maxlen, approximate=True
        )
        ack_latency_ms = await self._ack_with_telemetry(stream_key, group, entry_id)
        self._consumer_ack_samples_ms.append(ack_latency_ms)
        self._retry_events += 1
        self._acked_events += 1
        self._last_acked_at = datetime.now(timezone.utc).isoformat()

    def _require_initialized(self) -> None:
        if not self._initialized:
            raise ModuleNotInitializedError(f"{self.module_id} is not initialized")


async def _await_cancelled(task: asyncio.Task) -> None:
    try:
        await task
    except asyncio.CancelledError:
        pass
