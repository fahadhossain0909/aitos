"""Event Bus — decoupled, ordered, at-least-once event transport."""

from __future__ import annotations

import asyncio
import fnmatch
import os
import time
from collections import OrderedDict, deque
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, replace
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
from aitos.core.immutable import freeze_scalar_mapping_sequence, freeze_value
from aitos.logging_setup import get_logger

logger = get_logger("aitos.eventbus")

EventHandler = Callable[[Event], Awaitable[EventResponse | None]]


def _freeze_market_data_book_levels(payload: Any) -> Any:
    """Pre-freeze scalar order-book rows before the generic Event deep-freeze.

    MarketDataBus events carry the canonical MarketEvent wire object inside
    Event.payload. Book snapshots contain hundreds of small price/quantity
    dictionaries; validating and freezing those rows in one C-level copy
    avoids recursive FrozenDict construction for every level.
    """
    if type(payload) is not dict or payload.get("event_type") != "book_snapshot":
        return payload
    market_payload = payload.get("payload")
    if type(market_payload) is not dict:
        return payload
    for side in ("bids", "asks"):
        levels = market_payload.get(side)
        if type(levels) is list and levels:
            try:
                market_payload[side] = freeze_scalar_mapping_sequence(levels)
            except TypeError:
                # Keep alternate/legacy row shapes on the general safe path.
                pass
    depth_event = market_payload.get("depth_event")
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
                market_payload["depth_event"] = depth_event
    return payload


DLQ_STREAM = "stream:dlq"
MAX_DELIVERY_ATTEMPTS = 5
POLL_INTERVAL_SECONDS = 0.15
CONSUMER_BLOCK_MS = 100
CONSUMER_BATCH_SIZE = 256
MARKET_DATA_HANDLER_TIMEOUT_SECONDS = float(
    os.getenv("AITOS_MARKET_DATA_HANDLER_TIMEOUT_SECONDS", "10")
)
if not 0.0 < MARKET_DATA_HANDLER_TIMEOUT_SECONDS <= 120.0:
    raise ValueError("AITOS_MARKET_DATA_HANDLER_TIMEOUT_SECONDS must be in (0, 120]")
PENDING_RECLAIM_IDLE_MS = 15_000
PENDING_RECLAIM_BATCH_SIZE = 100
# Pressure sampling runs XINFO/XRANGE/XPENDING per group on the trading loop.
# Callers (scanner admission) sample far more often than backlog meaningfully
# changes, so serve a short-lived copy instead of re-querying Redis each time.
QUEUE_LAG_CACHE_SECONDS = 2.0
# Multiple consumer groups decode the same immutable Redis entry independently.
# Share the decoded Event briefly across groups to avoid repeated JSON parsing
# and recursive payload freezing on the trading event loop.
DECODED_EVENT_CACHE_TTL_SECONDS = 2.0
DECODED_EVENT_CACHE_MAX_ENTRIES = 4096
# Bound recovery work to two XAUTOCLAIM round-trips per consumer cycle. The
# saved cursor resumes on the next cycle, so large PELs still drain fairly while
# a transient Redis stall cannot monopolize the loop with a 1,000-entry sweep.
PENDING_RECLAIM_MAX_PAGES = 2
# Health probes run on the same event loop as market-data handlers and
# ClickHouse batch writes. A 0.75 s bound produced false UNHEALTHY / HTTP 503
# results when the loop experienced a ~400-900 ms scheduling burst even though
# Redis RTT remained sub-millisecond. Keep below the 2 s outer module health
# check timeout while tolerating transient scheduling bursts.
REDIS_HEALTH_PING_TIMEOUT_SECONDS = 1.5
LIVE_CONSUMER_CLEANUP_IDLE_MS = 60_000
IDLE_CONSUMER_RECORD_PRUNE_IDLE_MS = 3_600_000
MAX_EVENTBUS_IN_FLIGHT = 128

STREAM_MAXLEN_DEFAULTS = {
    "intelligence.events.normalized": 25_000,
    "market.trade": 200_000,
    "market.kline": 25_000,
    "market.kline.": 25_000,
    "market.book.delta": 25_000,
    "market.book.snapshot": 10_000,
    "market.ticker": 20_000,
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


def _stream_id_text(value: Any) -> str:
    return value.decode() if isinstance(value, (bytes, bytearray)) else str(value)


def _stream_id_ms(entry_id: str) -> int:
    try:
        return int(entry_id.split("-", 1)[0])
    except (TypeError, ValueError):
        return 0


def _stream_id_gt(left: str, right: str) -> bool:
    """Compare Redis stream IDs (ms-seq) numerically, not lexically."""

    def _parts(value: str) -> tuple[int, int]:
        ms, _, seq = str(value).partition("-")
        try:
            return int(ms), int(seq or 0)
        except ValueError:
            return 0, 0

    return _parts(left) > _parts(right)


def _stream_entries_added(stream_info: Any) -> int | None:
    if not isinstance(stream_info, dict):
        return None
    value = stream_info.get("entries-added", stream_info.get(b"entries-added"))
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _trimmed_undelivered_count(
    group_info: dict[Any, Any], lag: int | None, entries_added: int | None
) -> int | None:
    """Count undelivered entries discarded by MAXLEN trimming, if observable.

    Redis 7 exposes ``entries-added`` on ``XINFO STREAM`` and ``entries-read``
    on ``XINFO GROUPS``. ``entries-added - entries-read`` is the total number
    of entries never delivered to the group over the stream's lifetime, while
    ``lag`` counts only *retained* undelivered entries. A positive difference
    proves undelivered entries were trimmed before this group could read them,
    even when unread entries still remain after the cursor (which would
    otherwise look like healthy backlog). Returns ``None`` when the
    server/client does not expose the counters, so callers fall back to the
    unread-entry check.
    """

    def _field(*names: str) -> Any:
        for name in names:
            value = group_info.get(name, group_info.get(name.encode()))
            if value is not None:
                return value
        return None

    read = _field("entries-read")
    if entries_added is None or read is None or lag is None:
        return None
    try:
        return max(0, int(entries_added) - int(read) - int(lag))
    except (TypeError, ValueError):
        return None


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
        self._trimmed_unread_detected = 0
        self._pending_reclaim_cursors: dict[tuple[str, str, str], str] = {}
        self._reclaim_stream_offset = 0
        self._subscriptions: list[Subscription] = []
        self._pending_replies: dict[str, asyncio.Future] = {}
        self._published_events = 0
        self._consumed_events = 0
        self._acked_events = 0
        self._handler_failures = 0
        self._handler_timeouts = 0
        self._stale_consumer_records_pruned = 0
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
        self._decoded_event_cache: OrderedDict[
            tuple[str, str, str], tuple[float, Event]
        ] = OrderedDict()
        self._decoded_event_cache_hits = 0
        self._decoded_event_cache_misses = 0
        self._decoded_event_decode_samples_ms: deque[float] = deque(maxlen=2048)
        self._decoded_event_copy_samples_ms: deque[float] = deque(maxlen=2048)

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
        persistence: dict[str, Any] = {"available": False, "error_type": "NotSampled"}
        queue_pressure: dict[str, Any] | None = None
        queue_pressure_error: str | None = None
        try:
            await asyncio.wait_for(
                self._redis.ping(), timeout=REDIS_HEALTH_PING_TIMEOUT_SECONDS
            )
            latency_ms = (time.monotonic() - start) * 1000
            status = ModuleStatus.HEALTHY
            self._last_error = None
            persistence = await self._redis_persistence_snapshot()
            if persistence.get("error"):
                # AOF/RDB failures block writes (MISCONF) while PING still
                # succeeds. Surface them as degradation instead of a healthy bus.
                status = ModuleStatus.DEGRADED
                self._last_error = (
                    "redis persistence error: "
                    f"loading={persistence.get('loading')} "
                    f"aof={persistence.get('aof_last_write_status')} "
                    f"rdb={persistence.get('rdb_last_bgsave_status')}"
                )
            try:
                queue_pressure = await asyncio.wait_for(
                    self.queue_pressure_snapshot(max_groups=8), timeout=2.0
                )
            except Exception as pressure_exc:
                queue_pressure_error = type(pressure_exc).__name__
                logger.warning(
                    "Redis stream pressure health sample unavailable: %s",
                    pressure_exc,
                )
            if queue_pressure is None and self._subscriptions and self._known_topics:
                status = ModuleStatus.DEGRADED
                self._last_error = (
                    "Redis stream pressure sample unavailable: "
                    f"{queue_pressure_error or 'no subscribed groups observed'}"
                )
            if queue_pressure is not None:
                unread = queue_pressure.get("unread_count")
                trimmed = int(queue_pressure.get("trimmed_ahead_groups", 0))
                unread_age = float(queue_pressure.get("oldest_unread_age_seconds", 0.0))
                pending_idle = float(
                    queue_pressure.get("oldest_pending_idle_seconds", 0.0)
                )
                if (
                    trimmed > 0
                    or (unread is not None and int(unread) > 2_000)
                    or unread_age > 10.0
                    or pending_idle > 30.0
                ):
                    status = ModuleStatus.DEGRADED
                    self._last_error = (
                        "Redis market-data stream pressure: "
                        f"unread={unread} trimmed_groups={trimmed} "
                        f"oldest_unread_s={unread_age:.3f} "
                        f"oldest_pending_idle_s={pending_idle:.3f}"
                    )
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
                "handler_timeouts": self._handler_timeouts,
                "stale_consumer_records_pruned": self._stale_consumer_records_pruned,
                "market_data_handler_timeout_seconds": MARKET_DATA_HANDLER_TIMEOUT_SECONDS,
                "retry_events": self._retry_events,
                "dlq_events": self._dlq_events,
                "group_create_busy": self._group_create_busy,
                "last_consumed_at": self._last_consumed_at,
                "last_acked_at": self._last_acked_at,
                "last_error": self._last_error,
                "health_ping_timeout_seconds": REDIS_HEALTH_PING_TIMEOUT_SECONDS,
                "redis_persistence": persistence,
                "queue_pressure": queue_pressure,
                "queue_pressure_sample_error": queue_pressure_error,
                "trimmed_unread_detected": self._trimmed_unread_detected,
                "decoded_event_cache": {
                    "size": len(self._decoded_event_cache),
                    "max_entries": DECODED_EVENT_CACHE_MAX_ENTRIES,
                    "ttl_seconds": DECODED_EVENT_CACHE_TTL_SECONDS,
                    "hits": self._decoded_event_cache_hits,
                    "misses": self._decoded_event_cache_misses,
                    "decode_latency": self._sample_summary(
                        self._decoded_event_decode_samples_ms
                    ),
                    "handler_copy_latency": self._sample_summary(
                        self._decoded_event_copy_samples_ms
                    ),
                },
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

    async def _redis_persistence_snapshot(self) -> dict[str, Any]:
        """Read-only AOF/RDB health so persistence failure is never silent."""
        info_fn = getattr(self._redis, "info", None)
        if not callable(info_fn):
            return {"available": False, "error_type": "NotSupported"}
        try:
            info = await asyncio.wait_for(
                info_fn("persistence"), timeout=REDIS_HEALTH_PING_TIMEOUT_SECONDS
            )
        except Exception as exc:
            return {
                "available": False,
                "error_type": type(exc).__name__,
                "error_message": str(exc)[:200],
            }

        def value(name: str, default: Any = None) -> Any:
            raw = info.get(name, info.get(name.encode(), default))
            if isinstance(raw, bytes):
                raw = raw.decode(errors="replace")
            return raw

        def as_int(name: str) -> int:
            try:
                return int(value(name, 0) or 0)
            except (TypeError, ValueError):
                return 0

        aof_status = str(value("aof_last_write_status", "unknown"))
        rdb_status = str(value("rdb_last_bgsave_status", "unknown"))
        loading = as_int("loading")
        return {
            "available": True,
            "loading": loading,
            "aof_enabled": bool(as_int("aof_enabled")),
            "aof_last_write_status": aof_status,
            "aof_last_bgrewrite_status": str(
                value("aof_last_bgrewrite_status", "unknown")
            ),
            "aof_current_size": as_int("aof_current_size"),
            "rdb_last_bgsave_status": rdb_status,
            "rdb_last_save_time": as_int("rdb_last_save_time"),
            "rdb_changes_since_last_save": as_int("rdb_changes_since_last_save"),
            "error": bool(loading) or aof_status == "err" or rdb_status == "err",
        }

    def _note_trimmed_unread(
        self,
        stream_key: str,
        group: str,
        lag: int | None,
        trimmed_undelivered: int | None = None,
    ) -> None:
        self._trimmed_unread_detected += 1
        gate = getattr(self, "_trim_log_gate", None)
        if gate is None:
            from aitos.logging_setup import IntervalLogGate

            gate = IntervalLogGate(30.0)
            self._trim_log_gate = gate
        allowed, suppressed = gate.allow(stream_key)
        if allowed:
            logger.warning(
                "unread stream entries were trimmed before delivery",
                extra={
                    "aitos_extra": {
                        "stream": stream_key,
                        "group": group,
                        "lag": lag,
                        "trimmed_undelivered": trimmed_undelivered,
                        "suppressed_since_last": suppressed,
                    }
                },
            )

    async def _safe_xinfo_stream(self, stream_key: str) -> dict[Any, Any] | None:
        fn = getattr(self._redis, "xinfo_stream", None)
        if not callable(fn):
            return None
        try:
            return await fn(stream_key)
        except (AttributeError, NotImplementedError):
            return None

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
        cached = getattr(self, "_queue_lag_cache", None)
        if cached is None:
            cached = {}
            self._queue_lag_cache = cached
        cached_sample = cached.get(max_groups)
        if (
            cached_sample is not None
            and time.monotonic() - cached_sample[0] < QUEUE_LAG_CACHE_SECONDS
        ):
            return cached_sample[1]
        pairs: set[tuple[str, str]] = set()
        for subscription in self._subscriptions:
            for topic in self._known_topics:
                if fnmatch.fnmatch(topic, subscription.topic_pattern):
                    pairs.add((_stream_key(topic), subscription.group))
        if not pairs:
            return None
        priority = {
            "market.trade": 0,
            "market.book.snapshot": 1,
            "market.kline": 2,
            "market.ticker": 3,
        }

        def pair_priority(pair: tuple[str, str]) -> tuple[int, str, str]:
            topic = pair[0].removeprefix("stream:")
            rank = next(
                (
                    value
                    for prefix, value in priority.items()
                    if topic.startswith(prefix)
                ),
                10,
            )
            return rank, pair[0], pair[1]

        ordered_pairs = sorted(pairs, key=pair_priority)[:max_groups]

        now_ms = int(time.time() * 1000)
        max_age_ms = 0
        observed_groups = 0
        for stream_key, group in ordered_pairs:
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
                lag_int = int(lag) if lag is not None else None
                stream_info = await self._safe_xinfo_stream(stream_key)
                trimmed_undelivered = _trimmed_undelivered_count(
                    group_info, lag_int, _stream_entries_added(stream_info)
                )
                if trimmed_undelivered is not None and trimmed_undelivered > 0:
                    self._note_trimmed_unread(
                        stream_key, group, lag_int, trimmed_undelivered
                    )
                    self._queue_lag_cache[max_groups] = (time.monotonic(), None)
                    return None
                if (lag_int is None or lag_int > 0) and last_id is not None:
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
                    elif lag_int is not None and lag_int > 0:
                        # Unread entries are gone from the capped stream.
                        # Report unknown instead of a healthy zero backlog.
                        self._note_trimmed_unread(stream_key, group, lag_int)
                        self._queue_lag_cache[max_groups] = (time.monotonic(), None)
                        return None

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
        result = max(0, max_age_ms) / 1000.0 if observed_groups else None
        self._queue_lag_cache[max_groups] = (time.monotonic(), result)
        return result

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
        if not pairs:
            return None
        priority = {
            "market.trade": 0,
            "market.book.snapshot": 1,
            "market.kline": 2,
            "market.ticker": 3,
        }

        def pair_priority(pair: tuple[str, str]) -> tuple[int, str, str]:
            topic = pair[0].removeprefix("stream:")
            rank = next(
                (
                    value
                    for prefix, value in priority.items()
                    if topic.startswith(prefix)
                ),
                10,
            )
            return rank, pair[0], pair[1]

        ordered_pairs = sorted(pairs, key=pair_priority)[:max_groups]

        now_ms = int(time.time() * 1000)
        groups_observed = 0
        unread_count = 0
        unread_count_exact = True
        pending_count = 0
        pending_count_exact = True
        oldest_unread_ms = 0
        oldest_pending_idle_ms = 0
        oldest_available_ms = 0
        trimmed_ahead_groups = 0
        trimmed_streams: list[str] = []
        stream_samples: dict[str, tuple[Any, Any, Any]] = {}
        for stream_key, group in ordered_pairs:
            try:
                sample = stream_samples.get(stream_key)
                if sample is None:
                    groups = await self._redis.xinfo_groups(stream_key)
                    first = await self._redis.xrange(
                        stream_key, min="-", max="+", count=1
                    )
                    stream_info = await self._safe_xinfo_stream(stream_key)
                    sample = (groups, first, stream_info)
                    stream_samples[stream_key] = sample
                groups, first, stream_info = sample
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
                # A capped stream trims oldest entries regardless of consumer
                # progress. When the oldest remaining entry is newer than the
                # group cursor, unread data was silently discarded and ``lag``
                # alone would understate the loss.
                if first:
                    first_id_text = _stream_id_text(first[0][0])
                    oldest_available_ms = max(
                        oldest_available_ms,
                        now_ms - _stream_id_ms(first_id_text),
                    )
                lag_int = int(lag) if lag is not None else None
                trimmed_undelivered = _trimmed_undelivered_count(
                    group_info, lag_int, _stream_entries_added(stream_info)
                )
                trimmed_detected = bool(
                    trimmed_undelivered is not None and trimmed_undelivered > 0
                )
                if trimmed_detected:
                    # entries-added - entries-read exceeds retained lag:
                    # undelivered entries were discarded before delivery even
                    # though unread backlog remains after the cursor.
                    self._note_trimmed_unread(
                        stream_key, group, lag_int, trimmed_undelivered
                    )
                    trimmed_ahead_groups += 1
                    if stream_key not in trimmed_streams:
                        trimmed_streams.append(stream_key)
                if lag_int is not None and lag_int > 0 and last_id is not None:
                    last_id_text = _stream_id_text(last_id)
                    unread = await self._redis.xrange(
                        stream_key, min=f"({last_id_text}", max="+", count=1
                    )
                    if unread:
                        # A first available ID newer than the group cursor is
                        # normal when unread backlog remains. It is not evidence
                        # of trimming; use the entries-added/read counters above
                        # (or the empty-unread fallback below) to distinguish it.
                        entry_id_text = _stream_id_text(unread[0][0])
                        oldest_unread_ms = max(
                            oldest_unread_ms,
                            now_ms - _stream_id_ms(entry_id_text),
                        )
                    elif not trimmed_detected:
                        # Redis reports unread entries but none remain after
                        # the cursor: capped retention discarded undelivered
                        # data. Only this condition is positive trim evidence.
                        self._note_trimmed_unread(stream_key, group, lag_int)
                        trimmed_ahead_groups += 1
                        if stream_key not in trimmed_streams:
                            trimmed_streams.append(stream_key)

                summary_fn = getattr(self._redis, "xpending", None)
                pending_for_group: int | None = None
                if callable(summary_fn):
                    summary = await summary_fn(stream_key, group)
                    count = summary.get("pending", summary.get(b"pending"))
                    if count is None:
                        pending_count_exact = False
                    else:
                        pending_for_group = max(0, int(count))
                        pending_count += pending_for_group
                else:
                    pending_count_exact = False
                if pending_for_group is None or pending_for_group > 0:
                    pending = await self._redis.xpending_range(
                        stream_key, group, min="-", max="+", count=100
                    )
                    if pending_for_group is None:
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
            except Exception as exc:
                error_text = str(exc).lower()
                if "no such key" in error_text or "nogroup" in error_text:
                    # Topics can be known before their Redis stream/group is
                    # created. Missing optional streams must not hide pressure
                    # on the groups that are already active.
                    continue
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
            "oldest_pending_idle_seconds": round(oldest_pending_idle_ms / 1000.0, 3),
            "oldest_available_age_seconds": round(oldest_available_ms / 1000.0, 3),
            "max_age_seconds": round(max_age_ms / 1000.0, 3),
            # Non-zero means a capped stream discarded entries a group had
            # not delivered yet: lag is no longer a truthful backlog bound.
            "trimmed_ahead_groups": trimmed_ahead_groups,
            "trimmed_streams": sorted(trimmed_streams)[:8],
        }

    async def unsubscribe(
        self, subscription: Subscription, *, grace_period_seconds: float = 2.0
    ) -> None:
        """Stop one subscription and bound transport-level cancellation stalls.

        Redis clients can leave a cancelled blocking read waiting on a socket.
        Give the task a short cooperative window, then disconnect in-use
        connections so the cancelled command can unwind. Unacked stream entries
        remain in the PEL and are recoverable by the next consumer.
        """
        subscription.cancel()
        task = subscription._task
        _, pending = await asyncio.wait(
            {task}, timeout=min(max(0.0, grace_period_seconds), 2.0)
        )
        if pending:
            logger.warning(
                "subscription did not stop within the graceful window; "
                "disconnecting Redis client connections",
                extra={
                    "aitos_extra": {
                        "group": subscription.group,
                        "topic": subscription.topic_pattern,
                        "grace_period_seconds": grace_period_seconds,
                    }
                },
            )
            pool = getattr(self._redis, "connection_pool", None)
            disconnect = getattr(pool, "disconnect", None)
            if callable(disconnect):
                try:
                    result = disconnect(inuse_connections=True)
                    if asyncio.iscoroutine(result):
                        await asyncio.wait_for(result, timeout=1.0)
                except Exception:
                    logger.warning(
                        "Redis connection-pool disconnect during subscription "
                        "shutdown failed",
                        exc_info=True,
                    )
            subscription.cancel()
            _, pending = await asyncio.wait(pending, timeout=1.0)
        if pending:
            raise RuntimeError(
                "subscription consumer task remained pending after Redis "
                "connection shutdown"
            )
        await asyncio.gather(task, return_exceptions=True)
        try:
            self._subscriptions.remove(subscription)
        except ValueError:
            pass

    async def shutdown(self, grace_period_seconds: float = 30.0) -> None:
        for sub in self._subscriptions:
            sub.cancel()
        if self._subscriptions:
            waiters = [
                asyncio.create_task(_await_cancelled(sub._task))
                for sub in self._subscriptions
            ]
            _, pending = await asyncio.wait(
                waiters,
                timeout=min(max(0.0, grace_period_seconds), 2.0),
            )
            if pending:
                # A cancelled XREADGROUP can remain blocked inside a Redis
                # transport write/read (notably with fake or degraded clients).
                # Force-close only this client's in-use connections after the
                # graceful cancellation window, then retry cancellation. This
                # does not alter server-side stream/PEL state; unacked entries
                # remain recoverable by the next consumer.
                logger.warning(
                    "EventBus consumers did not stop within the graceful window; "
                    "disconnecting their Redis client connections",
                    extra={
                        "aitos_extra": {
                            "pending_consumer_tasks": len(pending),
                            "grace_period_seconds": grace_period_seconds,
                        }
                    },
                )
                pool = getattr(self._redis, "connection_pool", None)
                disconnect = getattr(pool, "disconnect", None)
                if callable(disconnect):
                    try:
                        result = disconnect(inuse_connections=True)
                        if asyncio.iscoroutine(result):
                            await asyncio.wait_for(result, timeout=1.0)
                    except Exception:
                        logger.warning(
                            "Redis connection-pool disconnect during EventBus shutdown failed",
                            exc_info=True,
                        )
                for sub in self._subscriptions:
                    sub.cancel()
                _, pending = await asyncio.wait(pending, timeout=1.0)
            if pending:
                for waiter in pending:
                    waiter.cancel()
                logger.error(
                    "EventBus shutdown left consumers pending after forced disconnect",
                    extra={"aitos_extra": {"pending_consumer_tasks": len(pending)}},
                )
            completed_waiters = [waiter for waiter in waiters if waiter.done()]
            if completed_waiters:
                await asyncio.gather(*completed_waiters, return_exceptions=True)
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
        if effective_priority is event.priority:
            publish_event = event
        else:
            publish_event = Event(
                topic=event.topic,
                payload=event.payload,
                event_id=event.event_id,
                source_module=event.source_module,
                priority=effective_priority,
                created_at=event.created_at,
                correlation_id=event.correlation_id,
                schema_version=event.schema_version,
            )
        self._known_topics.add(publish_event.topic)
        self._last_event_time = datetime.now(timezone.utc).isoformat()
        maxlen = _stream_maxlen(publish_event.topic)
        if maxlen is None:
            await self._redis.xadd(
                _stream_key(publish_event.topic), publish_event.to_wire()
            )
        else:
            await self._redis.xadd(
                _stream_key(publish_event.topic),
                publish_event.to_wire(),
                maxlen=maxlen,
                approximate=True,
            )
        self._published_events += 1
        if (
            publish_event.topic.endswith(".reply")
            and publish_event.correlation_id
            and publish_event.correlation_id in self._pending_replies
        ):
            fut = self._pending_replies.pop(publish_event.correlation_id)
            if not fut.done():
                fut.set_result(publish_event)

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
                # publish_many carries no priority override, so the source event
                # can be enqueued directly without reconstructing a copy.
                normalized.append(event)
                self._known_topics.add(event.topic)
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
        live_only: bool | None = None,
        concurrency_class: str = "default",
        single_active_group: bool = False,
        serialize_handlers: bool | None = None,
    ) -> Subscription:
        """Subscribe to a Redis Stream.

        A start_id of 0 preserves replay semantics. live_only=True moves the
        group cursor to the current tail even when recover_pending is enabled;
        in that combination only already-pending entries are reclaimed.
        """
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
        if live_only is None:
            live_only = start_id == "$"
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
            await self._prune_idle_consumer_records(stream_key, group, consumer_name)
            if live_only and not recover_pending:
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
                recover_pending=recover_pending,
                start_id=start_id,
                max_in_flight=max_in_flight,
                concurrency_class=concurrency_class,
                single_active_group=single_active_group,
                serialize_handlers=serialize_handlers,
            ),
            name=f"eventbus-{group}-{topic}",
        )
        sub = Subscription(
            topic_pattern=topic, group=group, consumer=consumer_name, _task=task
        )
        self._subscriptions.append(sub)
        return sub

    async def _invoke_handler_with_timeout(
        self, handler: EventHandler, event: Event
    ) -> EventResponse | None:
        """Bound market-data handler stalls so one delivery cannot pin a group."""
        if not event.topic.startswith("market."):
            return await handler(event)
        try:
            return await asyncio.wait_for(
                handler(event), timeout=MARKET_DATA_HANDLER_TIMEOUT_SECONDS
            )
        except asyncio.TimeoutError:
            self._handler_timeouts += 1
            logger.error(
                "market-data event handler exceeded its bounded completion time",
                extra={
                    "aitos_extra": {
                        "topic": event.topic,
                        "event_id": event.event_id,
                        "timeout_seconds": MARKET_DATA_HANDLER_TIMEOUT_SECONDS,
                    }
                },
            )
            raise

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
        self,
        stream_key: str,
        group: str,
        consumer: str,
        *,
        max_entries: int = PENDING_RECLAIM_BATCH_SIZE,
    ) -> list[tuple[Any, dict[str, Any]]]:
        """Reclaim a bounded, cursor-paginated slice of abandoned PEL entries.

        XAUTOCLAIM returns a continuation cursor. Ignoring it and always
        restarting at 0-0 repeatedly inspects the same first page, starving
        later pending IDs whenever the PEL is larger than COUNT.
        """
        max_entries = max(1, min(PENDING_RECLAIM_BATCH_SIZE, int(max_entries)))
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
                    count=max_entries,
                )
                if not isinstance(result, (list, tuple)) or len(result) < 2:
                    self._pending_reclaim_cursors.pop(cursor_key, None)
                    break
                page_entries = list(result[1])
                reclaimed.extend(page_entries)
                next_cursor = result[0]
                if isinstance(next_cursor, bytes):
                    next_cursor = next_cursor.decode()
                if not next_cursor or next_cursor == "0-0":
                    self._pending_reclaim_cursors.pop(cursor_key, None)
                    cursor = "0-0"
                    break
                cursor = str(next_cursor)
                self._pending_reclaim_cursors[cursor_key] = cursor
                if page_entries:
                    # Do not issue another XAUTOCLAIM before these entries
                    # are processed and ACKed. With a zero/small idle threshold,
                    # Redis may return the same just-claimed IDs to this consumer
                    # on the next page, causing duplicate handler execution.
                    break
        except (AttributeError, TypeError):
            # Older Redis clients without XAUTOCLAIM retain the legacy no-op
            # behavior; do not silently fall back to unsafe XPENDING scans.
            self._pending_reclaim_cursors.pop(cursor_key, None)
        except Exception as exc:
            # Keep the last acknowledged continuation cursor. A transient
            # Redis failure must retry the same PEL page rather than restarting
            # at 0-0 or silently skipping the remainder of the pending list.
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

    async def _prune_idle_consumer_records(
        self, stream_key: str, group: str, active_consumer: str
    ) -> None:
        """Remove old consumer identities only when they own no pending entries."""
        try:
            consumers = await self._redis.xinfo_consumers(stream_key, group)
            pruned: list[str] = []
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
                    or pending != 0
                    or idle < IDLE_CONSUMER_RECORD_PRUNE_IDLE_MS
                ):
                    continue
                await self._redis.xgroup_delconsumer(stream_key, group, name)
                self._stale_consumer_records_pruned += 1
                pruned.append(name)
            if pruned:
                logger.info(
                    "pruned idle Redis consumer records without pending entries",
                    extra={
                        "aitos_extra": {
                            "stream": stream_key,
                            "group": group,
                            "count": len(pruned),
                            "consumers": pruned[:20],
                        }
                    },
                )
        except (AttributeError, NotImplementedError):
            return
        except Exception as exc:
            logger.warning(
                "idle Redis consumer record pruning failed",
                extra={
                    "aitos_extra": {
                        "stream": stream_key,
                        "group": group,
                        "error": str(exc),
                    }
                },
            )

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
            from aitos.eventbus.consumer_fencing import (
                ack_current_consumer_entry,
            )

            await ack_current_consumer_entry(self._redis, stream_key, group, entry_id)
        except BaseException:
            self._consumer_ack_samples_ms.append(
                (time.perf_counter() - ack_started) * 1000.0
            )
            raise
        return (time.perf_counter() - ack_started) * 1000.0

    def _decode_stream_event(
        self, stream_key: str, entry_id: Any, fields: dict[str, Any]
    ) -> Event:
        """Decode one Redis entry once for all local consumer groups.

        Redis stream IDs are unique within a stream, while event_id protects
        against a stream being deleted and recreated with a reused millisecond
        ID. The cache is process-local, TTL-bounded and size-bounded; it is only
        an optimization and never participates in ACK/recovery correctness.
        """
        raw_event_id = fields.get("event_id", fields.get(b"event_id"))
        if isinstance(raw_event_id, (bytes, bytearray)):
            raw_event_id = raw_event_id.decode()
        if raw_event_id is None:
            self._decoded_event_cache_misses += 1
            decode_started = time.perf_counter()
            event = Event.from_wire(fields)
            self._decoded_event_decode_samples_ms.append(
                (time.perf_counter() - decode_started) * 1000.0
            )
            return event

        key = (stream_key, _stream_id_text(entry_id), str(raw_event_id))
        now = time.monotonic()
        cached = self._decoded_event_cache.get(key)
        if cached is not None:
            cached_at, event = cached
            if now - cached_at <= DECODED_EVENT_CACHE_TTL_SECONDS:
                self._decoded_event_cache.move_to_end(key)
                self._decoded_event_cache_hits += 1
                # Each handler gets an independent mutable top-level dict.
                # Nested JSON containers are frozen once on cache insertion,
                # so legacy top-level enrichment remains safe without repeating
                # a recursive deepcopy for every consumer group.
                copy_started = time.perf_counter()
                isolated = replace(event, payload=dict(event.payload))
                self._decoded_event_copy_samples_ms.append(
                    (time.perf_counter() - copy_started) * 1000.0
                )
                return isolated
            self._decoded_event_cache.pop(key, None)

        decode_started = time.perf_counter()
        event = Event.from_wire(fields)
        event_payload = _freeze_market_data_book_levels(event.payload)
        event = replace(event, payload=freeze_value(event_payload))
        self._decoded_event_decode_samples_ms.append(
            (time.perf_counter() - decode_started) * 1000.0
        )
        self._decoded_event_cache[key] = (now, event)
        self._decoded_event_cache_misses += 1
        while len(self._decoded_event_cache) > DECODED_EVENT_CACHE_MAX_ENTRIES:
            self._decoded_event_cache.popitem(last=False)
        copy_started = time.perf_counter()
        isolated = replace(event, payload=dict(event.payload))
        self._decoded_event_copy_samples_ms.append(
            (time.perf_counter() - copy_started) * 1000.0
        )
        return isolated

    async def _consume_loop(
        self,
        topic_pattern: str,
        group: str,
        consumer: str,
        handler: EventHandler,
        *,
        live_only: bool = False,
        recover_pending: bool = False,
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
                if stream_names:
                    # Rotate the first stream inspected so one busy symbol
                    # cannot permanently consume the global reclaim budget.
                    offset = self._reclaim_stream_offset % len(stream_names)
                    stream_names = stream_names[offset:] + stream_names[:offset]
                    self._reclaim_stream_offset = (offset + 1) % len(stream_names)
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
                if not live_only or recover_pending:
                    for stream_key in stream_names:
                        remaining = CONSUMER_BATCH_SIZE - len(pending_entries)
                        if remaining <= 0:
                            break
                        reclaimed = await self._reclaim_pending(
                            stream_key, group, consumer, max_entries=remaining
                        )
                        pending_entries.extend(
                            (stream_key, entry_id, fields)
                            for entry_id, fields in reclaimed
                        )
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
                    failures = 0
                    try:
                        event = self._decode_stream_event(entry[0], entry[1], fields)
                        # Preserve the exact Redis delivery identity through semantic
                        # adapters so durable inbox registration precedes handler ACK.
                        event = replace(
                            event,
                            delivery_context={
                                "stream_key": _stream_id_text(entry[0]),
                                "consumer_group": _stream_id_text(group),
                                "entry_id": _stream_id_text(entry[1]),
                            },
                        )
                    except Exception as exc:
                        if max_in_flight == 1:
                            fields["_delivery_attempts"] = MAX_DELIVERY_ATTEMPTS - 1
                        return None, None, exc, 1

                    response = None
                    error = None
                    attempts = MAX_DELIVERY_ATTEMPTS if max_in_flight == 1 else 1
                    for attempt in range(attempts):
                        try:
                            response = await self._invoke_handler_with_timeout(
                                handler, event
                            )
                            error = None
                            break
                        except Exception as exc:
                            failures += 1
                            error = exc
                            if max_in_flight != 1 or attempt + 1 >= attempts:
                                break
                            # Stateful consumers retry the same pending entry
                            # before reading later entries, preserving stream order.
                            self._retry_events += 1
                            await asyncio.sleep(POLL_INTERVAL_SECONDS)

                    if error is not None and max_in_flight == 1:
                        # Exhausted in-place retries: route this poison entry to
                        # the DLQ without appending it behind newer market events.
                        fields["_delivery_attempts"] = MAX_DELIVERY_ATTEMPTS - 1
                    return event, response, error, failures

                for offset in range(0, len(batches), max_in_flight):
                    chunk = batches[offset : offset + max_in_flight]
                    outcomes = await asyncio.gather(
                        *(deliver(entry) for entry in chunk)
                    )
                    for entry, outcome in zip(chunk, outcomes):
                        stream_key, entry_id, fields = entry
                        event, response, error, failures = outcome
                        self._handler_failures += failures
                        if error is not None:
                            self._last_error = str(error)[:500]
                            logger.error(
                                "event handler failed",
                                exc_info=(
                                    type(error),
                                    error,
                                    error.__traceback__,
                                ),
                                extra={
                                    "aitos_extra": {
                                        "stream": stream_key,
                                        "group": group,
                                        "entry_id": entry_id,
                                        "error": str(error),
                                        "handler_failures": failures,
                                    }
                                },
                            )
                            await self._handle_failed_event(
                                stream_key, group, entry_id, fields, error
                            )
                            continue

                        ack_failures = 0
                        while True:
                            try:
                                ack_latency_ms = await self._ack_with_telemetry(
                                    stream_key, group, entry_id
                                )
                                break
                            except Exception as exc:
                                ack_failures += 1
                                self._last_error = str(exc)[:500]
                                if ack_failures == 1:
                                    logger.warning(
                                        "event acknowledgement failed; retrying the same pending entry",
                                        extra={
                                            "aitos_extra": {
                                                "stream": stream_key,
                                                "group": group,
                                                "entry_id": entry_id,
                                            }
                                        },
                                    )
                                # The handler already succeeded. Keep this entry
                                # pending and block later entries until its ACK lands.
                                await asyncio.sleep(POLL_INTERVAL_SECONDS)

                        self._consumer_ack_samples_ms.append(ack_latency_ms)
                        self._acked_events += 1
                        self._last_acked_at = datetime.now(timezone.utc).isoformat()
                        if response is not None:
                            try:
                                await self._maybe_publish_response(event, response)
                            except Exception as exc:
                                # The source is already acknowledged; a reply
                                # failure must not requeue and reorder that source.
                                self._last_error = str(exc)[:500]
                                logger.exception(
                                    "event response publication failed after source ACK",
                                    extra={
                                        "aitos_extra": {
                                            "stream": stream_key,
                                            "group": group,
                                            "entry_id": entry_id,
                                        }
                                    },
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
        from .consumer_fencing import assert_current_consumer_fence

        await assert_current_consumer_fence()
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
            await assert_current_consumer_fence()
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
        await assert_current_consumer_fence()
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
