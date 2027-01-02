"""Bounded, per-stream concurrency for Redis Stream consumers."""

from __future__ import annotations

import asyncio
import fnmatch
import os
import time
from contextvars import ContextVar
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any

from aitos.logging_setup import get_logger

from .consumer_fencing import (
    LEASE_RETRY_INTERVAL_SECONDS,
    ConsumerLeaseLost,
    RedisConsumerLease,
    RedisConsumerLeaseManager,
    assert_current_consumer_fence,
    bind_consumer_lease,
    reset_consumer_lease,
)
from .redis_bus import (
    CONSUMER_BLOCK_MS,
    MAX_DELIVERY_ATTEMPTS,
    PENDING_RECLAIM_BATCH_SIZE,
)

logger = get_logger("aitos.eventbus")

_PERSISTENCE_WAIT_SECONDS: ContextVar[float] = ContextVar(
    "aitos_persistence_wait_seconds", default=0.0
)


def record_persistence_wait(seconds: float) -> None:
    """Attribute awaited durable-storage time to persistence, not handler work."""
    try:
        elapsed = max(0.0, float(seconds))
    except (TypeError, ValueError):
        return
    _PERSISTENCE_WAIT_SECONDS.set(_PERSISTENCE_WAIT_SECONDS.get() + elapsed)


DEFAULT_CONSUMER_CONCURRENCY = 8


def _redis_identity_text(value: Any) -> str:
    return value.decode() if isinstance(value, (bytes, bytearray)) else str(value)


def _bounded_read_count(batch_size: int, max_in_flight: int) -> int:
    """Never prefetch more entries into the PEL than this stream can process."""
    return max(1, min(int(batch_size), max(1, int(max_in_flight))))


MAX_CONSUMER_CONCURRENCY = 128
# Revisit the Pending Entries List while a consumer is running. A one-time
# startup reclaim strands entries that were delivered just before a previous
# process exited (they are not idle long enough during that first scan).
PENDING_RECLAIM_SCAN_INTERVAL_SECONDS = 5.0
LIVE_CONSUMER_CLEANUP_INTERVAL_SECONDS = 30.0


class PriorityConsumerGate:
    """Bounded concurrency that prioritizes critical handlers over bulk work.

    Unlike a static split between critical and default semaphores, this gate
    lets default consumers use every available slot when no critical consumer
    is waiting, while a waiting critical consumer takes the next freed slot
    ahead of waiting default consumers. Total in-flight work is still strictly
    bounded to ``total``.
    """

    def __init__(self, total: int) -> None:
        self._total = int(total)
        self._in_use = 0
        self._critical_waiters = 0
        self._cond = asyncio.Condition()

    @property
    def _value(self) -> int:
        return self._total - self._in_use

    @property
    def value(self) -> int:
        return self._value

    async def acquire(self, critical: bool = False) -> None:
        async with self._cond:
            if critical:
                self._critical_waiters += 1
                try:
                    await self._cond.wait_for(lambda: self._in_use < self._total)
                finally:
                    self._critical_waiters -= 1
            else:
                await self._cond.wait_for(
                    lambda: self._critical_waiters == 0 and self._in_use < self._total
                )
            self._in_use += 1

    def release(self) -> None:
        if self._in_use <= 0:
            raise ValueError("PriorityConsumerGate released without acquire")
        self._in_use -= 1

        # notify_all is required: waiting default consumers may become
        # eligible together when the critical wait queue drains.
        async def _notify() -> None:
            async with self._cond:
                self._cond.notify_all()

        asyncio.get_running_loop().create_task(_notify())

    def priority(self, *, critical: bool) -> "_PriorityAcquire":
        return _PriorityAcquire(self, critical=critical)

    async def __aenter__(self) -> "PriorityConsumerGate":
        await self.acquire(critical=False)
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


class _PriorityAcquire:
    def __init__(self, gate: PriorityConsumerGate, *, critical: bool) -> None:
        self._gate = gate
        self._critical = critical

    async def __aenter__(self) -> PriorityConsumerGate:
        await self._gate.acquire(critical=self._critical)
        return self._gate

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._gate.release()


def _process_consumer_semaphores(
    concurrency_class: str,
) -> tuple[asyncio.Semaphore, PriorityConsumerGate]:
    """Return class-scoped and process-wide priority gates for this loop.

    The process-wide gate enforces the total concurrency cap and gives
    latency-critical consumers priority without reserving idle capacity.
    """
    if concurrency_class not in {"default", "critical"}:
        raise ValueError("concurrency_class must be 'default' or 'critical'")
    loop = asyncio.get_running_loop()
    semaphores = getattr(loop, "_aitos_consumer_semaphores", None)
    if semaphores is None:
        total = consumer_concurrency()
        semaphores = {
            "global": PriorityConsumerGate(total),
            "critical": asyncio.Semaphore(total),
            "default": asyncio.Semaphore(total),
        }
        setattr(loop, "_aitos_consumer_semaphores", semaphores)
    return semaphores[concurrency_class], semaphores["global"]


def _process_consumer_semaphore() -> PriorityConsumerGate:
    """Backward-compatible access to the process-wide consumer cap."""
    return _process_consumer_semaphores("default")[1]


def consumer_concurrency() -> int:
    """Resolve concurrency from central tuning, preserving the legacy override."""
    raw = os.getenv("REDIS_CONSUMER_CONCURRENCY")
    if raw is not None:
        try:
            value = int(raw)
        except ValueError:
            # Preserve the historical compatibility contract for this legacy
            # variable. New AITOS_TUNING_* values remain strictly validated.
            return DEFAULT_CONSUMER_CONCURRENCY
        return max(1, min(MAX_CONSUMER_CONCURRENCY, value))

    # Lazy import avoids eventbus -> config -> application import cycles.
    from aitos.config.tuning import load_tuning_settings

    return load_tuning_settings().event_bus.consumer_concurrency


def install_eventbus_consumer_concurrency(event_bus_cls: type[Any]) -> None:
    """Install ordered per-stream consumption on EventBus.

    By default, a Redis Stream remains serial to preserve per-stream ordering.
    Durable append-only batch handlers may opt into bounded same-stream
    concurrency with max_in_flight. Independent streams also share the global
    REDIS_CONSUMER_CONCURRENCY semaphore.

    Older EventBus revisions exposed ``_process_message`` from the base
    consumer implementation. During the concurrency migration that method was
    removed while the installer still depended on it. Keep the processing
    primitive installed here as well so the monkey-patched consumer loop is
    self-contained and cannot crash at first delivery.
    """
    if getattr(event_bus_cls, "_ordered_concurrency_installed", False):
        return

    if not hasattr(event_bus_cls, "_process_message"):

        async def _process_message(
            self: Any,
            stream_key: str,
            entry_id: Any,
            fields: dict[str, Any],
            group: str,
            handler: Any,
        ) -> None:
            self._consumed_events += 1
            self._last_consumed_at = datetime.now(timezone.utc).isoformat()
            try:
                # Prefer the shared bounded decode cache when the bus provides
                # it; falling back to raw Event.from_wire silently defeated the
                # cache for the ordered-concurrency consumer loop.
                shared_decode = getattr(self, "_decode_stream_event", None)
                if callable(shared_decode):
                    event = shared_decode(stream_key, entry_id, fields)
                else:
                    event = self._event_from_wire(fields)
            except AttributeError:
                from aitos.core.contracts import Event

                try:
                    event = Event.from_wire(fields)
                except Exception as exc:
                    # A malformed wire entry is still a durable pending event.
                    # Route it through the same replacement/DLQ-before-ACK
                    # policy as handler failures instead of crashing the worker
                    # and reclaiming the same poison entry forever.
                    failure_handler = getattr(self, "_handle_failed_event", None)
                    if not callable(failure_handler):
                        raise
                    await assert_current_consumer_fence()
                    await failure_handler(
                        stream_key, group, entry_id, dict(fields), exc
                    )
                    return
            except Exception as exc:
                failure_handler = getattr(self, "_handle_failed_event", None)
                if not callable(failure_handler):
                    raise
                await assert_current_consumer_fence()
                await failure_handler(stream_key, group, entry_id, dict(fields), exc)
                return

            # This is the active bounded-concurrency consumer path. Attach the
            # Redis PEL identity here, after shared decoding and before any
            # telemetry/semantic handler wrappers can observe the Event.
            event = replace(
                event,
                delivery_context={
                    "stream_key": _redis_identity_text(stream_key),
                    "consumer_group": _redis_identity_text(group),
                    "entry_id": _redis_identity_text(entry_id),
                },
            )

            handler_started = time.perf_counter()
            response = None
            last_error: Exception | None = None
            for attempt in range(MAX_DELIVERY_ATTEMPTS):
                wait_token = _PERSISTENCE_WAIT_SECONDS.set(0.0)
                attempt_started = time.perf_counter()
                try:
                    await assert_current_consumer_fence()
                    response = await handler(event)
                    last_error = None
                except ConsumerLeaseLost:
                    raise
                except Exception as exc:
                    last_error = exc
                finally:
                    completion_ms = (time.perf_counter() - attempt_started) * 1000.0
                    persistence_wait_ms = _PERSISTENCE_WAIT_SECONDS.get() * 1000.0
                    _PERSISTENCE_WAIT_SECONDS.reset(wait_token)
                    completion_samples = getattr(
                        self, "_consumer_handler_completion_samples_ms", None
                    )
                    if completion_samples is not None:
                        completion_samples.append(completion_ms)
                    handler_samples = getattr(
                        self, "_consumer_handler_samples_ms", None
                    )
                    if handler_samples is not None:
                        handler_samples.append(
                            max(0.0, completion_ms - persistence_wait_ms)
                        )
                if last_error is None:
                    break
                self._handler_failures += 1
                if attempt + 1 < MAX_DELIVERY_ATTEMPTS:
                    self._retry_events += 1
                    logger.warning(
                        "event handler failed; retrying the same pending stream entry",
                        extra={
                            "aitos_extra": {
                                "stream": stream_key,
                                "group": group,
                                "entry_id": entry_id,
                                "attempt": attempt + 1,
                                "max_attempts": MAX_DELIVERY_ATTEMPTS,
                                "error": str(last_error),
                            }
                        },
                    )
                    await asyncio.sleep(min(0.05 * (2**attempt), 0.5))

            if last_error is not None:
                _record_consumer_error(
                    "redis_consumer_processing_error",
                    (time.perf_counter() - handler_started) * 1000.0,
                    event=event,
                    stream=stream_key,
                    group=group,
                )
                self._last_error = str(last_error)[:500]
                logger.exception(
                    "event handler failed after in-place retries",
                    exc_info=(
                        type(last_error),
                        last_error,
                        last_error.__traceback__,
                    ),
                    extra={
                        "aitos_extra": {
                            "stream": stream_key,
                            "group": group,
                            "entry_id": entry_id,
                            "error": str(last_error),
                        }
                    },
                )
                if hasattr(self, "_handle_failed_event"):
                    # Exhaust the original entry in place. The helper writes
                    # the DLQ record before ACKing the source, preserving order.
                    exhausted_fields = dict(fields)
                    exhausted_fields["_delivery_attempts"] = MAX_DELIVERY_ATTEMPTS - 1
                    await assert_current_consumer_fence()
                    await self._handle_failed_event(
                        stream_key, group, entry_id, exhausted_fields, last_error
                    )
                    return
                raise last_error

            handler_latency_ms = max(
                0.0, (time.perf_counter() - handler_started) * 1000.0
            )
            _record_consumer_timing(
                "redis_consumer_handler",
                handler_latency_ms,
                event=event,
                stream=stream_key,
                group=group,
            )
            ack_helper = getattr(self, "_ack_with_telemetry", None)
            while True:
                await assert_current_consumer_fence()
                ack_started = time.perf_counter()
                try:
                    if callable(ack_helper):
                        ack_latency_ms = await ack_helper(stream_key, group, entry_id)
                    else:
                        await self._redis.xack(stream_key, group, entry_id)
                        ack_latency_ms = (time.perf_counter() - ack_started) * 1000.0
                    break
                except asyncio.CancelledError:
                    raise
                except ConsumerLeaseLost:
                    raise
                except Exception as exc:
                    ack_samples = getattr(self, "_consumer_ack_samples_ms", None)
                    if ack_samples is not None:
                        ack_samples.append((time.perf_counter() - ack_started) * 1000.0)
                    self._last_error = str(exc)[:500]
                    logger.warning(
                        "event ACK failed; retaining and retrying the same pending entry",
                        extra={
                            "aitos_extra": {
                                "stream": stream_key,
                                "group": group,
                                "entry_id": entry_id,
                                "error": str(exc),
                            }
                        },
                    )
                    await asyncio.sleep(0.05)
            ack_samples = getattr(self, "_consumer_ack_samples_ms", None)
            if ack_samples is not None:
                ack_samples.append(ack_latency_ms)
            _record_consumer_timing(
                "redis_consumer_ack",
                ack_latency_ms,
                event=event,
                stream=stream_key,
                group=group,
            )
            self._acked_events += 1
            self._last_acked_at = datetime.now(timezone.utc).isoformat()
            if (
                response is not None
                and hasattr(response, "success")
                and hasattr(self, "_maybe_publish_response")
            ):
                try:
                    await self._maybe_publish_response(event, response)
                except Exception as exc:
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

        event_bus_cls._process_message = _process_message

    async def _consume_loop(
        self: Any,
        topic_pattern: str,
        group: str,
        consumer: str,
        handler: Any,
        *,
        live_only: bool = False,
        recover_pending: bool = False,
        start_id: str = "0",
        max_in_flight: int = 1,
        concurrency_class: str = "default",
        single_active_group: bool = False,
        serialize_handlers: bool | None = None,
    ) -> None:
        streams_seen: set[str] = set()
        stream_tasks: dict[str, asyncio.Task] = {}
        from aitos.config.tuning import load_tuning_settings

        batch_size = load_tuning_settings().event_bus.consumer_batch_size
        # The global semaphore caps total concurrency. A separate class
        # budget reserves a portion for latency-critical state consumers so
        # bulk ClickHouse persistence cannot occupy every process slot.
        class_semaphore, global_semaphore = _process_consumer_semaphores(
            concurrency_class
        )

        lease_managers = getattr(self, "_aitos_consumer_lease_managers", None)
        if not isinstance(lease_managers, dict):
            lease_managers = {}
            setattr(self, "_aitos_consumer_lease_managers", lease_managers)

        def _lease_manager_for(stream_topic: str) -> RedisConsumerLeaseManager:
            key = (
                ("group", group)
                if single_active_group
                else ("stream", group, stream_topic)
            )
            lease_manager = lease_managers.get(key)
            if lease_manager is None:
                scope = f"group:{group}" if single_active_group else stream_topic
                lease_manager = RedisConsumerLeaseManager(
                    self._redis,
                    group,
                    consumer,
                    scope=scope,
                    serialize_handlers=(
                        single_active_group
                        if serialize_handlers is None
                        else serialize_handlers
                    ),
                )
                lease_managers[key] = lease_manager
            return lease_manager

        async def _process_entry(
            stream_key: str,
            entry_id: Any,
            fields: dict[str, Any],
            active_lease: RedisConsumerLease,
        ) -> None:
            async def _run_handler() -> None:
                wait_started = time.perf_counter()
                async with class_semaphore:
                    async with global_semaphore.priority(
                        critical=(concurrency_class == "critical")
                    ):
                        wait_ms = (time.perf_counter() - wait_started) * 1000.0
                        wait_samples = getattr(
                            self, "_consumer_semaphore_wait_samples_ms", None
                        )
                        if wait_samples is not None:
                            wait_samples.append(wait_ms)
                        _record_consumer_timing(
                            "redis_consumer_semaphore_wait",
                            wait_ms,
                            stream=stream_key,
                            group=group,
                            concurrency_class=concurrency_class,
                        )
                        lease_token = bind_consumer_lease(
                            active_lease, stream=stream_key
                        )
                        try:
                            await self._process_message(
                                stream_key, entry_id, fields, group, handler
                            )
                        finally:
                            reset_consumer_lease(lease_token)

            handler_semaphore = active_lease.handler_semaphore
            if handler_semaphore is None:
                await _run_handler()
                return

            group_wait_started = time.perf_counter()
            await handler_semaphore.acquire()
            group_wait_ms = (time.perf_counter() - group_wait_started) * 1000.0
            _record_consumer_timing(
                "redis_consumer_group_serial_wait",
                group_wait_ms,
                stream=stream_key,
                group=group,
            )
            try:
                await _run_handler()
            finally:
                handler_semaphore.release()

        async def _consume_stream_owned(
            stream_topic: str, active_lease: RedisConsumerLease
        ) -> None:
            stream_key = f"stream:{stream_topic}"
            next_reclaim_at = 0.0
            next_live_cleanup_at = 0.0
            try:
                while True:
                    loop_time = asyncio.get_running_loop().time()
                    if (
                        live_only
                        and not recover_pending
                        and loop_time >= next_live_cleanup_at
                    ):
                        # Live-only groups must not replay abandoned history.
                        # Remove only old, inactive consumer identities; this
                        # bounds their PEL without touching the active reader.
                        cleanup = getattr(self, "_cleanup_idle_live_consumers", None)
                        if callable(cleanup):
                            await cleanup(stream_key, group, consumer)
                        next_live_cleanup_at = (
                            asyncio.get_running_loop().time()
                            + LIVE_CONSUMER_CLEANUP_INTERVAL_SECONDS
                        )

                    # Reclaim is deliberately part of the steady-state loop,
                    # not a one-shot startup action. On restart, entries can
                    # still be below min_idle_time during the first scan; if
                    # reclaim then stops permanently, those entries remain in
                    # the PEL forever and the group backlog grows without bound.
                    if (
                        not live_only or recover_pending
                    ) and asyncio.get_running_loop().time() >= next_reclaim_at:
                        pending = await self._reclaim_pending(
                            stream_key, group, consumer
                        )
                        cursor_pending = (
                            stream_key,
                            group,
                            consumer,
                        ) in getattr(self, "_pending_reclaim_cursors", {})
                        if pending:
                            batch_samples = getattr(self, "_consumer_batch_sizes", None)
                            if batch_samples is not None:
                                batch_samples.append(len(pending))
                            for offset in range(0, len(pending), max_in_flight):
                                chunk = pending[offset : offset + max_in_flight]
                                await asyncio.gather(
                                    *(
                                        _process_entry(
                                            stream_key, entry_id, fields, active_lease
                                        )
                                        for entry_id, fields in chunk
                                    )
                                )
                            next_reclaim_at = (
                                asyncio.get_running_loop().time()
                                if cursor_pending
                                else asyncio.get_running_loop().time()
                                + PENDING_RECLAIM_SCAN_INTERVAL_SECONDS
                            )
                            continue
                        if cursor_pending:
                            # No eligible IDs on this page does not mean the
                            # full PEL has been scanned. Resume at the saved cursor.
                            next_reclaim_at = asyncio.get_running_loop().time()
                            continue
                        next_reclaim_at = (
                            asyncio.get_running_loop().time()
                            + PENDING_RECLAIM_SCAN_INTERVAL_SECONDS
                        )

                    try:
                        # A finite Redis block bounds cancellation latency. A
                        # second outer timeout is intentionally avoided: it can
                        # cancel a healthy read during transient Redis latency.
                        read_started = time.perf_counter()
                        try:
                            resp = await self._redis.xreadgroup(
                                groupname=group,
                                consumername=consumer,
                                streams={stream_key: ">"},
                                count=_bounded_read_count(batch_size, max_in_flight),
                                block=CONSUMER_BLOCK_MS,
                            )
                        finally:
                            read_samples = getattr(
                                self, "_consumer_read_samples_ms", None
                            )
                            if read_samples is not None:
                                read_samples.append(
                                    (time.perf_counter() - read_started) * 1000.0
                                )
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.error(
                            "xreadgroup error",
                            extra={
                                "aitos_extra": {
                                    "stream": stream_key,
                                    "group": group,
                                    "error": str(exc),
                                }
                            },
                        )
                        await asyncio.sleep(1.0)
                        continue
                    batch_samples = getattr(self, "_consumer_batch_sizes", None)
                    if not resp:
                        if batch_samples is not None:
                            batch_samples.append(0)
                        # XREADGROUP BLOCK already waited for new data and
                        # returns immediately when an entry arrives. Sleeping
                        # again here adds avoidable delivery latency after an
                        # idle read; keep the finite Redis block as the poll
                        # cadence and reserve backoff for actual Redis errors.
                        continue
                    if batch_samples is not None:
                        batch_samples.append(sum(len(messages) for _, messages in resp))
                    for returned_stream, messages in resp:
                        if isinstance(returned_stream, bytes):
                            returned_stream = returned_stream.decode()
                        for offset in range(0, len(messages), max_in_flight):
                            chunk = messages[offset : offset + max_in_flight]
                            await asyncio.gather(
                                *(
                                    _process_entry(
                                        returned_stream, entry_id, fields, active_lease
                                    )
                                    for entry_id, fields in chunk
                                )
                            )
            except asyncio.CancelledError:
                raise
            finally:
                cursors = getattr(self, "_pending_reclaim_cursors", None)
                if cursors is not None:
                    cursors.pop((stream_key, group, consumer), None)

        async def consume_stream(stream_topic: str) -> None:
            """Run this stream under its scoped fenced consumer lease."""
            lease_manager = _lease_manager_for(stream_topic)
            while True:
                try:
                    active_lease = await lease_manager.attach()
                except ConsumerLeaseLost:
                    await asyncio.sleep(LEASE_RETRY_INTERVAL_SECONDS)
                    continue

                lost_task = asyncio.create_task(
                    lease_manager.wait_lost(),
                    name=f"consumer-group-lease-lost-{group}",
                )
                worker_task = asyncio.create_task(
                    _consume_stream_owned(stream_topic, active_lease),
                    name=f"consumer-owned-{stream_topic}",
                )
                lease_lost = False
                try:
                    done, _ = await asyncio.wait(
                        {lost_task, worker_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if lost_task in done:
                        lease_lost = True
                        # Cancel in-flight handlers before any stale state write
                        # or ACK can proceed under the expired group epoch.
                        worker_task.cancel()
                        await asyncio.gather(worker_task, return_exceptions=True)
                    elif worker_task in done:
                        try:
                            await worker_task
                        except ConsumerLeaseLost:
                            lease_lost = True
                            lease_manager.mark_lost()
                finally:
                    for task in (worker_task, lost_task):
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(worker_task, lost_task, return_exceptions=True)
                    await lease_manager.detach()

                if lease_lost:
                    logger.warning(
                        "consumer group lease lost; all group streams are pausing",
                        extra={"aitos_extra": {"group": group, "stream": stream_topic}},
                    )
                    await asyncio.sleep(LEASE_RETRY_INTERVAL_SECONDS)

        def _on_stream_task_done(topic: str, task: asyncio.Task) -> None:
            # A completed older task must never remove a newer replacement.
            if stream_tasks.get(topic) is task:
                stream_tasks.pop(topic, None)
            if task.cancelled():
                return
            try:
                error = task.exception()
            except asyncio.CancelledError:
                return
            if error is not None:
                logger.error(
                    "stream consumer task exited; supervisor will restart it",
                    exc_info=(type(error), error, error.__traceback__),
                    extra={
                        "aitos_extra": {
                            "stream": topic,
                            "group": group,
                            "consumer": consumer,
                        }
                    },
                )
            else:
                logger.warning(
                    "stream consumer task exited unexpectedly; supervisor will restart it",
                    extra={
                        "aitos_extra": {
                            "stream": topic,
                            "group": group,
                            "consumer": consumer,
                        }
                    },
                )

        try:
            while True:
                if "*" in topic_pattern:
                    matching = {
                        t
                        for t in self._known_topics
                        if fnmatch.fnmatch(t, topic_pattern)
                    }
                    new_streams = matching - streams_seen
                    for stream_topic in sorted(new_streams):
                        await self._ensure_group(
                            f"stream:{stream_topic}",
                            group,
                            start_id=start_id,
                            reset_existing=False,
                        )
                    streams_seen |= matching
                else:
                    streams_seen = {topic_pattern}
                    await self._ensure_group(
                        f"stream:{topic_pattern}",
                        group,
                        start_id=start_id,
                        reset_existing=False,
                    )

                for stream_topic in sorted(streams_seen):
                    task = stream_tasks.get(stream_topic)
                    if task is None or task.done():
                        task = asyncio.create_task(
                            consume_stream(stream_topic),
                            name=f"consume-stream-{stream_topic}",
                        )
                        stream_tasks[stream_topic] = task
                        task.add_done_callback(
                            lambda completed, topic=stream_topic: _on_stream_task_done(
                                topic, completed
                            )
                        )
                await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            tasks = list(stream_tasks.values())
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            raise

    event_bus_cls._consume_loop = _consume_loop
    event_bus_cls._ordered_concurrency_installed = True


def _record_consumer_timing(
    stage: str,
    latency_ms: float,
    *,
    event: Any | None = None,
    stream: str = "",
    group: str = "",
    concurrency_class: str = "default",
) -> None:
    """Best-effort stage timing; never let diagnostics affect event handling."""
    try:
        from aitos.forensics.data_flow_hooks import (
            note_trace,
            record_input,
            record_output,
        )

        symbol = str(
            getattr(event, "symbol", "")
            or getattr(getattr(event, "data", None), "symbol", "")
            or ""
        ).upper()
        trace_id = getattr(event, "trace_id", None) if event is not None else None
        record_input(stage, symbol=symbol)
        record_output(stage, symbol=symbol, latency_ms=max(0.0, latency_ms))
        note_trace(
            trace_id=trace_id,
            stage=stage,
            symbol=symbol,
            latency_ms=max(0.0, latency_ms),
            extra={
                "stream": stream,
                "group": group,
                "concurrency_class": concurrency_class,
            },
        )
    except Exception:
        pass


def _record_consumer_error(
    stage: str,
    latency_ms: float,
    *,
    event: Any | None = None,
    stream: str = "",
    group: str = "",
) -> None:
    """Record handler failure timing without changing the ACK/retry behavior."""
    try:
        from aitos.forensics.data_flow_hooks import (
            note_trace,
            record_error,
            record_input,
            record_output,
        )

        symbol = str(
            getattr(event, "symbol", "")
            or getattr(getattr(event, "data", None), "symbol", "")
            or ""
        ).upper()
        trace_id = getattr(event, "trace_id", None) if event is not None else None
        record_input(stage, symbol=symbol)
        record_output(stage, symbol=symbol, latency_ms=max(0.0, latency_ms))
        record_error(stage, symbol=symbol, issue="processing_error")
        note_trace(
            trace_id=trace_id,
            stage=stage,
            symbol=symbol,
            latency_ms=max(0.0, latency_ms),
            extra={"stream": stream, "group": group, "outcome": "error"},
        )
    except Exception:
        pass
