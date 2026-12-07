"""Resilient raw-depth collector for the BTC/LTC research tier."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Any

from .contracts import MarketEvent
from .deep_orderbook import DEEP_SYMBOLS, DeepOrderBookStore


class DeepOrderBookCollector:
    """Collect every deep delta into a bounded durable writer queue."""

    def __init__(
        self,
        adapter: object,
        store: DeepOrderBookStore,
        *,
        symbols: tuple[str, ...] = tuple(sorted(DEEP_SYMBOLS)),
        queue_capacity: int = 20_000,
        retry_delay_seconds: float = 0.5,
        batch_size: int = 250,
        batch_wait_seconds: float = 0.01,
        shutdown_timeout_seconds: float = 30.0,
    ) -> None:
        self._adapter = adapter
        self._store = store
        self._symbols = tuple(s.upper() for s in symbols if s.upper() in DEEP_SYMBOLS)
        self._queue: asyncio.Queue[tuple[MarketEvent, float]] = asyncio.Queue(
            maxsize=queue_capacity
        )
        self._retry_delay = max(0.1, retry_delay_seconds)
        self._batch_size = max(1, batch_size)
        self._batch_wait = max(0.0, batch_wait_seconds)
        self._shutdown_timeout = max(0.0, shutdown_timeout_seconds)
        self._producer: asyncio.Task | None = None
        self._writer: asyncio.Task | None = None
        self._running = False
        self._received = 0
        self._queued = 0
        self._persist_errors = 0
        self._persisted_batches = 0
        self._shutdown_dropped = 0
        self._queue_wait_samples_ms: deque[float] = deque(maxlen=2048)
        self._batch_fill_samples_ms: deque[float] = deque(maxlen=2048)
        self._persist_samples_ms: deque[float] = deque(maxlen=2048)
        self._batch_sizes: deque[int] = deque(maxlen=2048)

    async def start(self) -> None:
        if self._running or not self._symbols:
            return
        await self._store.initialize()
        self._running = True
        self._producer = asyncio.create_task(
            self._produce(), name="deep-orderbook-producer"
        )
        self._writer = asyncio.create_task(self._write(), name="deep-orderbook-writer")

    async def stop(self) -> None:
        self._running = False
        producer = self._producer
        if producer is not None:
            producer.cancel()
            await asyncio.gather(producer, return_exceptions=True)
        self._producer = None

        writer = self._writer
        if writer is not None:
            try:
                await asyncio.wait_for(
                    asyncio.shield(writer), timeout=self._shutdown_timeout
                )
            except asyncio.TimeoutError:
                writer.cancel()
                await asyncio.gather(writer, return_exceptions=True)
                while not self._queue.empty():
                    try:
                        self._queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    else:
                        self._queue.task_done()
                        self._shutdown_dropped += 1
            self._writer = None

    async def _produce(self) -> None:
        stream = self._adapter.stream_order_book_deltas
        while self._running:
            try:
                async for event in stream(list(self._symbols)):
                    if not self._running:
                        return
                    self._received += 1
                    await self._queue.put((event, time.perf_counter()))
                    self._queued += 1
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(self._retry_delay)

    @staticmethod
    def _summary(samples: deque[float]) -> dict[str, float | int]:
        ordered = sorted(samples)
        if not ordered:
            return {
                "count": 0,
                "p50_ms": 0.0,
                "p95_ms": 0.0,
                "p99_ms": 0.0,
                "max_ms": 0.0,
            }
        return {
            "count": len(ordered),
            "p50_ms": round(ordered[int((len(ordered) - 1) * 0.50)], 3),
            "p95_ms": round(ordered[int((len(ordered) - 1) * 0.95)], 3),
            "p99_ms": round(ordered[int((len(ordered) - 1) * 0.99)], 3),
            "max_ms": round(ordered[-1], 3),
        }

    async def _write(self) -> None:
        while self._running or not self._queue.empty():
            try:
                first = await asyncio.wait_for(
                    self._queue.get(), timeout=max(self._batch_wait, 0.01)
                )
            except asyncio.TimeoutError:
                continue
            batch = [first]
            pending_groups: list[list[tuple[MarketEvent, float]]] = []
            try:
                batch_started = time.perf_counter()
                deadline = asyncio.get_running_loop().time() + self._batch_wait
                while len(batch) < self._batch_size:
                    try:
                        batch.append(self._queue.get_nowait())
                        continue
                    except asyncio.QueueEmpty:
                        remaining = deadline - asyncio.get_running_loop().time()
                        if remaining <= 0:
                            break
                    try:
                        batch.append(
                            await asyncio.wait_for(
                                self._queue.get(), timeout=remaining
                            )
                        )
                    except asyncio.TimeoutError:
                        break

                dequeued_at = time.perf_counter()
                self._batch_sizes.append(len(batch))
                self._batch_fill_samples_ms.append(
                    max(0.0, dequeued_at - batch_started) * 1000.0
                )
                for _, enqueued_at in batch:
                    self._queue_wait_samples_ms.append(
                        max(0.0, dequeued_at - enqueued_at) * 1000.0
                    )

                for item in batch:
                    for group in pending_groups:
                        if group[0][0].event_type is item[0].event_type:
                            group.append(item)
                            break
                    else:
                        pending_groups.append([item])

                while pending_groups:
                    group = pending_groups[0]
                    events = [event for event, _ in group]
                    while True:
                        persist_started = time.perf_counter()
                        try:
                            # Keep each insert batch homogeneous. If a second
                            # table write fails, a successful first table write
                            # is not replayed as part of the retry.
                            await self._store.persist_many(events)
                            self._persist_samples_ms.append(
                                (time.perf_counter() - persist_started) * 1000.0
                            )
                            self._persisted_batches += 1
                            pending_groups.pop(0)
                            for _ in group:
                                self._queue.task_done()
                            break
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            self._persist_samples_ms.append(
                                (time.perf_counter() - persist_started) * 1000.0
                            )
                            self._persist_errors += 1
                            await asyncio.sleep(self._retry_delay)
            except asyncio.CancelledError:
                uncompleted = (
                    [item for group in pending_groups for item in group]
                    if pending_groups
                    else batch
                )
                self._shutdown_dropped += len(uncompleted)
                for _ in uncompleted:
                    self._queue.task_done()
                raise

    def snapshot(self) -> dict[str, Any]:
        deep = self._store.snapshot()
        return {
            "running": self._running,
            "symbols": list(self._symbols),
            "queue_depth": self._queue.qsize(),
            "queue_capacity": self._queue.maxsize,
            "received": self._received,
            "queued": self._queued,
            "persist_errors": self._persist_errors,
            "persisted_batches": self._persisted_batches,
            "batch_size": self._batch_size,
            "shutdown_dropped": self._shutdown_dropped,
            "queue_wait": self._summary(self._queue_wait_samples_ms),
            "batch_fill": self._summary(self._batch_fill_samples_ms),
            "persist_round_trip": self._summary(self._persist_samples_ms),
            "batch_size_samples": self._summary(
                deque(float(size) for size in self._batch_sizes)
            ),
            **deep,
        }
