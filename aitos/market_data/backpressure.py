"""Bounded queue primitive with explicit overflow telemetry."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

T = TypeVar("T")


@dataclass(slots=True)
class QueueStats:
    capacity: int
    accepted: int = 0
    dropped: int = 0
    depth: int = 0
    replaced_oldest: int = 0
    coalesced: int = 0


@dataclass(slots=True)
class _QueueEntry(Generic[T]):
    """Mutable queue node so keyed latest-value updates do not scan the deque."""

    item: T
    coalesce_key: object | None = None
    indexed: bool = False


class BoundedMarketQueue(Generic[T]):
    """A bounded queue with O(1) keyed coalescing and latest-wins overflow."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._queue: asyncio.Queue[_QueueEntry[T]] = asyncio.Queue(maxsize=capacity)
        self._coalesced_by_key: dict[object, _QueueEntry[T]] = {}
        self.stats = QueueStats(capacity=capacity)

    def _index(self, entry: _QueueEntry[T]) -> None:
        if entry.indexed:
            self._coalesced_by_key[entry.coalesce_key] = entry

    def _unindex(self, entry: _QueueEntry[T]) -> None:
        if (
            entry.indexed
            and self._coalesced_by_key.get(entry.coalesce_key) is entry
        ):
            self._coalesced_by_key.pop(entry.coalesce_key, None)

    def _put_latest_entry(
        self,
        entry: _QueueEntry[T],
        *,
        can_replace: Callable[[T], bool] | None = None,
    ) -> bool:
        try:
            self._queue.put_nowait(entry)
        except asyncio.QueueFull:
            replaceable = can_replace or (lambda _queued: True)
            queue_items = self._queue._queue
            victim = next(
                (
                    queued
                    for queued in queue_items
                    if replaceable(queued.item)
                ),
                None,
            )
            if victim is None:
                self.stats.dropped += 1
                self.stats.depth = self._queue.qsize()
                return False
            queue_items.remove(victim)
            self._unindex(victim)
            self._queue.task_done()
            self.stats.dropped += 1
            self.stats.replaced_oldest += 1
            try:
                self._queue.put_nowait(entry)
            except asyncio.QueueFull:
                self.stats.depth = self._queue.qsize()
                return False
        self._index(entry)
        self.stats.accepted += 1
        self.stats.depth = self._queue.qsize()
        return True

    def put_nowait(self, item: T) -> bool:
        """Enqueue without blocking; reject when full for compatibility."""
        try:
            self._queue.put_nowait(_QueueEntry(item))
        except asyncio.QueueFull:
            self.stats.dropped += 1
            self.stats.depth = self._queue.qsize()
            return False
        self.stats.accepted += 1
        self.stats.depth = self._queue.qsize()
        return True

    def put_latest_nowait(
        self,
        item: T,
        *,
        can_replace: Callable[[T], bool] | None = None,
    ) -> bool:
        """Enqueue immediately, replacing the oldest eligible item when full.

        A caller can protect sequence-critical state (for example order-book
        snapshots/deltas) from being evicted by a latest-wins ticker/trade burst.
        If every queued item is protected, reject the incoming item explicitly.
        This operation never waits for a slow downstream consumer.
        """
        return self._put_latest_entry(_QueueEntry(item), can_replace=can_replace)

    def put_coalesced_nowait(
        self,
        item: T,
        *,
        key: Callable[[T], object],
        can_replace: Callable[[T], bool] | None = None,
    ) -> bool:
        """Replace an existing same-key item in O(1), preserving its FIFO slot.

        The deque is scanned only for a new item that arrives when the queue is
        full and needs overflow replacement. Normal ticker updates use the
        keyed index and mutate the existing queue node in place.
        """
        item_key = key(item)
        hash(item_key)  # Fail clearly for unsupported, unhashable coalescing keys.
        replaceable = can_replace or (lambda _queued: True)
        existing = self._coalesced_by_key.get(item_key)
        if existing is not None and replaceable(existing.item):
            existing.item = item
            self.stats.dropped += 1
            self.stats.coalesced += 1
            self.stats.accepted += 1
            self.stats.depth = self._queue.qsize()
            return True
        return self._put_latest_entry(
            _QueueEntry(item, coalesce_key=item_key, indexed=True),
            can_replace=replaceable,
        )

    def put_front_nowait(self, item: T) -> bool:
        """Requeue a failed publish ahead of newer market events without waiting."""
        entry = _QueueEntry(item)
        try:
            self._queue.put_nowait(entry)
        except asyncio.QueueFull:
            self.stats.dropped += 1
            self.stats.depth = self._queue.qsize()
            return False
        # put_nowait accounts for unfinished tasks and wakes any waiter; move
        # only the just-appended item to the head while still on the event loop.
        self._queue._queue.appendleft(self._queue._queue.pop())
        self.stats.accepted += 1
        self.stats.depth = self._queue.qsize()
        return True

    def get_nowait(self) -> T:
        entry = self._queue.get_nowait()
        self._unindex(entry)
        self.stats.depth = self._queue.qsize()
        return entry.item

    async def get(self) -> T:
        entry = await self._queue.get()
        self._unindex(entry)
        self.stats.depth = self._queue.qsize()
        return entry.item

    def task_done(self) -> None:
        self._queue.task_done()

    def qsize(self) -> int:
        depth = self._queue.qsize()
        self.stats.depth = depth
        return depth

    def snapshot(self) -> dict[str, int]:
        depth = self._queue.qsize()
        self.stats.depth = depth
        return {
            "capacity": self.stats.capacity,
            "depth": depth,
            "accepted": self.stats.accepted,
            "dropped": self.stats.dropped,
            "replaced_oldest": self.stats.replaced_oldest,
            "coalesced": self.stats.coalesced,
        }
