"""Bounded queue primitive with explicit overflow telemetry."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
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


class _IndexedDeque(Generic[T]):
    """Deque-compatible raw-item storage with O(1) removal by object identity."""

    def __init__(self) -> None:
        self._items: OrderedDict[int, T] = OrderedDict()

    def append(self, item: T) -> None:
        self._items[id(item)] = item

    def appendleft(self, item: T) -> None:
        self._items[id(item)] = item
        self._items.move_to_end(id(item), last=False)

    def popleft(self) -> T:
        return self._items.popitem(last=False)[1]

    def pop(self) -> T:
        return self._items.popitem(last=True)[1]

    def remove(self, item: T) -> None:
        del self._items[id(item)]

    def __iter__(self):
        return iter(self._items.values())

    def __len__(self) -> int:
        return len(self._items)

    def __bool__(self) -> bool:
        return bool(self._items)


class BoundedMarketQueue(Generic[T]):
    """A bounded queue with O(1) keyed coalescing and latest-wins overflow."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._queue: asyncio.Queue[T] = asyncio.Queue(maxsize=capacity)
        # asyncio.Queue only requires append/popleft/len/iteration from its
        # backing store. OrderedDict adds O(1) removal of a known item while
        # keeping the queue's public/internal iteration values as raw T objects.
        self._queue._queue = _IndexedDeque()
        self._coalesced_by_key: dict[object, T] = {}
        self._coalesced_key_by_item_id: dict[int, object] = {}
        self.stats = QueueStats(capacity=capacity)

    def _index(self, item: T, item_key: object) -> None:
        self._coalesced_by_key[item_key] = item
        self._coalesced_key_by_item_id[id(item)] = item_key

    def _unindex(self, item: T) -> None:
        item_key = self._coalesced_key_by_item_id.pop(id(item), _MISSING)
        if item_key is not _MISSING and self._coalesced_by_key.get(item_key) is item:
            self._coalesced_by_key.pop(item_key, None)

    def _put_latest_item(
        self,
        item: T,
        *,
        can_replace: Callable[[T], bool] | None = None,
        coalesce_key: object = _MISSING,
    ) -> bool:
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            replaceable = can_replace or (lambda _queued: True)
            queue_items = self._queue._queue
            victim = next(
                (queued for queued in queue_items if replaceable(queued)),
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
                self._queue.put_nowait(item)
            except asyncio.QueueFull:
                self.stats.depth = self._queue.qsize()
                return False
        if coalesce_key is not _MISSING:
            self._index(item, coalesce_key)
        self.stats.accepted += 1
        self.stats.depth = self._queue.qsize()
        return True

    def put_nowait(self, item: T) -> bool:
        """Enqueue without blocking; reject when full for compatibility."""
        try:
            self._queue.put_nowait(item)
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
        return self._put_latest_item(item, can_replace=can_replace)

    def put_coalesced_nowait(
        self,
        item: T,
        *,
        key: Callable[[T], object],
        can_replace: Callable[[T], bool] | None = None,
    ) -> bool:
        """Move a same-key latest value to the FIFO tail in O(1).

        The indexed backing store removes the prior item by identity in O(1).
        The deque is scanned only when a *new* key arrives while the queue is
        full and an overflow victim must be selected.
        """
        item_key = key(item)
        hash(item_key)  # Fail clearly for unsupported, unhashable coalescing keys.
        replaceable = can_replace or (lambda _queued: True)
        existing = self._coalesced_by_key.get(item_key)
        if existing is not None and replaceable(existing):
            self._queue._queue.remove(existing)
            self._unindex(existing)
            self._queue.task_done()
            self.stats.dropped += 1
            self.stats.coalesced += 1
            return self._put_latest_item(
                item,
                can_replace=replaceable,
                coalesce_key=item_key,
            )
        return self._put_latest_item(
            item,
            can_replace=replaceable,
            coalesce_key=item_key,
        )

    def put_front_nowait(self, item: T) -> bool:
        """Requeue a failed publish ahead of newer market events without waiting."""
        try:
            self._queue.put_nowait(item)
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
        item = self._queue.get_nowait()
        self._unindex(item)
        self.stats.depth = self._queue.qsize()
        return item

    async def get(self) -> T:
        item = await self._queue.get()
        self._unindex(item)
        self.stats.depth = self._queue.qsize()
        return item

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


_MISSING = object()
