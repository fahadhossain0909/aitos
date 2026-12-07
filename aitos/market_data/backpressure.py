"""Bounded queue primitive with explicit overflow telemetry."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

T = TypeVar("T")
_MISSING = object()


@dataclass(slots=True)
class QueueStats:
    capacity: int
    accepted: int = 0
    dropped: int = 0
    depth: int = 0
    replaced_oldest: int = 0
    coalesced: int = 0


class _IndexedDeque(Generic[T]):
    """Deque-compatible raw-item storage with O(1) removal of a known node."""

    def __init__(self) -> None:
        self._items: OrderedDict[int, T] = OrderedDict()
        # Most queued objects occur exactly once. Store a single integer token
        # for that common case and allocate a small ordered token map only when
        # the same object instance is enqueued more than once.
        self._tokens_by_identity: dict[int, int | OrderedDict[int, None]] = {}
        self._next_token = 0
        self.last_added_token: int | None = None
        self.last_removed_token: int | None = None

    def _append(self, item: T, *, first: bool) -> None:
        self._next_token += 1
        token = self._next_token
        self._items[token] = item
        if first:
            self._items.move_to_end(token, last=False)
        identity = id(item)
        previous = self._tokens_by_identity.get(identity)
        if previous is None:
            self._tokens_by_identity[identity] = token
        elif isinstance(previous, int):
            self._tokens_by_identity[identity] = OrderedDict(
                ((previous, None), (token, None))
            )
        else:
            previous[token] = None
        self.last_added_token = token

    def _forget(self, token: int, item: T) -> None:
        identity = id(item)
        tokens = self._tokens_by_identity.get(identity)
        if tokens == token:
            self._tokens_by_identity.pop(identity, None)
        elif isinstance(tokens, OrderedDict):
            tokens.pop(token, None)
            if len(tokens) == 1:
                self._tokens_by_identity[identity] = next(iter(tokens))
            elif not tokens:
                self._tokens_by_identity.pop(identity, None)
        self.last_removed_token = token

    def append(self, item: T) -> None:
        self._append(item, first=False)

    def appendleft(self, item: T) -> None:
        self._append(item, first=True)

    def popleft(self) -> T:
        token, item = self._items.popitem(last=False)
        self._forget(token, item)
        return item

    def pop(self) -> T:
        token, item = self._items.popitem(last=True)
        self._forget(token, item)
        return item

    def remove(self, item: T) -> int:
        """Remove the newest queued occurrence of this object and return its token."""
        identity = id(item)
        tokens = self._tokens_by_identity[identity]
        if isinstance(tokens, int):
            token = tokens
            self._tokens_by_identity.pop(identity, None)
        else:
            token = next(reversed(tokens))
            tokens.pop(token)
            if len(tokens) == 1:
                self._tokens_by_identity[identity] = next(iter(tokens))
            elif not tokens:
                self._tokens_by_identity.pop(identity, None)
        del self._items[token]
        self.last_removed_token = token
        return token

    def remove_token(self, token: int) -> T:
        item = self._items.pop(token)
        self._forget(token, item)
        return item

    def token_for(self, item: T) -> int:
        tokens = self._tokens_by_identity[id(item)]
        return tokens if isinstance(tokens, int) else next(reversed(tokens))

    def __getitem__(self, index: int | slice):
        # Compatibility for diagnostics/tests that inspect the underlying queue.
        return list(self._items.values())[index]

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
        # backing store. OrderedDict adds O(1) removal of a known node while
        # keeping the queue's internal iteration values as raw T objects.
        self._queue._queue = _IndexedDeque()
        self._coalesced_by_key: OrderedDict[object, tuple[T, int]] = OrderedDict()
        self._coalesced_key_by_token: dict[int, object] = {}
        self._replaceable_by_token: OrderedDict[int, T] = OrderedDict()
        # Compatibility for legacy put_nowait items. The Paper gateway hot
        # path never uses these unkeyed inserts for ticker frames.
        self._legacy_unindexed_tokens: set[int] = set()
        self.stats = QueueStats(capacity=capacity)

    def _index(self, item: T, item_key: object) -> None:
        token = self._queue._queue.last_added_token
        if token is None:
            raise RuntimeError("queue did not expose the token for the appended item")
        self._coalesced_by_key[item_key] = (item, token)
        self._coalesced_by_key.move_to_end(item_key)
        self._coalesced_key_by_token[token] = item_key

    def _unindex(self, item: T, token: int | None) -> None:
        if token is None:
            return
        self._replaceable_by_token.pop(token, None)
        item_key = self._coalesced_key_by_token.pop(token, _MISSING)
        if item_key is _MISSING:
            return
        indexed = self._coalesced_by_key.get(item_key)
        if indexed is not None and indexed[1] == token and indexed[0] is item:
            self._coalesced_by_key.pop(item_key, None)

    def _forget_legacy(self, token: int | None) -> None:
        if token is not None:
            self._legacy_unindexed_tokens.discard(token)

    def _put_latest_item(
        self,
        item: T,
        *,
        can_replace: Callable[[T], bool] | None = None,
        coalesce_key: object = _MISSING,
        indexed_only: bool = False,
    ) -> bool:
        replaceable = can_replace or (lambda _queued: True)
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            victim: T | None = None
            victim_token: int | None = None
            if not indexed_only:
                # Preserve generic queue FIFO semantics for callers that mix
                # put_nowait and put_latest_nowait.
                queue_items = self._queue._queue
                victim = next(
                    (queued for queued in queue_items if replaceable(queued)),
                    None,
                )
                if victim is not None:
                    victim_token = queue_items.remove(victim)
            else:
                # The Paper gateway indexes every replaceable ticker/trade.
                # Its hot path can evict the oldest eligible event without
                # scanning protected book snapshots/deltas or the full queue.
                for token, queued in self._replaceable_by_token.items():
                    if replaceable(queued):
                        victim = queued
                        victim_token = token
                        self._queue._queue.remove_token(token)
                        break
            if victim is None or victim_token is None:
                self.stats.dropped += 1
                self.stats.depth = self._queue.qsize()
                return False
            self._unindex(victim, victim_token)
            self._forget_legacy(victim_token)
            self._queue.task_done()
            self.stats.dropped += 1
            self.stats.replaced_oldest += 1
            try:
                self._queue.put_nowait(item)
            except asyncio.QueueFull:
                self.stats.depth = self._queue.qsize()
                return False
        token = self._queue._queue.last_added_token
        if token is None:
            raise RuntimeError("queue did not expose the token for the appended item")
        if coalesce_key is not _MISSING:
            self._index(item, coalesce_key)
        if replaceable(item):
            self._replaceable_by_token[token] = item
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
        token = self._queue._queue.last_added_token
        if token is not None:
            self._legacy_unindexed_tokens.add(token)
        self.stats.accepted += 1
        self.stats.depth = self._queue.qsize()
        return True

    def put_latest_nowait(
        self,
        item: T,
        *,
        can_replace: Callable[[T], bool] | None = None,
        indexed_only: bool = False,
    ) -> bool:
        """Enqueue immediately, replacing the oldest eligible item when full.

        A caller can protect sequence-critical state (for example order-book
        snapshots/deltas) from being evicted by a latest-wins ticker/trade burst.
        With indexed_only=True, only indexed replaceable items are considered and
        a full protected queue is rejected without a linear scan.
        This operation never waits for a slow downstream consumer.
        """
        return self._put_latest_item(
            item,
            can_replace=can_replace,
            indexed_only=indexed_only,
        )

    def put_coalesced_nowait(
        self,
        item: T,
        *,
        key: Callable[[T], object],
        can_replace: Callable[[T], bool] | None = None,
    ) -> bool:
        """Move a same-key latest value to the FIFO tail in O(1).

        The indexed backing store removes the previous node by its token in O(1).
        New keys are appended without scanning; on overflow the oldest indexed
        replaceable item is evicted, or the incoming item is rejected.
        """
        item_key = key(item)
        hash(item_key)  # Fail clearly for unsupported, unhashable coalescing keys.
        replaceable = can_replace or (lambda _queued: True)
        existing = self._coalesced_by_key.get(item_key)
        if existing is None and self._legacy_unindexed_tokens:
            # Preserve the previous generic queue contract for callers that
            # inserted a candidate through put_nowait/put_front. This fallback
            # is never entered by the indexed Paper ticker hot path.
            existing_item = next(
                (
                    queued
                    for queued in self._queue._queue
                    if replaceable(queued) and key(queued) == item_key
                ),
                None,
            )
            if existing_item is not None:
                existing_token = self._queue._queue.token_for(existing_item)
                existing = (existing_item, existing_token)
        if existing is not None and replaceable(existing[0]):
            existing_item, existing_token = existing
            self._queue._queue.remove_token(existing_token)
            self._unindex(existing_item, existing_token)
            self._forget_legacy(existing_token)
            self._queue.task_done()
            self.stats.dropped += 1
            self.stats.coalesced += 1
            return self._put_latest_item(
                item,
                can_replace=replaceable,
                coalesce_key=item_key,
                indexed_only=not bool(self._legacy_unindexed_tokens),
            )
        return self._put_latest_item(
            item,
            can_replace=replaceable,
            coalesce_key=item_key,
            indexed_only=not bool(self._legacy_unindexed_tokens),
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
        token = self._queue._queue.last_removed_token
        self._unindex(item, token)
        self._forget_legacy(token)
        self.stats.depth = self._queue.qsize()
        return item

    async def get(self) -> T:
        item = await self._queue.get()
        token = self._queue._queue.last_removed_token
        self._unindex(item, token)
        self._forget_legacy(token)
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
