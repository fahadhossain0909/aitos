"""Small bounded async TTL cache with per-key request coalescing.

Use only for slow-changing exchange context, never live trades, book deltas,
prices, or other latency-critical market state.
"""
from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import Generic, TypeVar

K = TypeVar("K")
V = TypeVar("V")


class AsyncTTLCache(Generic[K, V]):
    """TTL cache that coalesces concurrent misses for the same key."""

    def __init__(self, ttl_seconds: float, *, max_entries: int = 2048) -> None:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self.ttl_seconds = float(ttl_seconds)
        self.max_entries = int(max_entries)
        self._values: OrderedDict[K, tuple[float, V]] = OrderedDict()
        self._inflight: dict[K, asyncio.Task[V]] = {}

    async def get_or_fetch(self, key: K, fetch: Callable[[], Awaitable[V]]) -> V:
        cached = self._values.get(key)
        if cached is not None and time.monotonic() < cached[0]:
            self._values.move_to_end(key)
            return cached[1]
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(fetch(), name="aitos-context-cache-fetch")
            self._inflight[key] = task
        try:
            value = await asyncio.shield(task)
        except BaseException:
            if task.done() and self._inflight.get(key) is task:
                self._inflight.pop(key, None)
            raise
        if self._inflight.get(key) is task:
            self._inflight.pop(key, None)
            self._values[key] = (time.monotonic() + self.ttl_seconds, value)
            self._values.move_to_end(key)
            while len(self._values) > self.max_entries:
                self._values.popitem(last=False)
        return value

    def invalidate(self, key: K) -> None:
        self._values.pop(key, None)

    def clear(self) -> None:
        self._values.clear()
