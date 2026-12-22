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
        value, _ = await self.get_or_fetch_with_status(key, fetch)
        return value

    async def get_or_fetch_with_status(
        self, key: K, fetch: Callable[[], Awaitable[V]]
    ) -> tuple[V, str]:
        """Return the value plus hit/miss/coalesced status for telemetry."""
        cached = self._values.get(key)
        if cached is not None and time.monotonic() < cached[0]:
            self._values.move_to_end(key)
            return cached[1], "hit"
        task = self._inflight.get(key)
        if task is None:
            status = "miss"
            task = asyncio.create_task(fetch(), name="aitos-context-cache-fetch")
            self._inflight[key] = task
            task.add_done_callback(lambda completed: self._finish_fetch(key, completed))
        else:
            status = "coalesced"
        return await asyncio.shield(task), status

    def _finish_fetch(self, key: K, task: asyncio.Task[V]) -> None:
        """Store successful results and clear single-flight state after completion."""
        if self._inflight.get(key) is not task:
            return
        self._inflight.pop(key, None)
        if task.cancelled():
            return
        try:
            value = task.result()
        except BaseException:
            return
        self._values[key] = (time.monotonic() + self.ttl_seconds, value)
        self._values.move_to_end(key)
        while len(self._values) > self.max_entries:
            self._values.popitem(last=False)

    def snapshot(self) -> dict[str, int | float]:
        """Expose context-cache age and single-flight pressure without values."""
        now = time.monotonic()
        ages = sorted(
            max(0.0, self.ttl_seconds - (expires_at - now))
            for expires_at, _ in self._values.values()
        )
        if ages:
            p95_index = int((len(ages) - 1) * 0.95)
            oldest_age = ages[-1]
            p95_age = ages[p95_index]
        else:
            oldest_age = 0.0
            p95_age = 0.0
        return {
            "entries": len(self._values),
            "in_flight": len(self._inflight),
            "expired_entries": sum(
                expires_at <= now for expires_at, _ in self._values.values()
            ),
            "ttl_seconds": self.ttl_seconds,
            "p95_age_seconds": round(p95_age, 3),
            "oldest_age_seconds": round(oldest_age, 3),
        }

    def invalidate(self, key: K) -> None:
        self._values.pop(key, None)

    def clear(self) -> None:
        self._values.clear()
