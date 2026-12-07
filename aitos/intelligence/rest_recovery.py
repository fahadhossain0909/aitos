"""Shared single-flight coordinator for scanner REST recovery.

REST recovery data is returned to the requesting scan only. It is never
promoted into canonical WebSocket state or reused as a live-state snapshot.
"""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from weakref import WeakKeyDictionary
from typing import Any, TypeVar

T = TypeVar("T")


class RestRecoveryCoordinator:
    """Coalesce concurrent per-symbol/resource REST requests with a cooldown."""

    def __init__(self, cooldown_seconds: float = 1.0, max_entries: int = 2048):
        if cooldown_seconds <= 0:
            raise ValueError("cooldown_seconds must be positive")
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self.cooldown_seconds = float(cooldown_seconds)
        self.max_entries = int(max_entries)
        self._inflight: dict[tuple[str, str], asyncio.Task[Any]] = {}
        self._last_started: OrderedDict[tuple[str, str], float] = OrderedDict()
        self.requests = 0
        self.coalesced = 0
        self.suppressed = 0
        self.errors = 0

    async def fetch(
        self,
        symbol: str,
        resource: str,
        fetch: Callable[[], Awaitable[T]],
    ) -> tuple[T | None, str]:
        """Fetch once per cooldown window; concurrent callers share the task."""
        key = (str(symbol).upper(), str(resource).lower())
        task = self._inflight.get(key)
        if task is not None:
            self.coalesced += 1
            return await asyncio.shield(task), "coalesced"

        now = time.monotonic()
        last_started = self._last_started.get(key)
        if last_started is not None and now - last_started < self.cooldown_seconds:
            self.suppressed += 1
            return None, "suppressed"

        self._last_started[key] = now
        self._last_started.move_to_end(key)
        while len(self._last_started) > self.max_entries:
            self._last_started.popitem(last=False)

        self.requests += 1
        task = asyncio.create_task(
            fetch(), name=f"aitos-rest-recovery-{key[0]}-{key[1]}"
        )
        self._inflight[key] = task
        task.add_done_callback(lambda completed: self._finish(key, completed))
        try:
            return await asyncio.shield(task), "fetched"
        except Exception:
            self.errors += 1
            raise

    def _finish(self, key: tuple[str, str], task: asyncio.Task[Any]) -> None:
        if self._inflight.get(key) is task:
            self._inflight.pop(key, None)
        if not task.cancelled():
            # Mark failures observed even if every shielded waiter was cancelled.
            task.exception()

    def has_inflight(self, symbol: str) -> bool:
        """Whether any recovery resource for this symbol is already in flight."""
        normalized = str(symbol).upper()
        return any(key[0] == normalized for key in self._inflight)

    def snapshot(self) -> dict[str, int | float]:
        return {
            "in_flight": len(self._inflight),
            "requests": self.requests,
            "coalesced": self.coalesced,
            "suppressed": self.suppressed,
            "errors": self.errors,
            "cooldown_seconds": self.cooldown_seconds,
        }


_SHARED: WeakKeyDictionary[asyncio.AbstractEventLoop, RestRecoveryCoordinator] = (
    WeakKeyDictionary()
)


def get_shared_rest_recovery_coordinator() -> RestRecoveryCoordinator:
    """Return the process-local coordinator shared by scanners on this loop."""
    loop = asyncio.get_running_loop()
    coordinator = _SHARED.get(loop)
    if coordinator is None:
        coordinator = RestRecoveryCoordinator()
        _SHARED[loop] = coordinator
    return coordinator
