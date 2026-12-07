"""Rate-limit repeated paper-mode REST recovery without caching market data."""

from __future__ import annotations

import time
from collections import OrderedDict


class RestFallbackCooldown:
    """Per-symbol cooldown for REST fallback attempts.

    This stores only cooldown timestamps, never trades, prices or order-book
    snapshots. A suppressed scan should be skipped rather than reusing stale
    REST data as if it were a fresh market-state update.
    """

    def __init__(
        self, cooldown_seconds: float = 1.0, *, max_entries: int = 2048
    ) -> None:
        if cooldown_seconds <= 0:
            raise ValueError("cooldown_seconds must be positive")
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self.cooldown_seconds = float(cooldown_seconds)
        self.max_entries = int(max_entries)
        self._next_allowed: OrderedDict[str, float] = OrderedDict()

    def allow(self, symbol: str) -> bool:
        """Return True once per symbol per cooldown interval."""
        now = time.monotonic()
        next_allowed = self._next_allowed.get(symbol)
        if next_allowed is not None and now < next_allowed:
            self._next_allowed.move_to_end(symbol)
            return False

        self._next_allowed[symbol] = now + self.cooldown_seconds
        self._next_allowed.move_to_end(symbol)
        while len(self._next_allowed) > self.max_entries:
            self._next_allowed.popitem(last=False)
        return True
