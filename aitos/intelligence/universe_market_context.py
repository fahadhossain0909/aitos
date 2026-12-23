"""Compact all-market ticker context; no historical candles are retained.

Ticker updates are *state*, not history: the in-process memory map is the
authoritative read path for the scanner, and Redis is a periodically flushed
mirror for other processes. The previous per-event ``HSET`` awaited a Redis
round-trip for every ticker, which made this consumer a market-data bottleneck.
"""

from __future__ import annotations

import asyncio
import json
import math
import time
from collections import OrderedDict
from typing import Any

from aitos.market_data.bus import MarketDataBus
from aitos.market_data.contracts import MarketEvent, MarketEventType

KEY = "aitos:hmie:universe-context:v1"


class UniverseMarketContext:
    def __init__(
        self,
        redis_client: Any = None,
        *,
        ttl_seconds: int = 30,
        max_symbols: int = 2500,
        flush_interval_seconds: float = 1.0,
        max_pending_fields: int = 10_000,
    ):
        self.redis = redis_client
        self.ttl_seconds = max(5, ttl_seconds)
        self.max_symbols = max(50, max_symbols)
        self._memory: OrderedDict[str, dict[str, Any]] = OrderedDict()
        # Rows stay as dicts until flush: JSON serialization is a flush-time
        # cost, not a per-ticker cost on the market-data hot path.
        self._pending: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._max_pending_fields = max(64, int(max_pending_fields))
        self._flush_interval = max(0.1, float(flush_interval_seconds))
        self._flush_task: asyncio.Task | None = None
        self._subscription = None
        self.metrics = {
            "ticker_events": 0,
            "redis_errors": 0,
            "stale_symbols": 0,
            "flushes": 0,
            "fields_flushed": 0,
            "pending_dropped": 0,
        }
        self._last_redis_expire_at = 0.0
        self._redis_expire_interval = max(1.0, self.ttl_seconds / 3.0)

    async def start(self, bus: MarketDataBus | None = None):
        """Start consuming tickers.

        With a bus, subscribe to the durable ticker stream (compatibility
        path). Without one, the owner feeds ``on_ticker`` directly from the
        market-data producer, avoiding a per-ticker Redis round-trip.
        """
        if bus is not None and self._subscription is None:
            self._subscription = await bus.subscribe(
                MarketEventType.TICKER,
                self.on_ticker,
                group="hmie-universe-context-v1",
                live_only=True,
            )
        if self.redis is not None and self._flush_task is None:
            self._flush_task = asyncio.create_task(
                self._flush_loop(), name="hmie-universe-context-flush"
            )

    async def stop(self):
        if self._subscription:
            self._subscription.cancel()
            try:
                await self._subscription._task
            except BaseException:
                pass
            self._subscription = None
        task, self._flush_task = self._flush_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if self._pending:
            await self._flush_pending()

    async def on_ticker(self, event: MarketEvent):
        p = event.payload
        try:
            close = float(p.get("c", p.get("lastPrice", p.get("price", 0))))
            change = float(p.get("P", p.get("priceChangePercent", 0)))
            qv = float(p.get("q", p.get("quoteVolume", 0)))
            count = int(p.get("n", p.get("count", 0)))
            high = float(p.get("h", p.get("highPrice", close)))
            low = float(p.get("l", p.get("lowPrice", close)))
            bid = float(p.get("b", p.get("bidPrice", 0)))
            ask = float(p.get("a", p.get("askPrice", 0)))
            if close <= 0 or not all(
                math.isfinite(x) for x in (close, change, qv, high, low)
            ):
                return
            row = {
                "symbol": event.symbol.upper(),
                "timestamp": event.event_time.timestamp(),
                "last_price": close,
                "change_pct_24h": change,
                "quote_volume_24h": max(0, qv),
                "trade_count_24h": max(0, count),
                "range_pct_24h": max(0, (high - low) / close * 100),
                "spread_pct": (ask - bid) / close * 100 if ask > bid > 0 else None,
            }
        except (TypeError, ValueError, OverflowError):
            return
        self.metrics["ticker_events"] += 1
        symbol = event.symbol.upper()
        self._memory[symbol] = row
        self._memory.move_to_end(symbol)
        while len(self._memory) > self.max_symbols:
            self._memory.popitem(last=False)
        if self.redis is not None:
            self._pending[symbol] = row
            while len(self._pending) > self._max_pending_fields:
                self._pending.popitem(last=False)
                self.metrics["pending_dropped"] += 1
            # Standalone use (no started flush loop): keep the historical
            # write-through behaviour so callers see Redis updated immediately.
            if self._flush_task is None:
                await self._flush_pending()

    async def _flush_loop(self) -> None:
        while True:
            await asyncio.sleep(self._flush_interval)
            await self._flush_pending()

    async def _flush_pending(self) -> None:
        if self.redis is None or not self._pending:
            return
        fields, self._pending = self._pending, OrderedDict()
        try:
            pipeline_factory = getattr(self.redis, "pipeline", None)
            now_monotonic = time.monotonic()
            refresh_ttl = (
                now_monotonic - self._last_redis_expire_at
                >= self._redis_expire_interval
            )
            if callable(pipeline_factory):
                pipe = pipeline_factory(transaction=False)
                pipe.hset(
                    KEY,
                    mapping={
                        field: json.dumps(value, separators=(",", ":"))
                        for field, value in fields.items()
                    },
                )
                if refresh_ttl:
                    self._last_redis_expire_at = now_monotonic
                    pipe.expire(KEY, self.ttl_seconds)
                await pipe.execute()
            else:
                for field, value in fields.items():
                    await self.redis.hset(
                        KEY, field, json.dumps(value, separators=(",", ":"))
                    )
                if refresh_ttl:
                    self._last_redis_expire_at = now_monotonic
                    await self.redis.expire(KEY, self.ttl_seconds)
            self.metrics["flushes"] += 1
            self.metrics["fields_flushed"] += len(fields)
        except Exception:
            self.metrics["redis_errors"] += 1
            for field, value in fields.items():
                if field not in self._pending:
                    self._pending[field] = value
            while len(self._pending) > self._max_pending_fields:
                self._pending.popitem(last=False)
                self.metrics["pending_dropped"] += 1

    async def snapshot(self, *, max_age_seconds: int = 120):
        now = time.time()
        result = {
            s: r
            for s, r in self._memory.items()
            if now - float(r["timestamp"]) <= max_age_seconds
        }
        if not result and self.redis is not None:
            try:
                raw = await self.redis.hgetall(KEY)
                for s, v in raw.items():
                    if isinstance(s, bytes):
                        s = s.decode()
                    if isinstance(v, bytes):
                        v = v.decode()
                    row = json.loads(v)
                    if now - float(row["timestamp"]) <= max_age_seconds:
                        result[str(s).upper()] = row
            except Exception:
                self.metrics["redis_errors"] += 1
        self.metrics["stale_symbols"] = max(0, len(self._memory) - len(result))
        return result

    @staticmethod
    def score(row):
        """Approximate the legacy median-quote-activity screen from 24h tickers."""
        quote_volume = max(0.0, float(row.get("quote_volume_24h", 0.0)))
        if quote_volume <= 0:
            return -1.0
        average_quote_activity = quote_volume / 1440.0
        range_pct = max(0.0, float(row.get("range_pct_24h", 0.0)))
        stability = 1.0 / (1.0 + range_pct)
        return round(average_quote_activity * stability, 6)

    async def rank(self):
        rows = await self.snapshot()
        return sorted(
            ((s, self.score(r)) for s, r in rows.items()), key=lambda x: (-x[1], x[0])
        )

    def health_snapshot(self):
        return {
            **self.metrics,
            "memory_symbols": len(self._memory),
            "pending_fields": len(self._pending),
            "flush_interval_seconds": self._flush_interval,
        }
