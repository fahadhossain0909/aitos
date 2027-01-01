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
from collections import OrderedDict, deque
from concurrent.futures import Executor
from typing import Any

from aitos.market_data.bus import MarketDataBus
from aitos.market_data.contracts import MarketEvent, MarketEventType

KEY = "aitos:hmie:universe-context:v1"
PRICE_HISTORY_SAMPLE_INTERVAL_SECONDS = 1.0
PRICE_HISTORY_MAX_SAMPLES = 360


def _normalize_ticker_payload(
    symbol: str, payload: dict[str, Any], timestamp: float
) -> tuple[str, dict[str, Any]] | None:
    try:
        close = float(
            payload.get("c", payload.get("lastPrice", payload.get("price", 0)))
        )
        change = float(payload.get("P", payload.get("priceChangePercent", 0)))
        quote_volume = float(payload.get("q", payload.get("quoteVolume", 0)))
        trade_count = int(payload.get("n", payload.get("count", 0)))
        high = float(payload.get("h", payload.get("highPrice", close)))
        low = float(payload.get("l", payload.get("lowPrice", close)))
        bid = float(payload.get("b", payload.get("bidPrice", 0)))
        ask = float(payload.get("a", payload.get("askPrice", 0)))
        if close <= 0 or not all(
            math.isfinite(value)
            for value in (close, change, quote_volume, high, low, timestamp)
        ):
            return None
        row = {
            "symbol": symbol,
            "timestamp": timestamp,
            "last_price": close,
            "change_pct_24h": change,
            "quote_volume_24h": max(0, quote_volume),
            "trade_count_24h": max(0, trade_count),
            "range_pct_24h": max(0, (high - low) / close * 100),
            "spread_pct": (ask - bid) / close * 100 if ask > bid > 0 else None,
        }
    except (TypeError, ValueError, OverflowError):
        return None
    return symbol, row


def _normalize_ticker_snapshot_batch(
    items: list[dict[str, Any]],
) -> list[tuple[str, dict[str, Any]]]:
    rows = []
    for item in items:
        if not isinstance(item, dict):
            continue
        try:
            if int(item.get("st", 1)) != 1:
                continue
        except (TypeError, ValueError):
            continue
        symbol = str(item.get("s", "")).upper()
        if not symbol:
            continue
        try:
            timestamp = (
                float(item["E"]) / 1000.0 if item.get("E") is not None else time.time()
            )
        except (TypeError, ValueError, OverflowError):
            timestamp = time.time()
        normalized = _normalize_ticker_payload(symbol, item, timestamp)
        if normalized is not None:
            rows.append(normalized)
    return rows


class UniverseMarketContext:
    def __init__(
        self,
        redis_client: Any = None,
        *,
        ttl_seconds: int = 30,
        max_symbols: int = 2500,
        flush_interval_seconds: float = 1.0,
        max_pending_fields: int = 10_000,
        executor: Executor | None = None,
    ):
        self.redis = redis_client
        self._executor = executor
        self.ttl_seconds = max(5, ttl_seconds)
        self.max_symbols = max(50, max_symbols)
        self._memory: OrderedDict[str, dict[str, Any]] = OrderedDict()
        # Bounded per-symbol price history derives short-horizon opportunity
        # features from the existing all-market ticker stream without REST fan-out.
        self._price_history: dict[str, deque[tuple[float, float]]] = {}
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
        normalized = _normalize_ticker_payload(
            event.symbol.upper(), event.payload, event.event_time.timestamp()
        )
        if normalized is None:
            return
        self._apply_ticker_rows((normalized,))
        # Standalone use (no started flush loop): keep the historical
        # write-through behaviour so callers see Redis updated immediately.
        if self._flush_task is None:
            await self._flush_pending()

    async def on_ticker_snapshot_batch(self, items: list[dict[str, Any]]) -> None:
        """Normalize a complete all-market frame, then apply it atomically.

        A typical 600-symbol frame normalizes in ~3ms; shipping it to a spawned
        process costs more in pickle IPC than the work itself and contends with
        scanner CPU workers. Keep small frames inline and offload only unusual
        oversized frames to a plain thread (never the scanner worker pool).
        """
        started = time.perf_counter()
        if len(items) <= 2000:
            rows = _normalize_ticker_snapshot_batch(items)
            path = "inline"
        else:
            rows = await asyncio.to_thread(_normalize_ticker_snapshot_batch, items)
            path = "thread"
        try:
            from aitos.forensics.data_flow_hooks import record_output

            record_output(
                "universe_ticker_normalization",
                latency_ms=(time.perf_counter() - started) * 1000.0,
            )
        except Exception:
            pass
        self.metrics["normalization_path"] = path
        self._apply_ticker_rows(rows)
        if self._flush_task is None:
            await self._flush_pending()

    def _apply_ticker_rows(
        self,
        rows: list[tuple[str, dict[str, Any]]] | tuple[tuple[str, dict[str, Any]], ...],
    ) -> None:
        for symbol, row in rows:
            self.metrics["ticker_events"] += 1
            history = self._price_history.get(symbol)
            if history is None:
                history = deque(maxlen=PRICE_HISTORY_MAX_SAMPLES)
                self._price_history[symbol] = history
            timestamp = float(row["timestamp"])
            price = float(row["last_price"])
            if history and timestamp < history[-1][0]:
                # Out-of-order ticker frames must not corrupt rolling returns.
                continue
            # Ticker updates can arrive many times per second for liquid
            # contracts. Keep a time-bounded 1 Hz sample so maxlen=360 spans
            # six minutes instead of only a few seconds, preserving a real
            # five-minute baseline for the whole 600-symbol universe.
            sampled = (
                not history
                or timestamp - history[-1][0] >= PRICE_HISTORY_SAMPLE_INTERVAL_SECONDS
            )
            if sampled:
                history.append((timestamp, price))
                cutoff = timestamp - 300.0
                while len(history) > 2 and history[0][0] < cutoff:
                    history.popleft()
                row.update(self._short_term_features(history, timestamp, price))
            else:
                # The universe is reranked on a slower cadence than ticker
                # delivery. Reuse the last 1 Hz feature sample instead of
                # rescanning up to 360 history points for every sub-second tick.
                previous = self._memory.get(symbol)
                if previous is not None:
                    for feature in (
                        "momentum_1m_pct",
                        "momentum_5m_pct",
                        "range_1m_pct",
                        "range_5m_pct",
                        "momentum_1m_ready",
                        "momentum_5m_ready",
                    ):
                        row[feature] = previous.get(feature, 0.0)
            self._memory[symbol] = row
            self._memory.move_to_end(symbol)
            while len(self._memory) > self.max_symbols:
                evicted_symbol, _evicted_row = self._memory.popitem(last=False)
                self._price_history.pop(evicted_symbol, None)
            if self.redis is not None:
                self._pending[symbol] = row
                while len(self._pending) > self._max_pending_fields:
                    self._pending.popitem(last=False)
                    self.metrics["pending_dropped"] += 1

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
    def _short_term_features(
        history: deque[tuple[float, float]], timestamp: float, price: float
    ) -> dict[str, float]:
        cutoff_1m = timestamp - 60.0
        cutoff_5m = timestamp - 300.0
        price_1m = price_5m = 0.0
        min_1m = min_5m = float("inf")
        max_1m = max_5m = float("-inf")
        count_1m = count_5m = 0

        # One bounded pass computes both return baselines and both rolling
        # ranges. Four separate deque scans per ticker multiplied CPU cost
        # across the ~600-symbol all-market snapshot stream.
        for observed_at, observed_price in history:
            if observed_at <= cutoff_5m:
                price_5m = observed_price
            if observed_at <= cutoff_1m:
                price_1m = observed_price
            if observed_at >= cutoff_5m:
                min_5m = min(min_5m, observed_price)
                max_5m = max(max_5m, observed_price)
                count_5m += 1
            if observed_at >= cutoff_1m:
                min_1m = min(min_1m, observed_price)
                max_1m = max(max_1m, observed_price)
                count_1m += 1

        range_1m = (
            max(0.0, (max_1m - min_1m) / price * 100.0)
            if count_1m >= 2 and price > 0
            else 0.0
        )
        range_5m = (
            max(0.0, (max_5m - min_5m) / price * 100.0)
            if count_5m >= 2 and price > 0
            else 0.0
        )
        return {
            "momentum_1m_pct": (
                (price / price_1m - 1.0) * 100.0 if price_1m > 0 else 0.0
            ),
            "momentum_5m_pct": (
                (price / price_5m - 1.0) * 100.0 if price_5m > 0 else 0.0
            ),
            "range_1m_pct": range_1m,
            "range_5m_pct": range_5m,
            "momentum_1m_ready": price_1m > 0 and count_1m >= 2,
            "momentum_5m_ready": price_5m > 0 and count_5m >= 2,
        }

    @staticmethod
    def score(row):
        """Score fresh short-horizon opportunity; 24h turnover is eligibility context.

        The 24h quote volume is deliberately capped to a small liquidity
        contribution. It must not dominate the ranking or keep yesterday's
        leaders permanently ahead of symbols that are moving now.
        """
        quote_volume = max(0.0, float(row.get("quote_volume_24h", 0.0)))
        if quote_volume <= 0:
            return -1.0
        trade_count = max(0.0, float(row.get("trade_count_24h", 0.0)))
        liquidity = min(10.0, max(0.0, (math.log10(quote_volume) - 5.0) * 2.5))
        activity = min(10.0, math.log10(trade_count + 1.0) * 1.25)
        momentum_1m = abs(float(row.get("momentum_1m_pct", 0.0)))
        momentum_5m = abs(float(row.get("momentum_5m_pct", 0.0)))
        momentum = min(10.0, momentum_1m * 8.0 + momentum_5m * 2.5)
        range_1m = max(0.0, float(row.get("range_1m_pct", 0.0)))
        range_5m = max(0.0, float(row.get("range_5m_pct", 0.0)))
        volatility_1m = (
            max(0.0, 10.0 - abs(range_1m - 0.25) * 15.0)
            if range_1m > 0
            else 4.0
        )
        volatility_5m = (
            max(0.0, 10.0 - abs(range_5m - 0.8) * 5.0)
            if range_5m > 0
            else 4.0
        )
        volatility = 0.6 * volatility_1m + 0.4 * volatility_5m
        spread_pct = row.get("spread_pct")
        spread = (
            5.0
            if spread_pct is None
            else max(0.0, min(10.0, 10.0 - max(0.0, float(spread_pct)) * 200.0))
        )
        score = (
            0.40 * momentum
            + 0.20 * volatility
            + 0.10 * liquidity
            + 0.15 * spread
            + 0.15 * activity
        )
        # Cold-start symbols should not beat symbols with proven short-horizon
        # observations solely because their 24h turnover is large.
        readiness = 1.0
        if "momentum_1m_ready" in row and not row["momentum_1m_ready"]:
            readiness *= 0.65
        if "momentum_5m_ready" in row and not row["momentum_5m_ready"]:
            readiness *= 0.80
        return round(score * readiness, 6)

    async def rank(self):
        rows = await self.snapshot()
        return sorted(
            ((s, self.score(r)) for s, r in rows.items()), key=lambda x: (-x[1], x[0])
        )

    def health_snapshot(self):
        return {
            **self.metrics,
            "memory_symbols": len(self._memory),
            "price_history_symbols": len(self._price_history),
            "price_history_sample_interval_seconds": PRICE_HISTORY_SAMPLE_INTERVAL_SECONDS,
            "price_history_max_samples": PRICE_HISTORY_MAX_SAMPLES,
            "short_term_1m_ready_symbols": sum(
                len(history) > 1 and history[-1][0] - history[0][0] >= 60.0
                for history in self._price_history.values()
            ),
            "short_term_5m_ready_symbols": sum(
                len(history) > 1 and history[-1][0] - history[0][0] >= 300.0
                for history in self._price_history.values()
            ),
            "pending_fields": len(self._pending),
            "flush_interval_seconds": self._flush_interval,
            "batch_normalization_executor": (
                type(self._executor).__name__
                if self._executor is not None
                else "asyncio.to_thread"
            ),
        }
