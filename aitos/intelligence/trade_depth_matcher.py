"""Incrementally match L2 depth reductions to aggressive executions.

Binance Futures diff-depth is an aggregated L2 feed. A reduction at a price can
be caused by executions, cancellations, or both. This matcher attributes only
same-price, same-aggressor-side trade quantity inside a bounded exchange-time
window; the remainder stays provisional until the window closes.

Matching is incremental: a newly arrived trade is compared only with pending
reductions at its price/side, and a new reduction only with pending trades at
its price/side. The previous implementation rescanned every pending
trade/reduction pair and every retained event on each update, producing
quadratic work per event under sustained market activity.
"""

from __future__ import annotations

import heapq
from collections import deque
from typing import Any

from aitos.models.market import TradeSide, TradeTick

MATCH_WINDOW_MS = 500
PRICE_EPSILON = 1e-8
MAX_PENDING_ITEMS = 2_000
_MATCH_EPSILON = 1e-12
_PRUNE_INTERVAL_MS = 250


class TradeDepthMatcher:
    """Bounded, per-symbol matcher for depth reductions and public trades."""

    def __init__(
        self,
        *,
        match_window_ms: int = MATCH_WINDOW_MS,
        max_pending_items: int = MAX_PENDING_ITEMS,
    ) -> None:
        self.match_window_ms = max(1, int(match_window_ms))
        self.max_pending_items = max(100, int(max_pending_items))
        self._trades: deque[dict[str, Any]] = deque()
        self._reductions: deque[dict[str, Any]] = deque()
        self._trades_by_level: dict[tuple[str, float], deque[dict[str, Any]]] = {}
        self._reductions_by_level: dict[tuple[str, float], deque[dict[str, Any]]] = {}
        # Expiry is deadline-ordered. Scanning every pending depth event on
        # every trade/depth update made matching O(events × pending_events).
        self._pending_events: list[tuple[int, int, dict[str, Any]]] = []
        self._pending_event_sequence = 0
        self._watermark_ms = 0
        self._last_prune_watermark_ms = 0

    @staticmethod
    def _timestamp_ms(value: Any) -> int:
        if hasattr(value, "timestamp"):
            return int(value.timestamp() * 1000)
        return int(value)

    @staticmethod
    def _level_key(side: str, price: float) -> tuple[str, float]:
        return side, price

    @staticmethod
    def _compact_level_index(index: deque[dict[str, Any]] | None) -> None:
        if index is None:
            return
        while index and float(index[0].get("remaining_qty", 0.0)) <= _MATCH_EPSILON:
            index.popleft()

    @staticmethod
    def _apply_match(
        reduction: dict[str, Any],
        trade: dict[str, Any],
        matched: float,
    ) -> None:
        reduction["remaining_qty"] = max(
            0.0, float(reduction["remaining_qty"]) - matched
        )
        trade["remaining_qty"] = max(0.0, float(trade["remaining_qty"]) - matched)
        level = reduction["level"]
        level["matched_execution_qty"] = round(
            float(level["matched_execution_qty"]) + matched, 12
        )
        trade_id = int(trade["trade_id"])
        matched_ids = reduction["matched_trade_ids"]
        if trade_id not in matched_ids:
            matched_ids.add(trade_id)
            level["matched_trade_ids"].append(trade_id)
        level["unmatched_reduction_qty"] = round(
            max(0.0, float(level["quantity"]) - float(level["matched_execution_qty"])),
            12,
        )
        level["attribution_pending_qty"] = level["unmatched_reduction_qty"]

    @staticmethod
    def _refresh_event(event: dict[str, Any]) -> None:
        levels = event.get("reductions", ())
        matched_ids = sorted(
            {
                int(trade_id)
                for level in levels
                for trade_id in level.get("matched_trade_ids", ())
            }
        )
        event["matched_execution_qty"] = round(
            sum(float(level.get("matched_execution_qty", 0.0)) for level in levels),
            12,
        )
        event["matched_trade_ids"] = matched_ids
        event["matched_trade_count"] = float(len(matched_ids))
        for side in ("bid", "ask"):
            event[f"matched_{side}_execution_qty"] = round(
                sum(
                    float(level.get("matched_execution_qty", 0.0))
                    for level in levels
                    if level.get("side") == side
                ),
                12,
            )
            event[f"{side}_cancellation_proxy_qty"] = round(
                sum(
                    float(level.get("cancellation_proxy_qty", 0.0))
                    for level in levels
                    if level.get("side") == side
                ),
                12,
            )
        event["unmatched_reduction_qty"] = round(
            sum(float(level.get("unmatched_reduction_qty", 0.0)) for level in levels),
            12,
        )
        event["attribution_pending_qty"] = round(
            sum(float(level.get("attribution_pending_qty", 0.0)) for level in levels),
            12,
        )
        event["cancellation_proxy_qty"] = round(
            sum(float(level.get("cancellation_proxy_qty", 0.0)) for level in levels),
            12,
        )
        total = float(event.get("reduction_qty", 0.0))
        event["execution_attributed_ratio"] = round(
            event["matched_execution_qty"] / max(total, 1e-12), 4
        )
        event["attribution_complete"] = (
            all(bool(level.get("attribution_complete", False)) for level in levels)
            if levels
            else True
        )

    def add_trade(self, trade: TradeTick) -> None:
        """Add one deduplicated public trade and match only its price/side bucket."""
        if trade.quantity <= 0 or trade.price <= 0 or trade.timestamp is None:
            return
        side = "bid" if trade.side == TradeSide.SELL else "ask"
        timestamp_ms = self._timestamp_ms(trade.timestamp)
        self._watermark_ms = max(self._watermark_ms, timestamp_ms)
        item = {
            "side": side,
            "price": float(trade.price),
            "remaining_qty": float(trade.quantity),
            "timestamp_ms": timestamp_ms,
            "trade_id": int(trade.trade_id),
        }
        self._trades.append(item)
        key = self._level_key(side, item["price"])
        trade_index = self._trades_by_level.setdefault(key, deque())
        trade_index.append(item)

        affected_events: dict[int, dict[str, Any]] = {}
        for reduction in self._reductions_by_level.get(key, ()):
            if float(item["remaining_qty"]) <= _MATCH_EPSILON:
                break
            if float(reduction["remaining_qty"]) <= _MATCH_EPSILON:
                continue
            if (
                int(reduction["timestamp_ms"]) + self.match_window_ms
                < self._watermark_ms
            ):
                continue
            if (
                abs(int(reduction["timestamp_ms"]) - timestamp_ms)
                > self.match_window_ms
            ):
                continue
            tolerance = (
                max(abs(float(reduction["price"])), abs(item["price"]), 1.0)
                * PRICE_EPSILON
            )
            if abs(float(reduction["price"]) - item["price"]) > tolerance:
                continue
            matched = min(
                float(reduction["remaining_qty"]), float(item["remaining_qty"])
            )
            if matched <= _MATCH_EPSILON:
                continue
            self._apply_match(reduction, item, matched)
            event = reduction["event"]
            affected_events[id(event)] = event

        self._compact_level_index(trade_index)
        self._compact_level_index(self._reductions_by_level.get(key))
        for event in affected_events.values():
            self._refresh_event(event)
        self._finalize_expired_events()
        self._prune_if_due()

    def add_depth_event(self, event: dict[str, Any]) -> dict[str, Any]:
        """Track new reductions and match only trades at their price/side."""
        if not event:
            return event
        # Canonical MarketEvent payloads are recursively immutable. Work on
        # an owned mutable projection so attribution never mutates source facts.
        event = dict(event)
        event["reductions"] = [
            dict(reduction) for reduction in event.get("reductions", ())
        ]
        timestamp_ms = int(event.get("event_time_ms", 0))
        if timestamp_ms <= 0:
            return event
        self._watermark_ms = max(self._watermark_ms, timestamp_ms)

        for level in event.get("reductions", ()):
            quantity = max(0.0, float(level.get("quantity", 0.0)))
            price = float(level.get("price", 0.0))
            side = str(level.get("side", ""))
            if quantity <= 0 or price <= 0 or side not in {"bid", "ask"}:
                continue
            level.update(
                {
                    "matched_execution_qty": 0.0,
                    "matched_trade_ids": [],
                    "unmatched_reduction_qty": quantity,
                    "attribution_pending_qty": quantity,
                    "cancellation_proxy_qty": 0.0,
                    "attribution_complete": False,
                }
            )
            reduction = {
                "side": side,
                "price": price,
                "remaining_qty": quantity,
                "timestamp_ms": timestamp_ms,
                "event": event,
                "level": level,
                "matched_trade_ids": set(),
            }
            self._reductions.append(reduction)
            key = self._level_key(side, price)
            reduction_index = self._reductions_by_level.setdefault(key, deque())
            reduction_index.append(reduction)

            for trade in self._trades_by_level.get(key, ()):
                if float(reduction["remaining_qty"]) <= _MATCH_EPSILON:
                    break
                if float(trade["remaining_qty"]) <= _MATCH_EPSILON:
                    continue
                if (
                    int(trade["timestamp_ms"])
                    < self._watermark_ms - self.match_window_ms
                ):
                    continue
                if (
                    abs(timestamp_ms - int(trade["timestamp_ms"]))
                    > self.match_window_ms
                ):
                    continue
                tolerance = (
                    max(abs(price), abs(float(trade["price"])), 1.0) * PRICE_EPSILON
                )
                if abs(price - float(trade["price"])) > tolerance:
                    continue
                matched = min(
                    float(reduction["remaining_qty"]), float(trade["remaining_qty"])
                )
                if matched > _MATCH_EPSILON:
                    self._apply_match(reduction, trade, matched)

            self._compact_level_index(self._trades_by_level.get(key))
            self._compact_level_index(reduction_index)

        self._refresh_event(event)
        if event.get("reductions"):
            self._pending_event_sequence += 1
            heapq.heappush(
                self._pending_events,
                (
                    timestamp_ms + self.match_window_ms,
                    self._pending_event_sequence,
                    event,
                ),
            )
        self._finalize_expired_events()
        self._prune_if_due()
        return event

    def _finalize_expired_events(self) -> None:
        # Only inspect events whose exchange-time attribution deadline has
        # elapsed. The heap keeps this hot path O(log N) per finalized event,
        # independent of the number of still-pending events.
        while (
            self._pending_events
            and self._pending_events[0][0] <= self._watermark_ms
        ):
            _, _, event = heapq.heappop(self._pending_events)
            for level in event.get("reductions", ()):
                pending = float(level.get("unmatched_reduction_qty", 0.0))
                level["attribution_pending_qty"] = 0.0
                level["cancellation_proxy_qty"] = pending
                level["attribution_complete"] = True
            self._refresh_event(event)

    def _prune_if_due(self) -> None:
        if (
            self._watermark_ms - self._last_prune_watermark_ms < _PRUNE_INTERVAL_MS
            and len(self._trades) <= self.max_pending_items
            and len(self._reductions) <= self.max_pending_items
        ):
            return

        cutoff = self._watermark_ms - self.match_window_ms
        self._trades = deque(
            item
            for item in self._trades
            if int(item["timestamp_ms"]) >= cutoff
            and float(item["remaining_qty"]) > _MATCH_EPSILON
        )
        self._reductions = deque(
            item
            for item in self._reductions
            if int(item["timestamp_ms"]) + self.match_window_ms >= self._watermark_ms
            and float(item["remaining_qty"]) > _MATCH_EPSILON
        )
        while len(self._trades) > self.max_pending_items:
            self._trades.popleft()
        while len(self._reductions) > self.max_pending_items:
            self._reductions.popleft()

        self._trades_by_level = {}
        for item in self._trades:
            key = self._level_key(str(item["side"]), float(item["price"]))
            self._trades_by_level.setdefault(key, deque()).append(item)
        self._reductions_by_level = {}
        for item in self._reductions:
            key = self._level_key(str(item["side"]), float(item["price"]))
            self._reductions_by_level.setdefault(key, deque()).append(item)
        self._last_prune_watermark_ms = self._watermark_ms

    def _reconcile(self) -> None:
        """Compatibility hook: finalize and prune without rescanning all pairs."""
        self._finalize_expired_events()
        self._prune_if_due()

    def advance_watermark(self, timestamp_ms: int) -> None:
        """Finalize pending depth attribution through an exchange-time cutoff."""
        self._watermark_ms = max(self._watermark_ms, int(timestamp_ms))
        self._finalize_expired_events()
        self._prune_if_due()

    def reset(self) -> None:
        self._trades.clear()
        self._reductions.clear()
        self._trades_by_level.clear()
        self._reductions_by_level.clear()
        self._pending_events.clear()
        self._pending_event_sequence = 0
        self._watermark_ms = 0
        self._last_prune_watermark_ms = 0
