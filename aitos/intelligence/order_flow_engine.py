"""Stateful, source-agnostic order-flow engine.

The same engine can consume live WebSocket TradeTick objects or historical
TradeTick batches. It keeps a bounded rolling window and emits normalized
features suitable for the scanner/decision-fusion layer.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from aitos.intelligence.order_flow import (
    aggression_ratio,
    buy_volume_ratio,
    delta,
    imbalance_score,
)
from aitos.models.market import TradeSide, TradeTick


@dataclass(frozen=True)
class OrderFlowFeatures:
    trade_count: int
    buy_volume: float
    sell_volume: float
    delta: float
    cvd: float
    buy_ratio: float
    aggression: float
    imbalance: float
    vwap: float
    last_price: float
    direction: str
    timestamp: datetime | None

    @property
    def bias_score(self) -> float:
        """Backward-compatible 0-10 order-flow bias used by the scanner."""
        return self.imbalance


class OrderFlowEngine:
    """Rolling order-flow state with deterministic batch/live equivalence."""

    def __init__(self, max_trades: int = 5000) -> None:
        if max_trades < 1:
            raise ValueError("max_trades must be >= 1")
        self._max_trades = max_trades
        self._trades: deque[TradeTick] = deque(maxlen=max_trades)
        self._cvd = 0.0
        self._buy_volume = 0.0
        self._sell_volume = 0.0
        self._notional_volume = 0.0

    @property
    def max_trades(self) -> int:
        """Configured rolling trade-window size."""
        return self._max_trades

    def reset(self) -> None:
        self._trades.clear()
        self._cvd = 0.0
        self._buy_volume = 0.0
        self._sell_volume = 0.0
        self._notional_volume = 0.0

    def _append_trade(self, trade: TradeTick) -> None:
        """Update rolling volume/notional aggregates in O(1)."""
        if len(self._trades) == self._max_trades:
            evicted = self._trades[0]
            signed_evicted = self._signed(evicted)
            self._cvd -= signed_evicted
            if signed_evicted > 0:
                self._buy_volume -= abs(evicted.quantity)
            elif signed_evicted < 0:
                self._sell_volume -= abs(evicted.quantity)
            self._notional_volume -= evicted.price * abs(evicted.quantity)

        self._trades.append(trade)
        signed = self._signed(trade)
        self._cvd += signed
        if signed > 0:
            self._buy_volume += abs(trade.quantity)
        elif signed < 0:
            self._sell_volume += abs(trade.quantity)
        self._notional_volume += trade.price * abs(trade.quantity)

    def ingest(self, trade: TradeTick) -> OrderFlowFeatures:
        self._append_trade(trade)
        return self.features()

    def ingest_many(self, trades: Sequence[TradeTick]) -> OrderFlowFeatures:
        # Do not recompute the full window after every input trade. The prior
        # implementation performed O(N^2) aggregate work for one N-trade batch.
        for trade in trades:
            self._append_trade(trade)
        return self.features()

    @staticmethod
    def _signed(trade: TradeTick) -> float:
        if trade.is_buyer_maker or trade.side == TradeSide.SELL:
            return -abs(trade.quantity)
        return abs(trade.quantity)

    @property
    def trades(self) -> tuple[TradeTick, ...]:
        return tuple(self._trades)

    def snapshot(self) -> OrderFlowFeatures:
        """Return the current normalized feature snapshot."""
        return self.features()

    def features(self) -> OrderFlowFeatures:
        if not self._trades:
            return OrderFlowFeatures(
                0,
                0.0,
                0.0,
                0.0,
                self._cvd,
                0.5,
                0.0,
                5.0,
                0.0,
                0.0,
                "neutral",
                None,
            )
        last_trade = self._trades[-1]
        total = self._buy_volume + self._sell_volume
        buy_ratio = self._buy_volume / total if total else 0.5
        aggression = round(abs(self._cvd) / total, 4) if total else 0.0
        imbalance = round(aggression * 10.0, 2)
        vwap = (
            self._notional_volume / total
            if total
            else last_trade.price
        )
        direction = (
            "long" if buy_ratio > 0.55 else "short" if buy_ratio < 0.45 else "neutral"
        )
        return OrderFlowFeatures(
            trade_count=len(self._trades),
            buy_volume=self._buy_volume,
            sell_volume=self._sell_volume,
            delta=self._cvd,
            cvd=self._cvd,
            buy_ratio=round(buy_ratio, 6),
            aggression=aggression,
            imbalance=imbalance,
            vwap=vwap,
            last_price=last_trade.price,
            direction=direction,
            timestamp=last_trade.timestamp,
        )
