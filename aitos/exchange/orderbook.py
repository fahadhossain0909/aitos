"""Binance diff-depth local order-book reconstruction."""

from __future__ import annotations

import bisect
import heapq
import time
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from aitos.logging_setup import get_logger
from aitos.models.market import OrderBookSnapshot

logger = get_logger("aitos.exchange.orderbook")
SLOW_ORDERBOOK_STAGE_SECONDS = 0.05
FORENSIC_SAMPLE_EVERY = 1000


@dataclass(frozen=True)
class DepthUpdate:
    first_update_id: int
    final_update_id: int
    previous_update_id: int
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    event_time_ms: int


class OrderBookSequenceError(RuntimeError):
    """Raised when a diff-depth stream cannot be applied contiguously."""


class LocalOrderBook:
    def __init__(
        self,
        symbol: str,
        max_levels: int = 1000,
        *,
        output_levels: int | None = None,
    ) -> None:
        self.symbol = symbol
        self.max_levels = max(20, max_levels)
        self.output_levels = (
            min(self.max_levels, max(20, int(output_levels)))
            if output_levels is not None
            else self.max_levels
        )
        # Retain a small insertion buffer, then trim back to the requested
        # depth. Binance snapshots are depth-limited; retaining every newly
        # observed tail price forever causes unbounded growth and repeated
        # full-book selection work on the event loop.
        self._retention_limit = self.max_levels + max(8, self.max_levels // 4)
        self._bids: dict[float, float] = {}
        self._asks: dict[float, float] = {}
        # Sorted price indexes are updated only when a price level is added or
        # removed. Snapshots then read the top-N levels without sorting the
        # entire book on every 100ms depth frame.
        self._bid_price_index: list[float] = []
        self._ask_price_index: list[float] = []
        self._pruned_bid_levels = 0
        self._pruned_ask_levels = 0
        self._bids_depth_truncated = False
        self._asks_depth_truncated = False
        self.last_update_id: int | None = None
        self.initialized = False
        self._awaiting_first_update = False
        self._recovery_started_at: float | None = None
        self._snapshot_seeded_at: float | None = None
        self._recovery_count = 0
        self._recovery_success_count = 0
        self._recovery_failure_count = 0
        self._sequence_gap_count = 0
        self._recent_reductions: dict[tuple[str, float], tuple[int, float]] = {}
        # Expire reduction evidence by timestamp instead of scanning every
        # changed price level on every 100ms depth update.
        self._recent_reduction_expiry_heap: list[tuple[int, str, float]] = []
        self._best_bid: float | None = None
        self._best_ask: float | None = None
        self._forensics: dict[str, Any] = {
            "apply_count": 0,
            "snapshot_count": 0,
            "sequence_errors": 0,
            "stale_updates": 0,
            "last_apply_seconds": 0.0,
            "last_apply_thread_cpu_seconds": 0.0,
            "last_depth_event_seconds": 0.0,
            "last_depth_event_thread_cpu_seconds": 0.0,
            "last_bid_update_seconds": 0.0,
            "last_bid_update_thread_cpu_seconds": 0.0,
            "last_ask_update_seconds": 0.0,
            "last_ask_update_thread_cpu_seconds": 0.0,
            "last_snapshot_call_seconds": 0.0,
            "last_snapshot_call_thread_cpu_seconds": 0.0,
            "last_snapshot_seconds": 0.0,
            "last_snapshot_thread_cpu_seconds": 0.0,
            "last_bid_sort_seconds": 0.0,
            "last_bid_sort_thread_cpu_seconds": 0.0,
            "last_ask_sort_seconds": 0.0,
            "last_ask_sort_thread_cpu_seconds": 0.0,
            "last_bids_size": 0,
            "last_asks_size": 0,
            "max_bids_size": 0,
            "max_asks_size": 0,
            "pruned_bid_levels": 0,
            "pruned_ask_levels": 0,
            "depth_truncations": 0,
            "last_first_update_id": None,
            "last_final_update_id": None,
            "last_previous_update_id": None,
        }

    def forensics_snapshot(self) -> dict[str, Any]:
        """Return lightweight diagnostics for targeted runtime forensics."""
        snapshot = dict(self._forensics)
        snapshot["symbol"] = self.symbol
        snapshot["max_levels"] = self.max_levels
        snapshot["output_levels"] = self.output_levels
        snapshot["retention_limit"] = self._retention_limit
        snapshot["last_update_id"] = self.last_update_id
        snapshot["pruned_bid_levels"] = self._pruned_bid_levels
        snapshot["pruned_ask_levels"] = self._pruned_ask_levels
        snapshot["bids_depth_truncated"] = self._bids_depth_truncated
        snapshot["asks_depth_truncated"] = self._asks_depth_truncated
        snapshot["initialized"] = self.initialized
        snapshot["awaiting_first_update"] = self._awaiting_first_update
        snapshot["recovery_count"] = self._recovery_count
        snapshot["recovery_success_count"] = self._recovery_success_count
        snapshot["recovery_failure_count"] = self._recovery_failure_count
        snapshot["sequence_gap_count"] = self._sequence_gap_count
        snapshot["sequence_gap_rate"] = round(
            self._sequence_gap_count / max(1, int(self._forensics["apply_count"])), 6
        )
        snapshot["recovery_in_progress"] = self._recovery_started_at is not None
        snapshot["last_recovery_duration_ms"] = self._forensics.get(
            "last_recovery_duration_ms"
        )
        return snapshot

    def set_max_levels(self, levels: int) -> bool:
        """Apply a new requested depth to this book.

        Returns ``True`` when the initialized local state must be replaced from
        a fresh REST snapshot because deeper levels were never retained for an
        increased depth. A reduction trims existing state immediately while
        preserving the continuous diff chain, so it returns ``False``.
        """
        normalized = max(20, int(levels))
        if normalized == self.max_levels:
            return False
        previous = self.max_levels
        self.max_levels = normalized
        self.output_levels = normalized
        self._retention_limit = normalized + max(8, normalized // 4)
        if normalized < previous:
            self._trim_book_side("bid", force=True)
            self._trim_book_side("ask", force=True)
            return False
        return self.initialized

    def set_output_levels(self, levels: int) -> bool:
        """Change published depth without discarding deeper bootstrap levels.

        Increasing the published depth is safe only while the retained book has
        not pruned snapshot levels; otherwise a fresh REST seed is required.
        """
        normalized = max(20, int(levels))
        if normalized == self.output_levels:
            return False
        if normalized > self.max_levels:
            return self.set_max_levels(normalized)
        previous = self.output_levels
        self.output_levels = normalized
        if normalized < previous:
            return False
        return self.initialized and (
            self._bids_depth_truncated
            or self._asks_depth_truncated
            or self._pruned_bid_levels > 0
            or self._pruned_ask_levels > 0
        )

    def seed_from_diff(self, diff: DepthUpdate) -> None:
        """Initialize the order book from a single depth update (used when REST bootstrap fails)."""
        self._bids_depth_truncated = False
        self._asks_depth_truncated = False
        self._bids = {p: q for p, q in diff.bids if q > 0}
        self._asks = {p: q for p, q in diff.asks if q > 0}
        self._bid_price_index = sorted(-price for price in self._bids)
        self._ask_price_index = sorted(self._asks)
        self._trim_book_side("bid")
        self._trim_book_side("ask")
        self.last_update_id = diff.final_update_id
        self.initialized = True
        self._awaiting_first_update = False
        self._best_bid = max(self._bids, default=None)
        self._best_ask = min(self._asks, default=None)
        self._forensics["last_bids_size"] = len(self._bids)
        self._forensics["last_asks_size"] = len(self._asks)
        self._forensics["max_bids_size"] = len(self._bids)
        self._forensics["max_asks_size"] = len(self._asks)

    def seed(self, snapshot: OrderBookSnapshot) -> None:
        self._bids_depth_truncated = False
        self._asks_depth_truncated = False
        self._bids = {p: q for p, q in snapshot.bids if q > 0}
        self._asks = {p: q for p, q in snapshot.asks if q > 0}
        self._bid_price_index = sorted(-price for price in self._bids)
        self._ask_price_index = sorted(self._asks)
        self._trim_book_side("bid")
        self._trim_book_side("ask")
        self.last_update_id = snapshot.last_update_id
        self.initialized = True
        self._best_bid = max(self._bids, default=None)
        self._best_ask = min(self._asks, default=None)
        # REST snapshot and queued websocket diffs overlap; discard covered diffs
        # and require the first newer diff to bridge snapshot.last_update_id.
        self._awaiting_first_update = True
        now = time.perf_counter()
        self._snapshot_seeded_at = now
        if self._recovery_started_at is None:
            self._recovery_started_at = now
            self._recovery_count += 1
        self._forensics["last_bids_size"] = len(self._bids)
        self._forensics["last_asks_size"] = len(self._asks)
        self._forensics["max_bids_size"] = len(self._bids)
        self._forensics["max_asks_size"] = len(self._asks)

    def apply(self, update: DepthUpdate) -> OrderBookSnapshot | None:
        started = time.perf_counter()
        thread_cpu_started = time.thread_time()
        self._forensics["apply_count"] = int(self._forensics["apply_count"]) + 1
        self._forensics["last_first_update_id"] = update.first_update_id
        self._forensics["last_final_update_id"] = update.final_update_id
        self._forensics["last_previous_update_id"] = update.previous_update_id
        if not self.initialized or self.last_update_id is None:
            self._forensics["sequence_errors"] = (
                int(self._forensics["sequence_errors"]) + 1
            )
            logger.error(
                "order-book forensic sequence error: unseeded book",
                extra={
                    "aitos_extra": {
                        "stage": "orderbook_apply_sequence_error",
                        **self.forensics_snapshot(),
                    }
                },
            )
            raise OrderBookSequenceError(
                "order book must be seeded from REST snapshot first"
            )

        # Skip stale updates silently — they pre-date our local book.
        if update.final_update_id <= self.last_update_id:
            self._forensics["stale_updates"] = int(self._forensics["stale_updates"]) + 1
            self._record_apply_duration(started, thread_cpu_started, update)
            return None

        # The first newer websocket diff must bridge the REST snapshot. `pu`
        # (previous_update_id) is authoritative for futures continuity: update
        # IDs can jump between events because IDs are allocated to changes that
        # are not depth diffs. Fall back to the range bridge only when no `pu`
        # was supplied (legacy/replay payloads with pu=0).
        if self._awaiting_first_update:
            bridges_by_previous = update.previous_update_id == self.last_update_id
            bridges_by_range = (
                update.previous_update_id == 0
                and update.first_update_id
                <= self.last_update_id + 1
                <= update.final_update_id
            )
            # REST snapshot and WebSocket diffs race: the snapshot's
            # last_update_id can land inside a buffered diff's [U, u] range
            # when IDs are allocated to non-depth events (observed on
            # FXSUSDT: S=517006315859, U=517006315271, u=517006316407,
            # pu=517006315162). That diff carries absolute quantities for
            # every level changed in [U, u], including (S, u], so applying it
            # to the S snapshot is causally safe. A diff starting strictly
            # after S with a mismatched pu is still rejected below.
            bridges_by_straddling_snapshot = (
                update.previous_update_id <= self.last_update_id
                and update.first_update_id
                <= self.last_update_id
                < update.final_update_id
            )
            if not (
                bridges_by_previous
                or bridges_by_range
                or bridges_by_straddling_snapshot
            ):
                self._forensics["sequence_errors"] = (
                    int(self._forensics["sequence_errors"]) + 1
                )
                self._sequence_gap_count += 1
                self._recovery_failure_count += 1
                self._recovery_started_at = None
                self._snapshot_seeded_at = None
                logger.error(
                    "order-book forensic sequence error: bootstrap bridge mismatch",
                    extra={
                        "aitos_extra": {
                            "stage": "orderbook_apply_sequence_error",
                            "reason": "bootstrap_bridge_mismatch",
                            **self.forensics_snapshot(),
                        }
                    },
                )
                raise OrderBookSequenceError(
                    f"first diff does not bridge snapshot for {self.symbol}: "
                    f"snapshot={self.last_update_id}, U={update.first_update_id}, "
                    f"u={update.final_update_id}, pu={update.previous_update_id}"
                )
            self._awaiting_first_update = False
            if self._recovery_started_at is not None:
                recovery_ms = (time.perf_counter() - self._recovery_started_at) * 1000
                self._forensics["last_recovery_duration_ms"] = round(recovery_ms, 3)
                self._recovery_success_count += 1
                logger.info(
                    "order-book recovery completed",
                    extra={
                        "aitos_extra": {
                            "stage": "orderbook_recovery_complete",
                            "recovery_duration_ms": round(recovery_ms, 3),
                            **self.forensics_snapshot(),
                        }
                    },
                )
                self._recovery_started_at = None
                self._snapshot_seeded_at = None
        elif update.previous_update_id != self.last_update_id:
            self._forensics["sequence_errors"] = (
                int(self._forensics["sequence_errors"]) + 1
            )
            self._sequence_gap_count += 1
            self._recovery_failure_count += 1
            self._recovery_started_at = None
            self._snapshot_seeded_at = None
            logger.error(
                "order-book forensic sequence error: chain break",
                extra={
                    "aitos_extra": {
                        "stage": "orderbook_apply_sequence_error",
                        "reason": "chain_break",
                        **self.forensics_snapshot(),
                    }
                },
            )
            raise OrderBookSequenceError(
                f"depth chain break for {self.symbol}: pu={update.previous_update_id}, local={self.last_update_id}"
            )

        stage_started = time.perf_counter()
        stage_cpu_started = time.thread_time()
        depth_event = self._calculate_depth_event(update)
        self._forensics["last_depth_event_seconds"] = (
            time.perf_counter() - stage_started
        )
        self._forensics["last_depth_event_thread_cpu_seconds"] = (
            time.thread_time() - stage_cpu_started
        )

        stage_started = time.perf_counter()
        stage_cpu_started = time.thread_time()
        self._apply_side_levels("bid", update.bids)
        self._forensics["last_bid_update_seconds"] = time.perf_counter() - stage_started
        self._forensics["last_bid_update_thread_cpu_seconds"] = (
            time.thread_time() - stage_cpu_started
        )

        stage_started = time.perf_counter()
        stage_cpu_started = time.thread_time()
        self._apply_side_levels("ask", update.asks)
        self._forensics["last_ask_update_seconds"] = time.perf_counter() - stage_started
        self._forensics["last_ask_update_thread_cpu_seconds"] = (
            time.thread_time() - stage_cpu_started
        )

        self.last_update_id = update.final_update_id
        stage_started = time.perf_counter()
        stage_cpu_started = time.thread_time()
        result = self.snapshot(update.event_time_ms, depth_event=depth_event)
        self._forensics["last_snapshot_call_seconds"] = (
            time.perf_counter() - stage_started
        )
        self._forensics["last_snapshot_call_thread_cpu_seconds"] = (
            time.thread_time() - stage_cpu_started
        )
        self._record_apply_duration(started, thread_cpu_started, update)
        return result

    def _record_apply_duration(
        self, started: float, thread_cpu_started: float, update: DepthUpdate
    ) -> None:
        elapsed = time.perf_counter() - started
        self._forensics["last_apply_seconds"] = elapsed
        self._forensics["last_apply_thread_cpu_seconds"] = (
            time.thread_time() - thread_cpu_started
        )
        self._forensics["last_bids_size"] = len(self._bids)
        self._forensics["last_asks_size"] = len(self._asks)
        self._forensics["max_bids_size"] = max(
            int(self._forensics["max_bids_size"]), len(self._bids)
        )
        self._forensics["max_asks_size"] = max(
            int(self._forensics["max_asks_size"]), len(self._asks)
        )
        if (
            elapsed >= SLOW_ORDERBOOK_STAGE_SECONDS
            or int(self._forensics["apply_count"]) % FORENSIC_SAMPLE_EVERY == 0
        ):
            logger.info(
                "order-book forensic apply sample",
                extra={
                    "aitos_extra": {
                        "stage": "orderbook_apply",
                        "duration_seconds": elapsed,
                        "update_first": update.first_update_id,
                        "update_final": update.final_update_id,
                        "update_previous": update.previous_update_id,
                        **self.forensics_snapshot(),
                    }
                },
            )

    def _calculate_depth_event(self, update: DepthUpdate) -> dict[str, Any]:
        """Measure full-depth liquidity changes for this sequenced diff event.

        Reductions are cancellation proxies: Binance L2 does not reveal whether
        resting quantity was cancelled or executed. Do not label them as facts.
        """
        best_bid = self._best_bid or 0.0
        best_ask = self._best_ask or 0.0
        mid = (best_bid + best_ask) / 2.0 if best_bid and best_ask else 0.0
        weighted_ofi = 0.0
        bid_add = bid_reduce = ask_add = ask_reduce = replenished = 0.0
        bid_replenished = ask_replenished = 0.0
        reduction_levels: list[dict[str, Any]] = []
        now_ms = update.event_time_ms or int(time.time() * 1000)
        horizon_ms = 5000
        while (
            self._recent_reduction_expiry_heap
            and now_ms - self._recent_reduction_expiry_heap[0][0] > horizon_ms
        ):
            expired_at, side, price = heapq.heappop(self._recent_reduction_expiry_heap)
            key = (side, price)
            current = self._recent_reductions.get(key)
            if current is not None and current[0] == expired_at:
                self._recent_reductions.pop(key, None)
        for side, levels, book, sign in (
            ("bid", update.bids, self._bids, 1.0),
            ("ask", update.asks, self._asks, -1.0),
        ):
            for price, new_qty in levels:
                old_qty = book.get(price, 0.0)
                change = float(new_qty) - old_qty
                if abs(change) <= 1e-12:
                    continue
                distance_bps = abs(price - mid) / mid * 10000.0 if mid > 0 else 0.0
                weight = max(0.05, min(1.0, 2.718281828 ** (-distance_bps / 20.0)))
                weighted_ofi += sign * change * weight
                key = (side, price)
                if change > 0:
                    if side == "bid":
                        bid_add += change
                    else:
                        ask_add += change
                    prior = self._recent_reductions.get(key)
                    if prior is not None and now_ms - prior[0] <= horizon_ms:
                        restored = min(change, prior[1])
                        replenished += restored
                        if side == "bid":
                            bid_replenished += restored
                        else:
                            ask_replenished += restored
                        remaining = prior[1] - restored
                        if remaining > 1e-12:
                            self._recent_reductions[key] = (prior[0], remaining)
                        else:
                            self._recent_reductions.pop(key, None)
                else:
                    reduced = -change
                    reduction_levels.append(
                        {
                            "side": side,
                            "price": float(price),
                            "quantity": float(reduced),
                        }
                    )
                    if side == "bid":
                        bid_reduce += reduced
                    else:
                        ask_reduce += reduced
                    prior = self._recent_reductions.get(key)
                    self._recent_reductions[key] = (
                        now_ms,
                        reduced
                        + (
                            prior[1]
                            if prior and now_ms - prior[0] <= horizon_ms
                            else 0.0
                        ),
                    )
                    heapq.heappush(
                        self._recent_reduction_expiry_heap, (now_ms, side, price)
                    )
        # OFI normalization uses the nearest 20 price levels, not the 20
        # largest quantities; heap selection avoids sorting the entire book.
        scale = sum(self._bids[-price] for price in self._bid_price_index[:20])
        scale += sum(self._asks[price] for price in self._ask_price_index[:20])
        normalized = weighted_ofi / max(scale, 1e-12)
        reductions = bid_reduce + ask_reduce
        return {
            "ofi_raw": weighted_ofi,
            "ofi_normalized": normalized,
            "ofi_scale": scale,
            "ofi_score": max(0.0, min(10.0, 5.0 + 50.0 * normalized)),
            "bid_add_qty": bid_add,
            "bid_reduce_qty": bid_reduce,
            "ask_add_qty": ask_add,
            "ask_reduce_qty": ask_reduce,
            "inferred_cancel_qty": reductions,
            "replenishment_qty": replenished,
            "bid_replenishment_qty": bid_replenished,
            "ask_replenishment_qty": ask_replenished,
            "addition_qty": bid_add + ask_add,
            "reduction_qty": reductions,
            "replenishment_ratio": replenished / max(reductions, 1e-12),
            "event_time_ms": float(now_ms),
            "first_update_id": float(update.first_update_id),
            "final_update_id": float(update.final_update_id),
            "previous_update_id": float(update.previous_update_id),
            "changed_level_count": float(len(update.bids) + len(update.asks)),
            "reductions": reduction_levels,
            "matched_execution_qty": 0.0,
            "unmatched_reduction_qty": reductions,
            "attribution_pending_qty": reductions,
            "cancellation_proxy_qty": 0.0,
            "execution_attributed_ratio": 0.0,
            "attribution_complete": not reductions,
        }

    def _trim_book_side(self, side: str, *, force: bool = False) -> None:
        """Bound retained levels while preserving the best requested depth.

        A Binance REST snapshot contains only the requested top-N levels.
        Diff updates can introduce new prices outside that original range;
        keeping all of them indefinitely makes local-book memory and every
        subsequent snapshot increasingly expensive. A small hysteresis buffer
        amortizes pruning while preserving the exact best-N view.
        """
        book = self._bids if side == "bid" else self._asks
        price_index = self._bid_price_index if side == "bid" else self._ask_price_index
        if len(book) <= self.max_levels:
            return
        if not force and len(book) <= self._retention_limit:
            return
        retained_keys = price_index[: self.max_levels]
        if side == "bid":
            retained = [(-key, book[-key]) for key in retained_keys]
            removed = len(book) - len(retained)
            self._bids = dict(retained)
            self._bid_price_index = retained_keys
            self._pruned_bid_levels += removed
            self._bids_depth_truncated = True
        else:
            retained = [(key, book[key]) for key in retained_keys]
            removed = len(book) - len(retained)
            self._asks = dict(retained)
            self._ask_price_index = retained_keys
            self._pruned_ask_levels += removed
            self._asks_depth_truncated = True

    def _apply_side_levels(
        self, side: str, levels: Iterable[tuple[float, float]]
    ) -> None:
        book = self._bids if side == "bid" else self._asks
        price_index = self._bid_price_index if side == "bid" else self._ask_price_index
        best = self._best_bid if side == "bid" else self._best_ask
        best_removed = False
        for price, quantity in levels:
            index_key = -price if side == "bid" else price
            if quantity <= 0:
                if price in book:
                    book.pop(price, None)
                    index_position = bisect.bisect_left(price_index, index_key)
                    if (
                        index_position < len(price_index)
                        and price_index[index_position] == index_key
                    ):
                        price_index.pop(index_position)
                if price == best:
                    best_removed = True
            else:
                if price not in book:
                    bisect.insort(price_index, index_key)
                book[price] = quantity
                if (
                    best is None
                    or (side == "bid" and price > best)
                    or (side == "ask" and price < best)
                ):
                    best = price
        if best_removed:
            best = max(book, default=None) if side == "bid" else min(book, default=None)
        if side == "bid":
            self._best_bid = best
        else:
            self._best_ask = best
        self._trim_book_side(side)
        current_book = self._bids if side == "bid" else self._asks
        depth_truncated = (
            self._bids_depth_truncated if side == "bid" else self._asks_depth_truncated
        )
        if depth_truncated and len(current_book) < self.output_levels:
            self._forensics["depth_truncations"] = (
                int(self._forensics["depth_truncations"]) + 1
            )
            raise OrderBookSequenceError(
                f"{side} depth was truncated by the REST snapshot limit; "
                "a fresh REST bootstrap is required before depth can be trusted"
            )

    def snapshot(
        self, event_time_ms: int = 0, *, depth_event: dict[str, Any] | None = None
    ) -> OrderBookSnapshot:
        started = time.perf_counter()
        thread_cpu_started = time.thread_time()
        sort_started = time.perf_counter()
        bid_sort_cpu_started = time.thread_time()
        # The maintained price index is ordered best-to-worst, so snapshot
        # materialization is O(top_n) rather than repeatedly sorting/heapifying
        # the full dictionary on the event-loop thread.
        bids = tuple(
            (-price, self._bids[-price])
            for price in self._bid_price_index[: self.output_levels]
        )
        bid_sort = time.perf_counter() - sort_started
        bid_sort_thread_cpu = time.thread_time() - bid_sort_cpu_started
        sort_started = time.perf_counter()
        ask_sort_cpu_started = time.thread_time()
        asks = tuple(
            (price, self._asks[price])
            for price in self._ask_price_index[: self.output_levels]
        )
        ask_sort = time.perf_counter() - sort_started
        ask_sort_thread_cpu = time.thread_time() - ask_sort_cpu_started
        elapsed = time.perf_counter() - started
        snapshot_thread_cpu = time.thread_time() - thread_cpu_started
        self._forensics["snapshot_count"] = int(self._forensics["snapshot_count"]) + 1
        self._forensics["last_snapshot_seconds"] = elapsed
        self._forensics["last_snapshot_thread_cpu_seconds"] = snapshot_thread_cpu
        self._forensics["last_bid_sort_seconds"] = bid_sort
        self._forensics["last_bid_sort_thread_cpu_seconds"] = bid_sort_thread_cpu
        self._forensics["last_ask_sort_seconds"] = ask_sort
        self._forensics["last_ask_sort_thread_cpu_seconds"] = ask_sort_thread_cpu
        self._forensics["last_bids_size"] = len(self._bids)
        self._forensics["last_asks_size"] = len(self._asks)
        self._forensics["max_bids_size"] = max(
            int(self._forensics["max_bids_size"]), len(self._bids)
        )
        self._forensics["max_asks_size"] = max(
            int(self._forensics["max_asks_size"]), len(self._asks)
        )
        if (
            elapsed >= SLOW_ORDERBOOK_STAGE_SECONDS
            or bid_sort >= SLOW_ORDERBOOK_STAGE_SECONDS
            or ask_sort >= SLOW_ORDERBOOK_STAGE_SECONDS
            or int(self._forensics["snapshot_count"]) % FORENSIC_SAMPLE_EVERY == 0
        ):
            logger.info(
                "order-book forensic snapshot sample",
                extra={
                    "aitos_extra": {
                        "stage": "orderbook_snapshot",
                        "duration_seconds": elapsed,
                        "bid_sort_seconds": bid_sort,
                        "ask_sort_seconds": ask_sort,
                        **self.forensics_snapshot(),
                    }
                },
            )
        timestamp = (
            datetime.fromtimestamp(event_time_ms / 1000, tz=timezone.utc)
            if event_time_ms
            else datetime.now(timezone.utc)
        )
        return OrderBookSnapshot(
            symbol=self.symbol,
            bids=bids,
            asks=asks,
            last_update_id=self.last_update_id or 0,
            timestamp=timestamp,
            depth_event=depth_event,
        )

    def reset(self) -> None:
        self._bids.clear()
        self._asks.clear()
        self._bid_price_index.clear()
        self._ask_price_index.clear()
        self.last_update_id = None
        self.initialized = False
        self._awaiting_first_update = False
        self._recovery_started_at = None
        self._snapshot_seeded_at = None
        self._recent_reductions.clear()
        self._recent_reduction_expiry_heap.clear()
        self._bids_depth_truncated = False
        self._asks_depth_truncated = False
        self._best_bid = None
        self._best_ask = None
