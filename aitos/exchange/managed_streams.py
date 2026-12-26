"""Managed Binance websocket stream sets with incremental SUBSCRIBE/UNSUBSCRIBE.

Avoids reconnect storms when the live universe changes: existing connections
stay open and only the delta is sent as control frames over the same websocket.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Callable
from math import ceil
from typing import TYPE_CHECKING, Any

from aitos.exchange.orderbook import LocalOrderBook, OrderBookSequenceError
from aitos.exchange.parsing import parse_depth_diff_ws
from aitos.logging_setup import get_logger
from aitos.models.market import OrderBookSnapshot

if TYPE_CHECKING:
    from aitos.exchange.binance import BinanceFuturesAdapter

logger = get_logger("aitos.exchange.managed_streams")

MANAGED_STREAM_QUEUE_SIZE = 20000


class ManagedStreamSet:
    """A single long-lived Binance combined-stream subscription that can be
    incrementally reconfigured without tearing down the websocket.

    Only a real websocket reconnect (handled inside ``ManagedStreamSet``)
    or the Binance-enforced lifecycle rotation forces a new connection.
    Symbol-set changes are applied with SUBSCRIBE / UNSUBSCRIBE control
    frames on the existing connection.
    """

    def __init__(
        self,
        adapter: BinanceFuturesAdapter,
        kind: str,
        streams: list[str],
        *,
        to_stream: Callable[[str], str] | None = None,
    ) -> None:
        self._adapter = adapter
        self._kind = kind
        self._to_stream = to_stream
        self._streams: list[str] = list(dict.fromkeys(streams))
        self._changed = asyncio.Event()
        self._queue: asyncio.Queue[tuple[Any, str, float]] = asyncio.Queue(
            maxsize=MANAGED_STREAM_QUEUE_SIZE
        )
        self._queue_stats: dict[str, Any] = {
            "enqueued": 0,
            "dequeued": 0,
            "overflow_events": 0,
            "dropped_events": 0,
            "backpressure_events": 0,
            "backpressure_wait_total_ms": 0.0,
            "backpressure_wait_max_ms": 0.0,
            "max_depth": 0,
            "queue_wait_total_ms": 0.0,
            "queue_wait_max_ms": 0.0,
            "last_overflow_at": None,
        }
        self._closed = False
        self._queue_wait_samples_ms: deque[float] = deque(maxlen=2048)
        self._backpressure_wait_samples_ms: deque[float] = deque(maxlen=2048)
        self._queue_wait_percentiles_updated_at = 0
        self._queue_wait_percentiles: dict[str, float | None] = {
            "queue_wait_p50_ms": None,
            "queue_wait_p95_ms": None,
            "queue_wait_p99_ms": None,
        }
        self._publish_queue_stats()
        self._task = asyncio.create_task(
            self._run(), name=f"aitos-managed-stream-{kind}"
        )

    def update(self, streams: list[str]) -> None:
        """Replace the desired stream set; delta is applied without reconnect."""
        new = list(dict.fromkeys(streams))
        if new == self._streams:
            return
        self._streams = new
        self._changed.set()

    def current_streams(self) -> list[str]:
        return list(self._streams)

    def _publish_queue_stats(self) -> None:
        """Publish bounded per-stream queue telemetry into transport health."""
        transport = getattr(self._adapter, "_ws_transport", None)
        if not isinstance(transport, dict):
            return
        queues = transport.setdefault("managed_queues", {})
        if not isinstance(queues, dict):
            return
        stats = dict(self._queue_stats)
        stats["depth"] = self._queue.qsize()
        stats["capacity"] = self._queue.maxsize
        count = int(stats.get("dequeued", 0))
        stats["queue_wait_avg_ms"] = (
            round(float(stats.get("queue_wait_total_ms", 0.0)) / count, 3)
            if count
            else 0.0
        )
        stats["queue_wait_total_ms"] = round(
            float(stats.get("queue_wait_total_ms", 0.0)), 3
        )
        stats["queue_wait_max_ms"] = round(
            float(stats.get("queue_wait_max_ms", 0.0)), 3
        )
        stats["queue_wait_sample_count"] = len(self._queue_wait_samples_ms)
        if count and (
            self._queue_wait_percentiles_updated_at == 0
            or count - self._queue_wait_percentiles_updated_at >= 64
        ):
            ordered_waits = sorted(self._queue_wait_samples_ms)
            if ordered_waits:
                self._queue_wait_percentiles = {
                    "queue_wait_p50_ms": round(
                        ordered_waits[max(0, ceil(len(ordered_waits) * 0.50) - 1)],
                        3,
                    ),
                    "queue_wait_p95_ms": round(
                        ordered_waits[max(0, ceil(len(ordered_waits) * 0.95) - 1)],
                        3,
                    ),
                    "queue_wait_p99_ms": round(
                        ordered_waits[max(0, ceil(len(ordered_waits) * 0.99) - 1)],
                        3,
                    ),
                }
            self._queue_wait_percentiles_updated_at = count
        stats.update(self._queue_wait_percentiles)
        stats["backpressure_wait_sample_count"] = len(
            self._backpressure_wait_samples_ms
        )
        if self._backpressure_wait_samples_ms:
            ordered_backpressure = sorted(self._backpressure_wait_samples_ms)
            stats["backpressure_wait_p95_ms"] = round(
                ordered_backpressure[
                    max(0, ceil(len(ordered_backpressure) * 0.95) - 1)
                ],
                3,
            )
        else:
            stats["backpressure_wait_p95_ms"] = None
        queues[self._kind] = stats
        transport["managed_queue_overflow_total"] = sum(
            int(item.get("overflow_events", 0)) for item in queues.values()
        )
        transport["managed_queue_dropped_total"] = sum(
            int(item.get("dropped_events", 0)) for item in queues.values()
        )
        transport["managed_queue_overflow_detected"] = any(
            int(item.get("overflow_events", 0)) > 0 for item in queues.values()
        )

    async def update_symbols(self, symbols: list[str]) -> bool:
        if self._to_stream is None:
            raise RuntimeError(
                f"ManagedStreamSet({self._kind}) was not created with a "
                "symbol->stream converter; use update_streams() instead"
            )
        streams = [
            self._to_stream(s) for s in dict.fromkeys(s.upper() for s in symbols)
        ]
        await self.update_streams(streams)
        return True

    async def update_streams(self, streams: list[str]) -> bool:
        normalized = list(dict.fromkeys(streams))
        if normalized == self._streams:
            return False
        self._streams = normalized
        self._changed.set()
        return True

    async def _run(self) -> None:
        try:
            async for data, stream_name in self._adapter._connect_raw_dynamic(
                get_streams=lambda: self._streams,
                changed=self._changed,
                emit_reconnect=True,
                label=self._kind,
            ):
                if self._closed:
                    return
                # The websocket frame timing ContextVar is scoped to the
                # producer task. Copy it onto the raw frame before crossing
                # the queue boundary; consumers run in a different task and
                # cannot read the producer's ContextVar.
                try:
                    from aitos.exchange.connect_raw_dynamic import (
                        current_ws_frame_timing,
                    )

                    frame_timing = current_ws_frame_timing()
                except Exception:
                    frame_timing = {}
                if frame_timing and isinstance(data, dict):
                    data = dict(data)
                    data["_aitos_ws_frame_timing"] = frame_timing

                # Reconnects invalidate the incremental depth chain. Preserve an
                # ordered marker for the order-book consumer after dropping any
                # buffered pre-reconnect diffs.
                if data is None:
                    if self._kind == "orderbook":
                        while not self._queue.empty():
                            try:
                                self._queue.get_nowait()
                                self._queue.task_done()
                                self._queue_stats["dropped_events"] += 1
                            except asyncio.QueueEmpty:
                                break
                        self._queue.put_nowait(
                            (None, "__reconnect__", time.monotonic())
                        )
                        self._publish_queue_stats()
                    continue
                queued_at = time.monotonic()
                try:
                    self._queue.put_nowait((data, stream_name, queued_at))
                    self._queue_stats["enqueued"] += 1
                    self._queue_stats["max_depth"] = max(
                        int(self._queue_stats["max_depth"]), self._queue.qsize()
                    )
                    self._publish_queue_stats()
                except asyncio.QueueFull:
                    self._queue_stats["overflow_events"] += 1
                    self._queue_stats["last_overflow_at"] = time.time()

                    if self._kind != "orderbook":
                        # Trades and other non-book events cannot be freshness-
                        # drained: doing so silently changes rolling features.
                        # Apply bounded backpressure and preserve FIFO instead.
                        self._queue_stats["backpressure_events"] += 1
                        # Publish the saturation signal before awaiting capacity;
                        # otherwise observers cannot see a producer blocked here.
                        self._publish_queue_stats()
                        backpressure_started = time.monotonic()
                        await self._queue.put((data, stream_name, queued_at))
                        backpressure_ms = max(
                            0.0, (time.monotonic() - backpressure_started) * 1000.0
                        )
                        self._backpressure_wait_samples_ms.append(backpressure_ms)
                        self._queue_stats[
                            "backpressure_wait_total_ms"
                        ] += backpressure_ms
                        self._queue_stats["backpressure_wait_max_ms"] = max(
                            float(self._queue_stats["backpressure_wait_max_ms"]),
                            backpressure_ms,
                        )
                        self._queue_stats["enqueued"] += 1
                        self._queue_stats["max_depth"] = max(
                            int(self._queue_stats["max_depth"]), self._queue.qsize()
                        )
                        self._publish_queue_stats()
                        continue

                    # An order-book overflow invalidates its incremental sequence.
                    # Drop the buffered diffs, put an ordered recovery marker first,
                    # then retain the newest diff for snapshot/resync processing.
                    while not self._queue.empty():
                        try:
                            self._queue.get_nowait()
                            self._queue.task_done()
                            self._queue_stats["dropped_events"] += 1
                        except asyncio.QueueEmpty:
                            break
                    if self._queue.maxsize >= 2:
                        self._queue.put_nowait(
                            (None, "__reconnect__", time.monotonic())
                        )
                    self._queue.put_nowait((data, stream_name, queued_at))
                    self._queue_stats["enqueued"] += 1
                    self._queue_stats["max_depth"] = max(
                        int(self._queue_stats["max_depth"]), self._queue.qsize()
                    )
                    self._publish_queue_stats()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "ManagedStreamSet producer failed",
                extra={"aitos_extra": {"kind": self._kind}},
            )

    def __aiter__(self) -> ManagedStreamSet:
        return self

    async def __anext__(self) -> tuple[Any, str]:
        if self._closed and self._queue.empty():
            raise StopAsyncIteration
        data, stream_name, queued_at = await self._queue.get()
        self._queue.task_done()
        waited_ms = max(0.0, (time.monotonic() - queued_at) * 1000.0)
        self._queue_stats["dequeued"] += 1
        self._queue_stats["queue_wait_total_ms"] += waited_ms
        self._queue_stats["queue_wait_max_ms"] = max(
            float(self._queue_stats["queue_wait_max_ms"]), waited_ms
        )
        self._queue_wait_samples_ms.append(waited_ms)
        self._publish_queue_stats()
        return data, stream_name

    async def aclose(self) -> None:
        self._closed = True
        if self._task is not None and not self._task.done():
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self._task = None


class ManagedOrderBookStream:
    """Managed depth stream with per-symbol LocalOrderBook state that survives
    incremental symbol-set updates.

    Existing per-symbol ``LocalOrderBook`` state is preserved across
    symbol-set updates — only newly-added symbols get REST-bootstrapped,
    instead of every symbol being re-bootstrapped on every change.
    """

    def __init__(
        self,
        adapter: BinanceFuturesAdapter,
        symbols: list[str],
        levels: int = 20,
        snapshot_levels: int | None = None,
    ) -> None:
        self._adapter = adapter
        self._levels = max(20, int(levels))
        self._snapshot_levels = max(
            self._levels,
            int(snapshot_levels) if snapshot_levels is not None else self._levels,
        )
        self._symbols: list[str] = list(dict.fromkeys(s.upper() for s in symbols))
        self._books: dict[str, LocalOrderBook] = {}
        self._bootstrap_retry_at: dict[str, float] = {}
        self._bootstrap_backoff: dict[str, float] = {}
        self._last_frame_timing: dict[str, float] = {}
        self._reconnect_started_at_by_symbol: dict[str, float] = {}
        self._reconnect_recovery_by_symbol: dict[str, dict[str, Any]] = {}
        self._reconnect_count = 0
        self._lock = asyncio.Lock()

        def to_stream(symbol: str) -> str:
            return f"{symbol.lower()}@depth@100ms"

        self._to_stream = to_stream
        streams = [to_stream(s) for s in self._symbols]
        self._stream_set = ManagedStreamSet(adapter, "orderbook", streams)

    async def update_symbols(self, symbols: list[str]) -> bool:
        normalized = list(dict.fromkeys(s.upper() for s in symbols))
        async with self._lock:
            if normalized == self._symbols:
                return False
            removed = [s for s in self._symbols if s not in normalized]
            for symbol in removed:
                self._books.pop(symbol, None)
                self._bootstrap_retry_at.pop(symbol, None)
                self._bootstrap_backoff.pop(symbol, None)
            self._symbols = normalized
        if self._to_stream is not None:
            streams = [self._to_stream(s) for s in normalized]
            await self._stream_set.update_streams(streams)
        return True

    async def _bootstrap_book(
        self, symbol: str, *, force: bool = False
    ) -> LocalOrderBook | None:
        now = time.monotonic()
        if not force and now < self._bootstrap_retry_at.get(symbol, 0.0):
            return None
        try:
            snapshot_levels = max(
                self._levels, int(getattr(self, "_snapshot_levels", self._levels))
            )
            snapshot = await self._adapter.fetch_order_book(
                symbol, limit=snapshot_levels
            )
        except Exception as exc:
            async with self._lock:
                if symbol not in self._symbols:
                    return None
            delay = self._bootstrap_backoff.get(symbol, 1.0)
            self._bootstrap_retry_at[symbol] = now + delay
            self._bootstrap_backoff[symbol] = min(delay * 2.0, 30.0)
            logger.warning(
                "managed order-book REST bootstrap failed",
                extra={
                    "aitos_extra": {
                        "stage": "orderbook_rest_bootstrap_failed",
                        "symbol": symbol,
                        "retry_in_seconds": delay,
                        "error_type": type(exc).__name__,
                        "error": str(exc)[:300],
                    }
                },
            )
            return None

        book = LocalOrderBook(
            symbol=symbol,
            max_levels=snapshot_levels,
            output_levels=self._levels,
        )
        book.seed(snapshot)
        async with self._lock:
            if symbol not in self._symbols:
                return None
            self._books[symbol] = book
        self._bootstrap_retry_at.pop(symbol, None)
        self._bootstrap_backoff.pop(symbol, None)
        return book

    async def _invalidate_book(self, symbol: str) -> None:
        async with self._lock:
            self._books.pop(symbol, None)

    async def __aiter__(self) -> ManagedOrderBookStream:
        return self

    def _record_reconnect_recovery(self, symbol: str) -> None:
        started = self._reconnect_started_at_by_symbol.pop(symbol, None)
        if started is None:
            return
        elapsed_ms = max(0.0, time.monotonic() - started) * 1000.0
        previous = self._reconnect_recovery_by_symbol.get(symbol, {})
        samples = list(previous.get("recovery_samples_ms", []))
        samples.append(elapsed_ms)
        del samples[:-128]
        ordered = sorted(float(value) for value in samples)

        def percentile(fraction: float) -> float:
            index = min(len(ordered) - 1, max(0, ceil(len(ordered) * fraction) - 1))
            return round(ordered[index], 3)

        self._reconnect_recovery_by_symbol[symbol] = {
            "count": int(previous.get("count", 0)) + 1,
            "last_recovery_ms": round(elapsed_ms, 3),
            "recovery_samples_ms": samples,
            "recovery_latency": {
                "count": len(ordered),
                "p50_ms": percentile(0.50),
                "p95_ms": percentile(0.95),
                "p99_ms": percentile(0.99),
                "max_ms": round(ordered[-1], 3),
            },
        }

    @property
    def levels(self) -> int:
        """Depth requested for existing and future local order books."""
        return self._levels

    async def update_levels(self, levels: int) -> bool:
        """Apply a new depth to this stream and its existing local books.

        Reductions trim every retained book immediately. Increases require
        deeper levels that were never fetched, so every existing book is
        re-bootstrapped from a fresh REST snapshot at the new depth; if any
        refresh fails the previous stream depth and books are left untouched.
        """
        normalized = max(20, int(levels))
        async with self._lock:
            if normalized == self._levels:
                return False
            previous = self._levels
            existing = list(self._books.items())
            if normalized < previous:
                self._levels = normalized
                for _, book in existing:
                    if book.set_output_levels(normalized):
                        return False
                return True
            snapshot_levels = max(
                normalized, int(getattr(self, "_snapshot_levels", previous))
            )

        refreshed: dict[str, LocalOrderBook] = {}
        try:
            for symbol, _book in existing:
                snapshot = await self._adapter.fetch_order_book(
                    symbol, limit=snapshot_levels
                )
                book = LocalOrderBook(
                    symbol=symbol,
                    max_levels=snapshot_levels,
                    output_levels=normalized,
                )
                book.seed(snapshot)
                refreshed[symbol] = book
        except Exception as exc:
            logger.warning(
                "managed order-book depth re-bootstrap failed; keeping prior depth",
                extra={
                    "aitos_extra": {
                        "stage": "orderbook_depth_rebootstrap_failed",
                        "requested_levels": normalized,
                        "previous_levels": previous,
                        "error_type": type(exc).__name__,
                        "error": str(exc)[:300],
                    }
                },
            )
            return False

        async with self._lock:
            if self._levels != previous:
                return False
            self._levels = normalized
            self._snapshot_levels = snapshot_levels
            for symbol, old_book in existing:
                if symbol not in self._symbols:
                    continue
                if self._books.get(symbol) is not old_book:
                    continue
                self._books[symbol] = refreshed[symbol]
            # Any book created concurrently while REST refreshes were in flight
            # still carries the old depth. Invalidate it so the next diff
            # bootstraps at the verified new depth.
            for symbol, book in list(self._books.items()):
                if (
                    book.output_levels != normalized
                    or book.max_levels < normalized
                ):
                    self._books.pop(symbol, None)
                    self._bootstrap_retry_at.pop(symbol, None)
                    self._bootstrap_backoff.pop(symbol, None)
            return True

    def forensics_snapshot(self) -> dict[str, Any]:
        return {
            "levels": self._levels,
            "snapshot_levels": int(getattr(self, "_snapshot_levels", self._levels)),
            "reconnect_count": self._reconnect_count,
            "reconnect_recovery_by_symbol": {
                symbol: {
                    "count": int(metrics.get("count", 0)),
                    "last_recovery_ms": metrics.get("last_recovery_ms"),
                    "recovery_latency": dict(metrics.get("recovery_latency", {})),
                    "pending": symbol in self._reconnect_started_at_by_symbol,
                }
                for symbol, metrics in self._reconnect_recovery_by_symbol.items()
            }
            | {
                symbol: {
                    "count": 0,
                    "last_recovery_ms": None,
                    "recovery_latency": {
                        "count": 0,
                        "p50_ms": None,
                        "p95_ms": None,
                        "p99_ms": None,
                        "max_ms": None,
                    },
                    "pending": True,
                }
                for symbol in self._reconnect_started_at_by_symbol
                if symbol not in self._reconnect_recovery_by_symbol
            },
            "books": {
                symbol: book.forensics_snapshot()
                for symbol, book in self._books.items()
            },
        }

    async def __anext__(self) -> OrderBookSnapshot:
        while True:
            data, stream_name = await self._stream_set.__anext__()
            if data is None:
                if stream_name == "__reconnect__":
                    self._reconnect_count += 1
                    reconnect_started = time.monotonic()
                    for symbol in self._symbols:
                        self._reconnect_started_at_by_symbol[symbol] = reconnect_started
                    async with self._lock:
                        # Never expose a pre-disconnect book after reconnect.
                        # The next diff for each symbol forces a fresh REST seed.
                        self._books.clear()
                        self._bootstrap_retry_at.clear()
                        self._bootstrap_backoff.clear()
                continue
            timing = data.get("_aitos_ws_frame_timing", {})
            self._last_frame_timing = dict(timing) if isinstance(timing, dict) else {}
            symbol = stream_name.split("@", 1)[0].upper()
            async with self._lock:
                if symbol not in self._symbols:
                    continue
                book = self._books.get(symbol)

            diff = parse_depth_diff_ws(data)
            if book is None:
                book = await self._bootstrap_book(symbol)
                if book is None:
                    continue

            try:
                snapshot = book.apply(diff)
            except OrderBookSequenceError as exc:
                logger.warning(
                    "managed order-book sequence gap; re-bootstrap from REST",
                    extra={
                        "aitos_extra": {
                            "stage": "orderbook_sequence_rebootstrap",
                            "symbol": symbol,
                            "first_update_id": diff.first_update_id,
                            "final_update_id": diff.final_update_id,
                            "previous_update_id": diff.previous_update_id,
                            "error": str(exc)[:300],
                        }
                    },
                )
                await self._invalidate_book(symbol)
                book = await self._bootstrap_book(symbol, force=True)
                if book is None:
                    continue
                try:
                    snapshot = book.apply(diff)
                except OrderBookSequenceError:
                    await self._invalidate_book(symbol)
                    delay = self._bootstrap_backoff.get(symbol, 1.0)
                    self._bootstrap_retry_at[symbol] = time.monotonic() + delay
                    self._bootstrap_backoff[symbol] = min(delay * 2.0, 30.0)
                    continue
            if snapshot is not None:
                self._record_reconnect_recovery(symbol)
                return snapshot

    @property
    def last_frame_timing(self) -> dict[str, float]:
        """Frame timing copied from the producer task for the latest book."""
        return dict(self._last_frame_timing)

    async def aclose(self) -> None:
        await self._stream_set.aclose()
