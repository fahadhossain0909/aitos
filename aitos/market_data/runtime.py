"""Runtime coordinator for the canonical market-data plane."""

from __future__ import annotations

# Keep the runtime coordinator in the canonical market-data module; ingestion
# and scanner reconfiguration depend on this public class and its lifecycle API.
import asyncio
import random
import time
from collections.abc import AsyncIterator, Callable

from aitos.logging_setup import get_logger

from .adapter import CanonicalMarketDataAdapter
from .bus import MarketDataBus
from .contracts import MarketSource
from .gateway import MarketDataGateway

logger = get_logger("aitos.market_data.runtime")
_RECONNECT_INITIAL_DELAY_SECONDS = 1.0
_RECONNECT_MAX_DELAY_SECONDS = 30.0
RECONNECT_STABLE_SECONDS = 10.0
RECONNECT_JITTER_FRACTION = 0.20
PUBLISH_RETRY_DELAY_SECONDS = 0.05
DEFAULT_STREAM_IDLE_TIMEOUT_SECONDS = 30.0
GATEWAY_DRAIN_WORKERS = 1
DEPTH_PRESSURE_THRESHOLD = 100
KLINE_TIMEFRAME = "1m"
KLINE_SYMBOL_LIMIT = 6


class CanonicalMarketDataRuntime:
    """Own exchange sockets and publish normalized events through one gateway."""

    def __init__(
        self,
        adapter: CanonicalMarketDataAdapter,
        market_bus: MarketDataBus,
        gateway: MarketDataGateway,
        symbols: list[str],
        orderbook_levels: int = 20,
        stream_idle_timeout_seconds: float = DEFAULT_STREAM_IDLE_TIMEOUT_SECONDS,
        enable_trades: bool = True,
        enable_orderbooks: bool = True,
        orderbook_symbols: list[str] | None = None,
        orderbook_fallback_levels: int = 100,
        kline_symbols: list[str] | None = None,
        enable_klines: bool = False,
    ) -> None:
        if stream_idle_timeout_seconds <= 0:
            raise ValueError("stream_idle_timeout_seconds must be positive")
        if not enable_trades and not enable_orderbooks and not enable_klines:
            raise ValueError("at least one market-data stream must be enabled")
        if orderbook_fallback_levels <= 0:
            raise ValueError("orderbook_fallback_levels must be positive")
        self.adapter = adapter
        self.market_bus = market_bus
        self.gateway = gateway
        self.symbols = list(dict.fromkeys(s.upper() for s in symbols))
        self.orderbook_symbols = list(
            dict.fromkeys(
                s.upper()
                for s in (
                    orderbook_symbols if orderbook_symbols is not None else symbols
                )
            )
        )
        self.kline_symbols = list(
            dict.fromkeys(s.upper() for s in (kline_symbols or []))
        )[:KLINE_SYMBOL_LIMIT]
        self.orderbook_levels = max(20, orderbook_levels)
        self.orderbook_fallback_levels = max(
            20, min(orderbook_fallback_levels, self.orderbook_levels)
        )
        self.stream_idle_timeout_seconds = stream_idle_timeout_seconds
        self.enable_trades = enable_trades
        self.enable_orderbooks = enable_orderbooks
        self.enable_klines = enable_klines
        self._tasks: list[asyncio.Task] = []
        self._drain_tasks: list[asyncio.Task] = []
        self._stopped = True
        self._reconfigure_lock = asyncio.Lock()
        self._depth_fallback_applied = False
        self._first_canonical_event_seen = False
        self._first_canonical_publish_seen = False
        self._stream_telemetry: dict[str, dict[str, object]] = {}
        self._trade_stream: object | None = None
        self._kline_stream: object | None = None
        self._orderbook_stream: object | None = None
        exchange = getattr(self.adapter, "exchange", None)
        if getattr(exchange, "websocket_transport_snapshot", None) is not None:
            self.gateway._transport_snapshot_provider = self._transport_snapshot

    def _transport_snapshot(self) -> dict[str, object]:
        exchange = getattr(self.adapter, "exchange", None)
        snapshot = (
            dict(exchange.websocket_transport_snapshot())
            if exchange is not None
            and hasattr(exchange, "websocket_transport_snapshot")
            else {}
        )
        snapshot["runtime_streams"] = {
            name: dict(value) for name, value in self._stream_telemetry.items()
        }
        adapter_forensics = getattr(self.adapter, "forensics_snapshot", None)
        if callable(adapter_forensics):
            try:
                snapshot["adapter_recovery"] = adapter_forensics()
            except Exception as exc:
                snapshot["adapter_recovery"] = {"diagnostics_error": type(exc).__name__}
        orderbook_forensics = getattr(
            self._orderbook_stream, "forensics_snapshot", None
        )
        if callable(orderbook_forensics):
            snapshot["orderbook_recovery"] = orderbook_forensics()
        return snapshot

    def _classify_timeout(self, stream_name: str) -> tuple[str, dict[str, object]]:
        exchange = getattr(self.adapter, "exchange", None)
        snapshot = (
            dict(exchange.websocket_transport_snapshot())
            if exchange is not None
            and hasattr(exchange, "websocket_transport_snapshot")
            else {}
        )
        # For managed (incremental) streams, the transport-level
        # last_first_frame_at / last_handshake_at are shared across all
        # streams on the *same* websocket.  The orderbook bootstrap
        # classification therefore MUST NOT consult them — it would
        # Trip on a handshake timestamp that belongs to a different
        # stream's reconnect.
        if snapshot.get("subscription_mode") == "managed_dynamic":
            return "idle_timeout", snapshot
        if stream_name != "orderbook":
            return "idle_timeout", snapshot
        handshake = snapshot.get("last_handshake_at")
        first_frame = snapshot.get("last_first_frame_at")
        if handshake and (not first_frame or str(first_frame) < str(handshake)):
            return "bootstrap_ready_timeout", snapshot
        return "idle_timeout", snapshot

    def _stream_state(self, stream_name: str) -> dict[str, object]:
        return self._stream_telemetry.setdefault(
            stream_name,
            {
                "restarts": 0,
                "idle_timeouts": 0,
                "errors": 0,
                "events": 0,
                "accepted": 0,
                "last_start_at": None,
                "last_event_at": None,
                "last_failure_at": None,
                "last_failure_kind": None,
                "last_failure_elapsed_seconds": 0.0,
                "consecutive_failures": 0,
                "last_reconnect_delay_seconds": None,
                "recovery_pending_since_monotonic": None,
                "recovery_count": 0,
                "last_recovery_seconds": None,
                "last_recovery_at": None,
                "recovery_samples_seconds": [],
                "recovery_latency": {
                    "count": 0,
                    "p50_seconds": None,
                    "p95_seconds": None,
                    "max_seconds": None,
                },
                "venue": str(
                    getattr(
                        getattr(getattr(self, "adapter", None), "venue", None),
                        "value",
                        getattr(getattr(self, "adapter", None), "venue", "unknown"),
                    )
                ),
                "market_type": str(
                    getattr(
                        getattr(getattr(self, "adapter", None), "market_type", None),
                        "value",
                        getattr(
                            getattr(self, "adapter", None),
                            "market_type",
                            "unknown",
                        ),
                    )
                ),
            },
        )

    async def start(self) -> None:
        if not self._stopped:
            return
        self._stopped = False
        self._first_canonical_event_seen = False
        self._first_canonical_publish_seen = False
        self._trade_stream = None
        self._kline_stream = None
        self._orderbook_stream = None
        self.gateway.begin_connect()
        self._drain_tasks = [
            asyncio.create_task(
                self._drain_loop(i), name=f"market-data-gateway-drain-{i}"
            )
            for i in range(GATEWAY_DRAIN_WORKERS)
        ]
        self._tasks = []
        self._start_trades_task()
        self._start_orderbook_task()
        self._start_kline_task()

    # -- trades ---------------------------------------------------------

    def _start_trades_task(self) -> None:
        if not self.enable_trades or not self.symbols:
            return
        self._tasks.append(
            asyncio.create_task(
                self._run("trades", self._trade_stream_factory),
                name="market-data-trades",
            )
        )

    def _trade_stream_factory(self) -> AsyncIterator:
        if hasattr(self.adapter, "stream_trades_managed"):
            return self._managed_trade_stream_gen()
        self._trade_stream = None
        return self.adapter.stream_trades(self.symbols)

    async def _managed_trade_stream_gen(self) -> AsyncIterator:
        stream = await self.adapter.stream_trades_managed(self.symbols)
        self._trade_stream = stream
        try:
            async for event in stream:
                yield event
        finally:
            self._trade_stream = None
            await stream.aclose()

    async def update_trade_symbols(self, symbols: list[str] | tuple[str, ...]) -> bool:
        """Reconfigure the live trade cohort.

        When the adapter supports managed streams, this updates the
        existing websocket subscription in place (SUBSCRIBE/UNSUBSCRIBE on
        the live connection) -- it does not cancel or reconnect anything,
        so routine churn (a position opening or closing, the scanner's
        ranking shifting) no longer costs a reconnect, an orderbook
        re-bootstrap, or a freshness gap.
        """
        normalized = list(dict.fromkeys(s.upper() for s in symbols if s))
        async with self._reconfigure_lock:
            if normalized == self.symbols:
                return False
            self.symbols = normalized
            if self._stopped:
                return True
            if self._trade_stream is not None and hasattr(
                self._trade_stream, "update_symbols"
            ):
                await self._trade_stream.update_symbols(normalized)
                return True
            tasks = [t for t in self._tasks if t.get_name() == "market-data-trades"]
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self._tasks = [t for t in self._tasks if t not in tasks]
            self._start_trades_task()
            return True

    # -- orderbook --------------------------------------------------------

    def _start_orderbook_task(self) -> None:
        if not self.enable_orderbooks or not self.orderbook_symbols:
            return
        self._tasks.append(
            asyncio.create_task(
                self._run("orderbook", self._orderbook_stream_factory),
                name="market-data-orderbook",
            )
        )

    def _orderbook_stream_factory(self) -> AsyncIterator:
        if hasattr(self.adapter, "stream_order_books_managed"):
            return self._managed_orderbook_stream_gen()
        self._orderbook_stream = None
        return self.adapter.stream_order_books(
            self.orderbook_symbols, self.orderbook_levels
        )

    async def _managed_orderbook_stream_gen(self) -> AsyncIterator:
        stream = await self.adapter.stream_order_books_managed(
            self.orderbook_symbols, levels=self.orderbook_levels
        )
        self._orderbook_stream = stream
        try:
            async for event in stream:
                yield event
        finally:
            self._orderbook_stream = None
            await stream.aclose()

    def _start_kline_task(self) -> None:
        if not self.enable_klines or not self.kline_symbols:
            return
        self._tasks.append(
            asyncio.create_task(
                self._run("klines", self._kline_stream_factory),
                name="market-data-klines",
            )
        )

    def _kline_stream_factory(self) -> AsyncIterator:
        if hasattr(self.adapter, "stream_klines_managed"):
            return self._managed_kline_stream_gen()
        self._kline_stream = None
        return self.adapter.stream_klines(self.kline_symbols, KLINE_TIMEFRAME)

    async def _managed_kline_stream_gen(self) -> AsyncIterator:
        stream = await self.adapter.stream_klines_managed(
            self.kline_symbols, KLINE_TIMEFRAME
        )
        self._kline_stream = stream
        try:
            async for event in stream:
                yield event
        finally:
            self._kline_stream = None
            await stream.aclose()

    async def update_kline_symbols(self, symbols: list[str] | tuple[str, ...]) -> bool:
        normalized = list(dict.fromkeys(s.upper() for s in symbols if s))[
            :KLINE_SYMBOL_LIMIT
        ]
        async with self._reconfigure_lock:
            if normalized == self.kline_symbols:
                return False
            self.kline_symbols = normalized
            if self._stopped:
                return True
            if self._kline_stream is not None and hasattr(
                self._kline_stream, "update_symbols"
            ):
                await self._kline_stream.update_symbols(normalized)
                return True
            tasks = [t for t in self._tasks if t.get_name() == "market-data-klines"]
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self._tasks = [t for t in self._tasks if t not in tasks]
            self._start_kline_task()
            return True

    async def update_orderbook_symbols(
        self, symbols: list[str] | tuple[str, ...]
    ) -> bool:
        normalized = list(dict.fromkeys(s.upper() for s in symbols if s))
        async with self._reconfigure_lock:
            if normalized == self.orderbook_symbols:
                return False
            self.orderbook_symbols = normalized
            if self._stopped:
                return True
            if self._orderbook_stream is not None and hasattr(
                self._orderbook_stream, "update_symbols"
            ):
                await self._orderbook_stream.update_symbols(normalized)
                return True
            await self._restart_orderbook_task()
            return True

    async def update_orderbook_levels(self, levels: int, reason: str) -> bool:
        levels = max(20, int(levels))
        async with self._reconfigure_lock:
            if levels == self.orderbook_levels:
                return False
            if self._stopped:
                self.orderbook_levels = levels
                return True
            stream = self._orderbook_stream
            if stream is not None and hasattr(stream, "update_levels"):
                try:
                    applied = bool(await stream.update_levels(levels))
                except Exception as exc:
                    logger.warning(
                        "live orderbook depth update failed; keeping prior depth",
                        extra={
                            "aitos_extra": {
                                "stage": "orderbook_depth_update_failed",
                                "requested_levels": levels,
                                "reason": reason,
                                "error_type": type(exc).__name__,
                                "error": str(exc)[:300],
                            }
                        },
                    )
                    return False
                if not applied:
                    return False
                self.orderbook_levels = levels
                logger.info(
                    "live orderbook depth updated",
                    extra={
                        "aitos_extra": {
                            "stage": "orderbook_depth_updated",
                            "levels": levels,
                            "reason": reason,
                        }
                    },
                )
                return True
            # Depth truncation is purely local -- Binance always sends full
            # depth diffs regardless of `levels` -- so the stream must apply
            # the new depth in place. Restart only when no live stream exists
            # or it lacks an in-place depth update hook.
            self.orderbook_levels = levels
            await self._restart_orderbook_task()
            return True

    async def _restart_orderbook_task(self) -> None:
        tasks = [t for t in self._tasks if t.get_name() == "market-data-orderbook"]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks = [t for t in self._tasks if t not in tasks]
        self._start_orderbook_task()

    async def stop(self) -> None:
        self._stopped = True
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        for task in self._drain_tasks:
            task.cancel()
        if self._drain_tasks:
            await asyncio.gather(*self._drain_tasks, return_exceptions=True)
        self._drain_tasks.clear()
        self.gateway.stop()

    async def _drain_loop(self, worker_id: int) -> None:
        while not self._stopped:
            try:
                published = await self.gateway.drain_once()
                if published and not self._first_canonical_publish_seen:
                    self._first_canonical_publish_seen = True
                await self._adapt_orderbook_depth()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "canonical market-data publish failed; continuing",
                    extra={
                        "aitos_extra": {
                            "stage": "canonical_publish_error",
                            "error": str(exc),
                            "error_type": type(exc).__name__,
                            "worker_id": worker_id,
                        }
                    },
                )
                await asyncio.sleep(PUBLISH_RETRY_DELAY_SECONDS)

    async def _adapt_orderbook_depth(self) -> None:
        if self._depth_fallback_applied:
            return
        queue = self.gateway.snapshot().get("queue", {})
        replaced = int(queue.get("replaced_oldest", 0))
        freshness_drops = int(self.gateway.health.freshness_drops)
        if (
            self.orderbook_levels > self.orderbook_fallback_levels
            and max(replaced, freshness_drops) >= DEPTH_PRESSURE_THRESHOLD
        ):
            applied = await self.update_orderbook_levels(
                self.orderbook_fallback_levels,
                reason=f"live-path pressure detected: replaced_oldest={replaced}, freshness_drops={freshness_drops}",
            )
            if applied:
                self._depth_fallback_applied = True

    async def _run(
        self, stream_name: str, stream_factory: Callable[[], AsyncIterator]
    ) -> None:
        delay = _RECONNECT_INITIAL_DELAY_SECONDS
        state = self._stream_state(stream_name)
        while not self._stopped:
            saw_event = False
            stream = None
            started = time.monotonic()
            failure_kind: str | None = None
            try:
                state["last_start_at"] = time.time()
                stream = stream_factory().__aiter__()
                while not self._stopped:
                    try:
                        timeout = (
                            None
                            if stream_name in ("orderbook", "trades", "klines")
                            else self.stream_idle_timeout_seconds
                        )
                        if timeout is None:
                            # Core managed market streams have no idle timeout.
                            # Avoid creating a wait_for task for every high-rate
                            # trade/book frame; direct await has identical
                            # cancellation and StopAsyncIteration semantics.
                            event = await stream.__anext__()
                        else:
                            event = await asyncio.wait_for(
                                stream.__anext__(), timeout=timeout
                            )
                    except StopAsyncIteration:
                        failure_kind = "stream_end"
                        break
                    except asyncio.TimeoutError as exc:
                        failure_kind, _ = self._classify_timeout(stream_name)
                        state["idle_timeouts"] = int(state["idle_timeouts"]) + 1
                        raise exc
                    saw_event = True
                    state["events"] = int(state["events"]) + 1
                    accepted = await self.gateway.accept_async(event)
                    if accepted:
                        state["accepted"] = int(state["accepted"]) + 1
                    state["last_event_at"] = time.time()
                    if accepted and event.source == MarketSource.WEBSOCKET:
                        recovery_started = state.get("recovery_pending_since_monotonic")
                        if isinstance(recovery_started, (int, float)):
                            recovery_seconds = max(
                                0.0, time.monotonic() - recovery_started
                            )
                            samples = state.setdefault("recovery_samples_seconds", [])
                            if not isinstance(samples, list):
                                samples = []
                                state["recovery_samples_seconds"] = samples
                            samples.append(recovery_seconds)
                            del samples[:-128]
                            ordered = sorted(float(value) for value in samples)

                            def _recovery_percentile(fraction: float) -> float:
                                index = min(
                                    len(ordered) - 1,
                                    int((len(ordered) - 1) * fraction + 0.5),
                                )
                                return round(ordered[index], 4)

                            state["recovery_count"] = (
                                int(state.get("recovery_count", 0)) + 1
                            )
                            state["last_recovery_seconds"] = round(recovery_seconds, 4)
                            state["last_recovery_at"] = time.time()
                            state["recovery_latency"] = {
                                "count": len(ordered),
                                "p50_seconds": _recovery_percentile(0.50),
                                "p95_seconds": _recovery_percentile(0.95),
                                "max_seconds": round(ordered[-1], 4),
                            }
                            state["recovery_pending_since_monotonic"] = None
                        self._first_canonical_event_seen = True
                        self.gateway.mark_connected()
                if self._stopped:
                    return
                failure_kind = failure_kind or "stream_end"
                self.gateway.mark_reconnecting()
                self.gateway.health.record_error(
                    stream_name, "stream ended unexpectedly"
                )
                state["errors"] = int(state["errors"]) + 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._stopped:
                    return
                failure_kind = failure_kind or type(exc).__name__
                self.gateway.mark_reconnecting()
                self.gateway.health.record_error(stream_name, str(exc))
                state["errors"] = int(state["errors"]) + 1
                state["last_failure_at"] = time.time()
            finally:
                if stream is not None and hasattr(stream, "aclose"):
                    try:
                        await stream.aclose()
                    except Exception:
                        logger.debug("canonical stream close failed", exc_info=True)
            elapsed = time.monotonic() - started
            if self._stopped:
                return
            state["last_failure_kind"] = failure_kind
            state["last_failure_elapsed_seconds"] = round(elapsed, 3)
            state["last_failure_at"] = time.time()
            if (
                int(state.get("accepted", 0)) > 0
                and state.get("recovery_pending_since_monotonic") is None
            ):
                state["recovery_pending_since_monotonic"] = time.monotonic()
            logger.warning(
                "canonical market-data stream restarting",
                extra={
                    "aitos_extra": {
                        "stage": "canonical_stream_restart",
                        "stream": stream_name,
                        "failure_kind": failure_kind,
                        "elapsed_seconds": round(elapsed, 3),
                        "saw_event": saw_event,
                        "idle_timeout_seconds": self.stream_idle_timeout_seconds,
                        "orderbook_symbols": (
                            list(self.orderbook_symbols)
                            if stream_name == "orderbook"
                            else None
                        ),
                    }
                },
            )
            state["restarts"] = int(state["restarts"]) + 1
            # Jitter prevents a fleet of stream tasks/instances from
            # reconnecting in lockstep after a shared exchange/network outage.
            jitter = random.uniform(
                1.0 - RECONNECT_JITTER_FRACTION,
                1.0 + RECONNECT_JITTER_FRACTION,
            )
            sleep_delay = min(
                _RECONNECT_MAX_DELAY_SECONDS,
                max(0.0, delay * jitter),
            )
            state["last_reconnect_delay_seconds"] = round(sleep_delay, 3)
            if elapsed >= RECONNECT_STABLE_SECONDS and saw_event:
                state["consecutive_failures"] = 0
                delay = _RECONNECT_INITIAL_DELAY_SECONDS
            else:
                state["consecutive_failures"] = int(state["consecutive_failures"]) + 1
                delay = min(_RECONNECT_MAX_DELAY_SECONDS, delay * 2)
            await asyncio.sleep(sleep_delay)
