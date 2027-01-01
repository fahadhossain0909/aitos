"""Event-driven live market cache backed by canonical MarketData V1."""

from __future__ import annotations

import asyncio
import math
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any

from aitos.core.contracts import Event
from aitos.core.immutable import FrozenDict, FrozenList, freeze_value
from aitos.eventbus.consumer_fencing import assert_current_consumer_fence
from aitos.eventbus.redis_bus import EventBus, Subscription
from aitos.intelligence.order_flow_engine import OrderFlowEngine
from aitos.intelligence.trade_depth_matcher import TradeDepthMatcher
from aitos.logging_setup import get_logger
from aitos.market_data.bus import MarketDataBus, market_event_from_wire
from aitos.market_data.contracts import MarketEventType, MarketSource
from aitos.models.market import OrderBookSnapshot, TradeSide, TradeTick

logger = get_logger("aitos.intelligence.live_scanner")
LIVE_SCANNER_GROUP = "live-scanner-cache-v1"
LIVE_TRADE_MAX_AGE_SECONDS = 15.0
LIVE_BOOK_MAX_AGE_SECONDS = 15.0


def _record_live_state_latency(
    stage: str,
    symbol: str,
    started: float,
    *,
    trace_id: str | None = None,
    event_id: str | None = None,
    failed: bool = False,
) -> None:
    """Record complete live-state handler latency without affecting delivery."""
    latency_ms = max(0.0, (time.perf_counter() - started) * 1000.0)
    try:
        from aitos.forensics.data_flow_hooks import (
            note_trace,
            record_error,
            record_output,
        )

        record_output(stage, symbol=symbol, latency_ms=latency_ms)
        if failed:
            record_error(stage, symbol=symbol, issue="processing_error")
        note_trace(
            trace_id=trace_id,
            stage=stage,
            symbol=symbol,
            event_id=event_id,
            latency_ms=latency_ms,
            extra={"phase": "handler_failed" if failed else "handler_completed"},
        )
    except Exception:
        pass


@dataclass(frozen=True, slots=True)
class LiveMarketSnapshot:
    """Immutable, versioned view of one symbol's canonical live state."""

    symbol: str
    version: int
    trades: tuple[TradeTick, ...]
    order_book: OrderBookSnapshot | None
    last_trade_at: datetime | None
    last_book_at: datetime | None
    last_trade_source_at: datetime | None
    last_book_source_at: datetime | None
    order_flow: object | None
    last_trade_trace_id: str | None
    last_book_trace_id: str | None
    last_trade_event_id: str | None
    last_book_event_id: str | None
    depth_event_history: tuple[Any, ...]
    awaiting_book_recovery: bool = False
    book_sequence_gaps: int = 0


@dataclass
class LiveSymbolCache:
    version: int = 0
    immutable_snapshot: LiveMarketSnapshot | None = None
    trades: deque = field(default_factory=deque)
    last_trade_at: datetime | None = None
    last_book_at: datetime | None = None
    last_trade_source_at: datetime | None = None
    last_book_source_at: datetime | None = None
    last_trade_received_at: datetime | None = None
    last_book_received_at: datetime | None = None
    last_trade_trace_id: str | None = None
    last_book_trace_id: str | None = None
    last_trade_event_id: str | None = None
    last_book_event_id: str | None = None
    order_book: OrderBookSnapshot | None = None
    liquidity_events: deque = field(default_factory=lambda: deque(maxlen=200))
    depth_event_history: deque = field(default_factory=lambda: deque(maxlen=200))
    depth_history_gap_at_ms: int | None = None
    awaiting_book_recovery: bool = False
    book_sequence_gaps: int = 0
    trade_depth_matcher: TradeDepthMatcher = field(default_factory=TradeDepthMatcher)
    order_flow: OrderFlowEngine = field(default_factory=OrderFlowEngine)
    stale_trade_rejections: int = 0
    stale_book_rejections: int = 0
    duplicate_trade_rejections: int = 0
    duplicate_book_rejections: int = 0
    hawkes_event_rejections: int = 0
    last_hawkes_timestamp: float | None = None
    last_hawkes_intensities: tuple[float, float] | None = None
    last_stale_trade_source_age_sec: float | None = None
    last_stale_book_source_age_sec: float | None = None
    recent_event_ids: OrderedDict[str, None] = field(default_factory=OrderedDict)
    duplicate_event_id_rejections: int = 0

    def has_seen_event(self, event_id: str | None) -> bool:
        return bool(event_id and event_id in self.recent_event_ids)

    def remember_event(self, event_id: str | None, *, max_events: int = 1024) -> None:
        if not event_id:
            return
        self.recent_event_ids[event_id] = None
        self.recent_event_ids.move_to_end(event_id)
        while len(self.recent_event_ids) > max_events:
            self.recent_event_ids.popitem(last=False)


class LiveScannerCache:
    """Maintain scanner state from canonical semantic market-data channels."""

    def __init__(
        self,
        event_bus: EventBus | None,
        symbols: list[str],
        max_trades: int = 5000,
        *,
        order_flow_max_trades: int | None = None,
        hawkes_engine=None,
    ) -> None:
        self._event_bus = event_bus
        self._bus = MarketDataBus(event_bus) if event_bus is not None else None
        self._hawkes_engine = hawkes_engine
        self._symbols = {s.upper() for s in symbols}
        self._max_trades = max(100, max_trades)
        self._order_flow_max_trades = max(
            1,
            int(
                order_flow_max_trades
                if order_flow_max_trades is not None
                else self._max_trades
            ),
        )
        self._state: dict[str, LiveSymbolCache] = {}
        self._trade_event_locks: dict[str, asyncio.Lock] = {}
        self._book_event_locks: dict[str, asyncio.Lock] = {}
        self._subscriptions: list[Subscription] = []
        self._initialized = False

    def update_symbols(self, symbols: list[str] | tuple[str, ...]) -> None:
        """Replace active symbol allowlist and prune dropped live-state caches."""
        normalized = {str(symbol).upper() for symbol in symbols if symbol}
        self._symbols = normalized
        for symbol in tuple(self._state):
            if symbol not in normalized:
                self._state.pop(symbol, None)

    def _cache(self, symbol: str) -> LiveSymbolCache:
        symbol = symbol.upper()
        if symbol not in self._state:
            self._state[symbol] = LiveSymbolCache(
                trades=deque(maxlen=self._max_trades),
                order_flow=OrderFlowEngine(max_trades=self._order_flow_max_trades),
            )
        return self._state[symbol]

    def snapshot(self, symbol: str) -> LiveSymbolCache | None:
        return self._state.get(symbol.upper())

    def snapshot_immutable(self, symbol: str) -> LiveMarketSnapshot | None:
        """Capture one non-mutable, versioned view without yielding the loop."""
        normalized = symbol.upper()
        state = self._state.get(normalized)
        if state is None:
            return None
        cached = state.immutable_snapshot
        if cached is not None and cached.version == state.version:
            return cached
        flow = (
            state.order_flow.snapshot()
            if getattr(state, "order_flow", None) is not None
            else None
        )
        # Nested book/depth structures are frozen once when they enter the
        # canonical cache. Rebuilding the same recursive immutable copies for
        # every scanner pass used to consume the event-loop thread under load.
        order_book = state.order_book
        snapshot = LiveMarketSnapshot(
            symbol=normalized,
            version=state.version,
            trades=tuple(state.trades),
            order_book=order_book,
            last_trade_at=state.last_trade_at,
            last_book_at=state.last_book_at,
            last_trade_source_at=state.last_trade_source_at,
            last_book_source_at=state.last_book_source_at,
            order_flow=flow,
            last_trade_trace_id=state.last_trade_trace_id,
            last_book_trace_id=state.last_book_trace_id,
            last_trade_event_id=state.last_trade_event_id,
            last_book_event_id=state.last_book_event_id,
            depth_event_history=tuple(
                freeze_value(event) for event in state.depth_event_history
            ),
            awaiting_book_recovery=bool(state.awaiting_book_recovery),
            book_sequence_gaps=int(state.book_sequence_gaps),
        )
        state.immutable_snapshot = snapshot
        return snapshot

    def _source_age_seconds(
        self, timestamp: datetime | None, now: datetime | None = None
    ) -> float | None:
        if timestamp is None:
            return None
        now = now or datetime.now(timezone.utc)
        return max(0.0, (now - timestamp).total_seconds())

    def is_book_fresh(self, symbol: str, max_age_seconds: float) -> bool:
        state = self._state.get(symbol.upper())
        if state is None or state.order_book is None:
            return False
        if state.awaiting_book_recovery:
            return False
        age = self._source_age_seconds(state.last_book_source_at or state.last_book_at)
        return age is not None and age <= max_age_seconds

    def is_trade_fresh(self, symbol: str, max_age_seconds: float) -> bool:
        state = self._state.get(symbol.upper())
        if state is None or state.last_trade_at is None:
            return False
        age = self._source_age_seconds(
            state.last_trade_source_at or state.last_trade_at
        )
        return age is not None and age <= max_age_seconds

    async def initialize(self, direct_market_data: bool = False) -> None:
        if self._initialized:
            return
        if self._event_bus is None:
            self._initialized = True
            return
        if direct_market_data:

            async def trade_handler(raw: Event) -> None:
                await self._on_trade_event(market_event_from_wire(raw.payload))

            async def book_handler(raw: Event) -> None:
                await self._on_book_event(market_event_from_wire(raw.payload))

            try:
                self._subscriptions = [
                    await self._event_bus.subscribe(
                        "market.trade",
                        trade_handler,
                        group=LIVE_SCANNER_GROUP,
                        live_only=True,
                        concurrency_class="critical",
                        max_in_flight=48,
                        single_active_group=True,
                        serialize_handlers=False,
                    ),
                    await self._event_bus.subscribe(
                        "market.book.snapshot",
                        book_handler,
                        group=LIVE_SCANNER_GROUP,
                        live_only=True,
                        concurrency_class="critical",
                        max_in_flight=48,
                        single_active_group=True,
                        serialize_handlers=False,
                    ),
                ]
            except TypeError:
                self._subscriptions = [
                    await self._event_bus.subscribe(
                        "market.trade",
                        trade_handler,
                        group=LIVE_SCANNER_GROUP,
                        start_id="$",
                        single_active_group=True,
                    ),
                    await self._event_bus.subscribe(
                        "market.book.snapshot",
                        book_handler,
                        group=LIVE_SCANNER_GROUP,
                        start_id="$",
                        single_active_group=True,
                    ),
                ]
        else:
            assert self._bus is not None
            self._subscriptions = [
                await self._bus.subscribe(
                    MarketEventType.TRADE,
                    self._on_trade_event,
                    group=LIVE_SCANNER_GROUP,
                    live_only=True,
                    concurrency_class="critical",
                    max_in_flight=48,
                    single_active_group=True,
                    serialize_handlers=False,
                ),
                await self._bus.subscribe(
                    MarketEventType.BOOK_SNAPSHOT,
                    self._on_book_event,
                    group=LIVE_SCANNER_GROUP,
                    live_only=True,
                    concurrency_class="critical",
                    max_in_flight=48,
                    single_active_group=True,
                    serialize_handlers=False,
                ),
            ]
        self._initialized = True

    async def shutdown(self, grace_period_seconds: float = 2.0) -> None:
        """Stop cache readers through the transport's bounded unsubscribe path.

        Redis XREADGROUP readers can remain inside a cancelled socket read.
        EventBus.unsubscribe owns the bounded wait and in-use connection
        disconnect fallback; a raw gather here can otherwise stall application
        shutdown indefinitely.
        """
        subscriptions, self._subscriptions = self._subscriptions, []
        unsubscribe = getattr(self._event_bus, "unsubscribe", None)
        wait_seconds = min(max(0.0, float(grace_period_seconds)), 2.0)
        for subscription in subscriptions:
            if callable(unsubscribe):
                try:
                    await unsubscribe(
                        subscription,
                        grace_period_seconds=wait_seconds,
                    )
                    continue
                except Exception as exc:
                    logger.warning(
                        "live scanner subscription unsubscribe failed; "
                        "using bounded cancellation fallback",
                        extra={
                            "aitos_extra": {
                                "topic": getattr(subscription, "topic_pattern", None),
                                "error_type": type(exc).__name__,
                            }
                        },
                    )

            cancel = getattr(subscription, "cancel", None)
            if callable(cancel):
                cancel()
            task = getattr(subscription, "_task", None)
            if not asyncio.isfuture(task):
                continue
            _, pending = await asyncio.wait({task}, timeout=wait_seconds)
            if pending:
                logger.error(
                    "live scanner subscription remained pending after bounded shutdown",
                    extra={
                        "aitos_extra": {
                            "topic": getattr(subscription, "topic_pattern", None),
                            "grace_period_seconds": wait_seconds,
                        }
                    },
                )
                # The owning EventBus retains the subscription and can make a
                # final transport-level cleanup attempt during its own shutdown.
                continue
            await asyncio.gather(task, return_exceptions=True)
        self._initialized = False

    def _observe_hawkes_trade(self, trade: TradeTick, state: LiveSymbolCache) -> None:
        """Forward accepted aggressor trades to an explicitly registered A-Stat model.

        Exchange trade IDs provide deterministic ordering for equal-millisecond
        timestamps. Equal timestamps are separated by one floating-point ULP;
        genuinely out-of-order timestamps are rejected rather than time-shifted.
        """
        engine = self._hawkes_engine
        if engine is None or not engine.has_hawkes_model(trade.symbol):
            return
        timestamp = trade.timestamp.timestamp()
        previous = state.last_hawkes_timestamp
        if previous is None:
            last_timestamp = getattr(engine, "last_hawkes_timestamp", None)
            if callable(last_timestamp):
                previous = last_timestamp(trade.symbol)
        if previous is not None:
            if timestamp < previous:
                state.hawkes_event_rejections += 1
                return
            if timestamp == previous:
                timestamp = math.nextafter(previous, math.inf)
        mark = 1 if trade.side == TradeSide.BUY else 0
        try:
            snapshot = engine.observe_marked_event(trade.symbol, timestamp, mark)
        except (KeyError, ValueError):
            state.hawkes_event_rejections += 1
            logger.warning(
                "live Hawkes event rejected",
                extra={
                    "aitos_extra": {
                        "symbol": trade.symbol,
                        "trade_id": trade.trade_id,
                        "timestamp": timestamp,
                    }
                },
            )
            return
        state.last_hawkes_timestamp = timestamp
        state.last_hawkes_intensities = snapshot.intensities

    async def accept_live_trade(self, trade: TradeTick) -> None:
        started = time.perf_counter()
        try:
            await self._accept_live_trade_impl(trade)
        except Exception:
            _record_live_state_latency(
                "live_state_trade_handler",
                str(trade.symbol or ""),
                started,
                failed=True,
            )
            raise
        _record_live_state_latency(
            "live_state_trade_handler",
            str(trade.symbol or ""),
            started,
        )

    async def _accept_live_trade_impl(self, trade: TradeTick) -> None:
        if trade.symbol.upper() not in self._symbols:
            return
        state = self._cache(trade.symbol)
        received_at = datetime.now(timezone.utc)
        if state.trades and trade.trade_id <= state.trades[-1].trade_id:
            state.duplicate_trade_rejections += 1
            try:
                from aitos.forensics.data_flow_hooks import record_drop
                from aitos.forensics.data_flow_schema import (
                    DataIssueClass,
                    PipelineStage,
                )

                record_drop(
                    PipelineStage.LIVE_STATE.value,
                    symbol=str(trade.symbol or ""),
                    issue=DataIssueClass.DUPLICATE.value,
                )
            except Exception:
                pass
            return
        if (
            state.last_trade_source_at is not None
            and trade.timestamp < state.last_trade_source_at
        ):
            state.hawkes_event_rejections += 1
            try:
                from aitos.forensics.data_flow_hooks import record_drop
                from aitos.forensics.data_flow_schema import (
                    DataIssueClass,
                    PipelineStage,
                )

                record_drop(
                    PipelineStage.LIVE_STATE.value,
                    symbol=str(trade.symbol or ""),
                    issue=DataIssueClass.STALE.value,
                )
            except Exception:
                pass
            logger.warning(
                "out-of-order live trade rejected",
                extra={
                    "aitos_extra": {
                        "symbol": trade.symbol,
                        "trade_id": trade.trade_id,
                        "source_timestamp": trade.timestamp,
                        "last_source_timestamp": state.last_trade_source_at,
                    }
                },
            )
            return
        await assert_current_consumer_fence()
        state.trades.append(trade)
        state.order_flow.ingest(trade)
        state.trade_depth_matcher.add_trade(trade)
        self._observe_hawkes_trade(trade, state)
        state.last_trade_at = received_at
        state.last_trade_source_at = trade.timestamp
        state.last_trade_received_at = received_at
        state.version += 1
        try:
            from aitos.forensics.data_flow_hooks import record_input, record_output
            from aitos.forensics.data_flow_schema import PipelineStage

            record_input(PipelineStage.LIVE_STATE.value, symbol=str(trade.symbol or ""))
            record_output(
                PipelineStage.LIVE_STATE.value, symbol=str(trade.symbol or "")
            )
        except Exception:
            pass

    async def accept_live_order_book(self, book: OrderBookSnapshot) -> None:
        started = time.perf_counter()
        try:
            await self._accept_live_order_book_impl(book)
        except Exception:
            _record_live_state_latency(
                "live_state_order_book_handler",
                str(book.symbol or ""),
                started,
                failed=True,
            )
            raise
        _record_live_state_latency(
            "live_state_order_book_handler",
            str(book.symbol or ""),
            started,
        )

    async def _accept_live_order_book_impl(self, book: OrderBookSnapshot) -> None:
        if book.symbol.upper() not in self._symbols:
            return
        state = self._cache(book.symbol)
        received_at = datetime.now(timezone.utc)
        if (
            state.order_book is not None
            and state.order_book.last_update_id == book.last_update_id
            and state.order_book.timestamp == book.timestamp
        ):
            state.duplicate_book_rejections += 1
            try:
                from aitos.forensics.data_flow_hooks import record_drop
                from aitos.forensics.data_flow_schema import (
                    DataIssueClass,
                    PipelineStage,
                )

                record_drop(
                    PipelineStage.LIVE_STATE.value,
                    symbol=str(book.symbol or ""),
                    issue=DataIssueClass.DUPLICATE.value,
                )
            except Exception:
                pass
            return
        depth_sequence_gap = bool(
            state.order_book is not None
            and (
                book.depth_event is None
                or int(book.depth_event.get("previous_update_id", -1))
                != state.order_book.last_update_id
            )
        )
        await assert_current_consumer_fence()
        if depth_sequence_gap:
            state.book_sequence_gaps += 1
            state.awaiting_book_recovery = True
            state.depth_event_history.clear()
            state.trade_depth_matcher.reset()
            state.depth_history_gap_at_ms = int(book.timestamp.timestamp() * 1000)
        else:
            state.awaiting_book_recovery = False
        depth_payload = book.depth_event
        if depth_payload is not None and not isinstance(
            depth_payload, (FrozenDict, FrozenList)
        ):
            book = replace(book, depth_event=freeze_value(depth_payload))
        state.order_book = book
        if book.depth_event:
            event_payload = dict(book.depth_event)
            if depth_sequence_gap:
                event_payload["sequence_gap"] = True
            depth_event = state.trade_depth_matcher.add_depth_event(event_payload)
            # The matcher must retain a mutable record while later trades are
            # attributed. Immutable scanner snapshots are frozen on demand and
            # cached by the live-state version.
            state.depth_event_history.append(depth_event)
        state.last_book_at = received_at
        state.last_book_source_at = book.timestamp
        state.last_book_received_at = received_at
        state.version += 1
        try:
            from aitos.forensics.data_flow_hooks import record_input, record_output
            from aitos.forensics.data_flow_schema import PipelineStage

            record_input(PipelineStage.LIVE_STATE.value, symbol=str(book.symbol or ""))
            record_output(PipelineStage.LIVE_STATE.value, symbol=str(book.symbol or ""))
        except Exception:
            pass

    async def _on_trade_event(self, event) -> None:
        started = time.perf_counter()
        symbol = str(getattr(event, "symbol", "") or "").upper()
        lock = self._trade_event_locks.setdefault(symbol, asyncio.Lock())
        try:
            async with lock:
                await self._on_trade_event_impl(event)
        except Exception:
            _record_live_state_latency(
                "live_state_trade_handler",
                str(getattr(event, "symbol", "") or ""),
                started,
                trace_id=getattr(event, "trace_id", None),
                event_id=getattr(event, "event_id", None),
                failed=True,
            )
            raise
        _record_live_state_latency(
            "live_state_trade_handler",
            str(getattr(event, "symbol", "") or ""),
            started,
            trace_id=getattr(event, "trace_id", None),
            event_id=getattr(event, "event_id", None),
        )

    async def _on_trade_event_impl(self, event) -> None:
        # This cache is the Futures scanner state. Spot shares semantic
        # channels, but must never contaminate same-symbol Futures features.
        if getattr(event, "market_type", None) == "spot":
            return
        if event.symbol.upper() not in self._symbols:
            return
        state = self._cache(event.symbol)
        received_at = datetime.now(timezone.utc)
        source_age = (received_at - event.event_time).total_seconds()
        if (
            event.source != MarketSource.WEBSOCKET
            or source_age > LIVE_TRADE_MAX_AGE_SECONDS
        ):
            state.stale_trade_rejections += 1
            state.last_stale_trade_source_age_sec = round(max(0.0, source_age), 3)
            return
        event_id = getattr(event, "event_id", None)
        if state.has_seen_event(event_id):
            state.duplicate_event_id_rejections += 1
            state.duplicate_trade_rejections += 1
            try:
                from aitos.forensics.data_flow_hooks import note_trace

                note_trace(
                    trace_id=getattr(event, "trace_id", None),
                    stage="live_state_trade_handler",
                    symbol=str(event.symbol or ""),
                    event_id=event_id,
                    extra={"phase": "duplicate_event_id_rejected"},
                )
            except Exception:
                pass
            return
        payload = dict(event.payload)
        payload["symbol"] = event.symbol
        payload["timestamp"] = event.event_time.isoformat()
        trade = TradeTick.from_dict(payload)
        if state.trades and trade.trade_id <= state.trades[-1].trade_id:
            state.duplicate_trade_rejections += 1
            return
        await assert_current_consumer_fence()
        state.trades.append(trade)
        state.order_flow.ingest(trade)
        state.trade_depth_matcher.add_trade(trade)
        self._observe_hawkes_trade(trade, state)
        state.last_trade_at = received_at
        state.last_trade_source_at = event.event_time
        state.last_trade_received_at = received_at
        state.last_trade_trace_id = getattr(event, "trace_id", None)
        state.last_trade_event_id = getattr(event, "event_id", None)
        state.remember_event(event_id)
        state.version += 1
        try:
            from aitos.forensics.data_flow_hooks import (
                note_trace,
                record_input,
                record_output,
            )
            from aitos.forensics.data_flow_schema import PipelineStage

            record_input(PipelineStage.LIVE_STATE.value, symbol=str(event.symbol or ""))
            record_output(
                PipelineStage.LIVE_STATE.value, symbol=str(event.symbol or "")
            )
            note_trace(
                trace_id=getattr(event, "trace_id", None),
                stage=PipelineStage.LIVE_STATE.value,
                symbol=str(event.symbol or ""),
                event_id=getattr(event, "event_id", None),
                extra={
                    "event_type": event.event_type.value,
                    "phase": "state_updated",
                },
            )
        except Exception:
            pass

    async def _on_book_event(self, event) -> None:
        started = time.perf_counter()
        symbol = str(getattr(event, "symbol", "") or "").upper()
        lock = self._book_event_locks.setdefault(symbol, asyncio.Lock())
        try:
            async with lock:
                await self._on_book_event_impl(event)
        except Exception:
            _record_live_state_latency(
                "live_state_order_book_handler",
                str(getattr(event, "symbol", "") or ""),
                started,
                trace_id=getattr(event, "trace_id", None),
                event_id=getattr(event, "event_id", None),
                failed=True,
            )
            raise
        _record_live_state_latency(
            "live_state_order_book_handler",
            str(getattr(event, "symbol", "") or ""),
            started,
            trace_id=getattr(event, "trace_id", None),
            event_id=getattr(event, "event_id", None),
        )

    async def _on_book_event_impl(self, event) -> None:
        if getattr(event, "market_type", None) == "spot":
            return
        if event.symbol.upper() not in self._symbols:
            return
        state = self._cache(event.symbol)
        received_at = datetime.now(timezone.utc)
        source_age = (received_at - event.event_time).total_seconds()
        if (
            event.source != MarketSource.WEBSOCKET
            or source_age > LIVE_BOOK_MAX_AGE_SECONDS
        ):
            state.stale_book_rejections += 1
            state.last_stale_book_source_age_sec = round(max(0.0, source_age), 3)
            return
        event_id = getattr(event, "event_id", None)
        if state.has_seen_event(event_id):
            state.duplicate_event_id_rejections += 1
            state.duplicate_book_rejections += 1
            try:
                from aitos.forensics.data_flow_hooks import note_trace

                note_trace(
                    trace_id=getattr(event, "trace_id", None),
                    stage="live_state_order_book_handler",
                    symbol=str(event.symbol or ""),
                    event_id=event_id,
                    extra={"phase": "duplicate_event_id_rejected"},
                )
            except Exception:
                pass
            return
        payload = dict(event.payload)
        payload["symbol"] = event.symbol
        payload["timestamp"] = event.event_time.isoformat()
        book = OrderBookSnapshot.from_dict(payload)
        if (
            state.order_book is not None
            and state.order_book.last_update_id == book.last_update_id
            and state.order_book.timestamp == book.timestamp
        ):
            state.duplicate_book_rejections += 1
            return
        depth_sequence_gap = bool(
            state.order_book is not None
            and (
                book.depth_event is None
                or int(book.depth_event.get("previous_update_id", -1))
                != state.order_book.last_update_id
            )
        )
        await assert_current_consumer_fence()
        if depth_sequence_gap:
            state.book_sequence_gaps += 1
            state.awaiting_book_recovery = True
            state.depth_event_history.clear()
            state.trade_depth_matcher.reset()
            state.depth_history_gap_at_ms = int(book.timestamp.timestamp() * 1000)
        else:
            state.awaiting_book_recovery = False
        depth_payload = book.depth_event
        if depth_payload is not None and not isinstance(
            depth_payload, (FrozenDict, FrozenList)
        ):
            book = replace(book, depth_event=freeze_value(depth_payload))
        state.order_book = book
        if book.depth_event:
            event_payload = dict(book.depth_event)
            if depth_sequence_gap:
                event_payload["sequence_gap"] = True
            depth_event = state.trade_depth_matcher.add_depth_event(event_payload)
            # The matcher must retain a mutable record while later trades are
            # attributed. Immutable scanner snapshots are frozen on demand and
            # cached by the live-state version.
            state.depth_event_history.append(depth_event)
        state.last_book_at = received_at
        state.last_book_source_at = event.event_time
        state.last_book_received_at = received_at
        state.last_book_trace_id = getattr(event, "trace_id", None)
        state.last_book_event_id = getattr(event, "event_id", None)
        state.remember_event(event_id)
        state.version += 1
        try:
            from aitos.forensics.data_flow_hooks import (
                note_trace,
                record_input,
                record_output,
            )
            from aitos.forensics.data_flow_schema import PipelineStage

            record_input(PipelineStage.LIVE_STATE.value, symbol=str(event.symbol or ""))
            record_output(
                PipelineStage.LIVE_STATE.value, symbol=str(event.symbol or "")
            )
            note_trace(
                trace_id=getattr(event, "trace_id", None),
                stage=PipelineStage.LIVE_STATE.value,
                symbol=str(event.symbol or ""),
                event_id=getattr(event, "event_id", None),
                extra={"event_type": event.event_type.value, "phase": "state_updated"},
            )
        except Exception:
            pass

    async def _on_liquidity(self, event) -> None:
        if event.symbol.upper() in self._symbols:
            self._cache(event.symbol).liquidity_events.append(dict(event.payload))

    def freshness_snapshot(self, symbol: str) -> dict[str, object]:
        state = self._state.get(symbol.upper())
        now = datetime.now(timezone.utc)
        if state is None:
            return {
                "cache_has_state": False,
                "snapshot_version": None,
                "trade_source_age_ms": None,
                "book_source_age_ms": None,
                "trade_receive_lag_ms": None,
                "book_receive_lag_ms": None,
                "trade_consumer_lag_ms": None,
                "book_consumer_lag_ms": None,
                "source_age_ms": None,
                "trade_age_sec": None,
                "book_age_sec": None,
                "trade_consumer_lag_sec": None,
                "book_consumer_lag_sec": None,
            }
        trade_age = (
            (now - (state.last_trade_source_at or state.last_trade_at)).total_seconds()
            * 1000
            if (state.last_trade_source_at or state.last_trade_at)
            else None
        )
        book_age = (
            (now - (state.last_book_source_at or state.last_book_at)).total_seconds()
            * 1000
            if (state.last_book_source_at or state.last_book_at)
            else None
        )
        trade_lag = (
            (state.last_trade_received_at - state.last_trade_source_at).total_seconds()
            * 1000
            if state.last_trade_received_at and state.last_trade_source_at
            else (
                (state.last_trade_received_at - state.last_trade_at).total_seconds()
                * 1000
                if state.last_trade_received_at and state.last_trade_at
                else None
            )
        )
        book_lag = (
            (state.last_book_received_at - state.last_book_source_at).total_seconds()
            * 1000
            if state.last_book_received_at and state.last_book_source_at
            else (
                (state.last_book_received_at - state.last_book_at).total_seconds()
                * 1000
                if state.last_book_received_at and state.last_book_at
                else None
            )
        )
        ages = [v for v in (trade_age, book_age) if v is not None]
        return {
            "cache_has_state": True,
            "snapshot_version": state.version,
            "trade_source_age_ms": trade_age,
            "book_source_age_ms": book_age,
            "trade_receive_lag_ms": trade_lag,
            "book_receive_lag_ms": book_lag,
            "trade_consumer_lag_ms": trade_lag,
            "book_consumer_lag_ms": book_lag,
            "source_age_ms": max(ages) if ages else None,
            "trade_age_sec": (
                (now - state.last_trade_at).total_seconds()
                if state.last_trade_at
                else None
            ),
            "book_age_sec": (
                (now - state.last_book_at).total_seconds()
                if state.last_book_at
                else None
            ),
            "trade_consumer_lag_sec": (
                trade_lag / 1000 if trade_lag is not None else None
            ),
            "book_consumer_lag_sec": book_lag / 1000 if book_lag is not None else None,
        }
