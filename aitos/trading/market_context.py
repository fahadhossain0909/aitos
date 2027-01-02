"""Market context provider for live Exit Intelligence.

Bridges LiveMarketStateStore into the kwargs that TradeLifecycle.update_price
/ PositionManager.evaluate expect. Without a provider, EIE runs price-only.

This module also owns the canonical runtime bridge from live market-price
EventBus messages to open-position ``TradeLifecycle.update_price`` calls.
The bridge is installed at the EventBus subscription boundary so the exact
callback consumed by Redis is deterministic; this avoids relying on a class
method monkey-patch being observed by an already-bound callback.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol

from aitos.core.contracts import Event
from aitos.intelligence.liquidity_intelligence import LiquidityLevel
from aitos.intelligence.liquidity_tracker import LiquidityEvent
from aitos.intelligence.order_flow_engine import OrderFlowFeatures
from aitos.logging_setup import get_logger

logger = get_logger("aitos.trading.market_context")
POSITION_CONTEXT_MAX_SOURCE_AGE_SECONDS = 5.0
_BRIDGE_DELIVERIES = 0
_BRIDGE_SNAPSHOT_MISMATCHES = 0


@dataclass(frozen=True)
class MarketContext:
    order_flow: OrderFlowFeatures | None = None
    liquidity_events: tuple[LiquidityEvent, ...] = ()
    prior_highs: tuple[float, ...] = ()
    prior_lows: tuple[float, ...] = ()
    swing_highs: tuple[float, ...] = ()
    swing_lows: tuple[float, ...] = ()
    structure_break_level: float | None = None
    atr: float | None = None
    trend_strength: float | None = None
    volume_profile: Any = None
    extra_features: dict[str, float] = field(default_factory=dict)
    source: str = "none"
    liquidity_levels: tuple[LiquidityLevel, ...] = ()
    snapshot_version: int | None = None
    snapshot_symbol: str | None = None
    snapshot_trade_event_id: str | None = None
    snapshot_book_event_id: str | None = None
    snapshot_trade_trace_id: str | None = None
    snapshot_book_trace_id: str | None = None
    snapshot_trade_source_at: datetime | str | None = None
    snapshot_book_source_at: datetime | str | None = None
    source_time_complete: bool = False

    def as_kwargs(self) -> dict[str, Any]:
        return {
            "order_flow": self.order_flow,
            "volume_profile": self.volume_profile,
            "liquidity_events": self.liquidity_events,
            "liquidity_levels": self.liquidity_levels,
            "prior_highs": self.prior_highs,
            "prior_lows": self.prior_lows,
            "swing_highs": self.swing_highs,
            "swing_lows": self.swing_lows,
            "structure_break_level": self.structure_break_level,
            "atr": self.atr,
            "trend_strength": self.trend_strength,
            "extra_features": self.extra_features or None,
        }


class MarketContextProvider(Protocol):
    def get_context(self, symbol: str) -> MarketContext: ...


class LiveStateContextProvider:
    def __init__(self, store: Any) -> None:
        self._store = store

    def get_context(self, symbol: str) -> MarketContext:
        try:
            snap = self._store.snapshot_model(symbol)
        except Exception as exc:  # noqa: BLE001
            logger.debug("live state context unavailable: %s", exc)
            return MarketContext(source="live_state_error")
        if snap is None:
            return MarketContext(source="live_state_missing")
        return MarketContext(
            order_flow=snap.order_flow,
            liquidity_events=snap.liquidity_events,
            liquidity_levels=tuple(getattr(snap, "liquidity_levels", ()) or ()),
            source="live_state",
            snapshot_version=getattr(snap, "version", None),
            snapshot_symbol=getattr(snap, "symbol", symbol.upper()),
            snapshot_trade_event_id=getattr(snap, "last_trade_event_id", None),
            snapshot_book_event_id=getattr(snap, "last_book_event_id", None),
            snapshot_trade_trace_id=getattr(snap, "last_trade_trace_id", None),
            snapshot_book_trace_id=getattr(snap, "last_book_trace_id", None),
            snapshot_trade_source_at=getattr(snap, "last_trade_source_at", None),
            snapshot_book_source_at=getattr(snap, "last_book_source_at", None),
            source_time_complete=bool(
                getattr(snap, "last_trade_source_at", None)
                and getattr(snap, "last_book_source_at", None)
            ),
        )


class CompositeContextProvider:
    def __init__(self, *providers: MarketContextProvider) -> None:
        self._providers = list(providers)

    def get_context(self, symbol: str) -> MarketContext:
        of = None
        events: list[LiquidityEvent] = []
        levels: list[LiquidityLevel] = []
        prior_h: list[float] = []
        prior_l: list[float] = []
        swing_h: list[float] = []
        swing_l: list[float] = []
        structure_break = None
        atr = None
        trend = None
        vp = None
        extra: dict[str, float] = {}
        sources: list[str] = []
        snapshot_metadata: dict[str, Any] = {}
        source_time_complete = True

        for p in self._providers:
            try:
                ctx = p.get_context(symbol)
            except Exception:  # noqa: BLE001
                continue
            sources.append(ctx.source)
            if _has_context_features(ctx) and not ctx.source_time_complete:
                source_time_complete = False
            if ctx.order_flow is not None:
                of = ctx.order_flow
            if ctx.liquidity_events:
                events.extend(ctx.liquidity_events)
            if ctx.liquidity_levels:
                levels.extend(ctx.liquidity_levels)
            if ctx.prior_highs:
                prior_h.extend(ctx.prior_highs)
            if ctx.prior_lows:
                prior_l.extend(ctx.prior_lows)
            if ctx.swing_highs:
                swing_h.extend(ctx.swing_highs)
            if ctx.swing_lows:
                swing_l.extend(ctx.swing_lows)
            if ctx.structure_break_level is not None:
                structure_break = ctx.structure_break_level
            if ctx.atr is not None:
                atr = ctx.atr
            if ctx.trend_strength is not None:
                trend = ctx.trend_strength
            if ctx.volume_profile is not None:
                vp = ctx.volume_profile
            extra.update(ctx.extra_features)
            if ctx.snapshot_version is not None:
                snapshot_metadata = {
                    "snapshot_version": ctx.snapshot_version,
                    "snapshot_symbol": ctx.snapshot_symbol,
                    "snapshot_trade_event_id": ctx.snapshot_trade_event_id,
                    "snapshot_book_event_id": ctx.snapshot_book_event_id,
                    "snapshot_trade_trace_id": ctx.snapshot_trade_trace_id,
                    "snapshot_book_trace_id": ctx.snapshot_book_trace_id,
                    "snapshot_trade_source_at": ctx.snapshot_trade_source_at,
                    "snapshot_book_source_at": ctx.snapshot_book_source_at,
                }

        return MarketContext(
            order_flow=of,
            liquidity_events=tuple(events),
            liquidity_levels=tuple(levels),
            prior_highs=tuple(prior_h),
            prior_lows=tuple(prior_l),
            swing_highs=tuple(swing_h),
            swing_lows=tuple(swing_l),
            structure_break_level=structure_break,
            atr=atr,
            trend_strength=trend,
            volume_profile=vp,
            extra_features=extra,
            source="+".join(sources) if sources else "empty",
            source_time_complete=source_time_complete,
            **snapshot_metadata,
        )


def _has_context_features(context: MarketContext) -> bool:
    return bool(
        context.order_flow is not None
        or context.liquidity_events
        or context.liquidity_levels
        or context.prior_highs
        or context.prior_lows
        or context.swing_highs
        or context.swing_lows
        or context.structure_break_level is not None
        or context.atr is not None
        or context.trend_strength is not None
        or context.volume_profile is not None
        or context.extra_features
    )


def _parse_source_time(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = float(value) / 1000.0 if abs(float(value)) >= 1e11 else float(value)
        try:
            parsed = datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    elif isinstance(value, str) and value.strip():
        raw = value.strip()
        try:
            numeric = float(raw)
        except ValueError:
            try:
                parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            except ValueError:
                return None
        else:
            seconds = numeric / 1000.0 if abs(numeric) >= 1e11 else numeric
            try:
                parsed = datetime.fromtimestamp(seconds, tz=timezone.utc)
            except (OverflowError, OSError, ValueError):
                return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _event_source_time(event: Event) -> datetime | None:
    payload = event.payload if isinstance(event.payload, dict) else {}
    nested = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
    for candidate in (
        payload.get("event_time"),
        payload.get("source_ts"),
        payload.get("timestamp"),
        payload.get("T"),
        payload.get("close_time"),
        nested.get("event_time"),
        nested.get("source_ts"),
        nested.get("timestamp"),
        nested.get("T"),
        nested.get("close_time"),
    ):
        parsed = _parse_source_time(candidate)
        if parsed is not None:
            return parsed
    return None


class CallableContextProvider:
    def __init__(self, fn: Callable[[str], MarketContext]) -> None:
        self._fn = fn

    def get_context(self, symbol: str) -> MarketContext:
        return self._fn(symbol)


async def handle_position_market_event(
    trade_lifecycle: Any,
    provider: MarketContextProvider | None,
    event: Event,
) -> bool:
    """Deliver a live price event to every open position for that symbol.

    Returns ``True`` when a market-price event has been consumed by this
    canonical position bridge. This prevents a second native price path from
    racing the canonical ``update_price`` call.
    """
    global _BRIDGE_DELIVERIES, _BRIDGE_SNAPSHOT_MISMATCHES

    if not (
        event.topic.startswith("market.kline.")
        or event.topic.startswith("market.trade.")
    ):
        return False

    symbol = event.payload.get("symbol")
    price = event.payload.get("close", event.payload.get("price"))
    from aitos.trading.lifecycle import _valid_market_price

    if not symbol or not _valid_market_price(price):
        return True

    symbol = str(symbol).upper()
    current_price = float(price)
    matching_trades = [
        trade
        for trade in list(trade_lifecycle.get_open_trades())
        if str(getattr(trade, "symbol", "")).upper() == symbol
    ]
    if not matching_trades:
        return True

    ctx = MarketContext(source="none")
    try:
        if provider is not None:
            ctx = provider.get_context(symbol)
        trade_event = event.topic.startswith("market.trade.")
        kline_event = event.topic.startswith("market.kline.")
        source_time_mismatch = False
        if kline_event and _has_context_features(ctx):
            event_source_time = _event_source_time(event)
            snapshot_source_times = (
                _parse_source_time(ctx.snapshot_trade_source_at),
                _parse_source_time(ctx.snapshot_book_source_at),
            )
            source_time_mismatch = (
                not ctx.source_time_complete
                or event_source_time is None
                or any(value is None for value in snapshot_source_times)
                or any(
                    value is not None
                    and (
                        value > event_source_time
                        or (event_source_time - value).total_seconds()
                        > POSITION_CONTEXT_MAX_SOURCE_AGE_SECONDS
                    )
                    for value in snapshot_source_times
                )
            )
        if (
            trade_event
            and ctx.snapshot_version is not None
            and (
                ctx.snapshot_symbol != symbol
                or ctx.snapshot_trade_event_id != event.event_id
            )
        ) or source_time_mismatch:
            # Never combine a triggering event with newer or unprovenanced
            # context. Keep the price update itself, but fail closed on
            # contextual features whose source-time alignment is unknown.
            _BRIDGE_SNAPSHOT_MISMATCHES += 1
            if (
                _BRIDGE_SNAPSHOT_MISMATCHES == 1
                or _BRIDGE_SNAPSHOT_MISMATCHES % 100 == 0
            ):
                logger.warning(
                    "position market context skipped due to snapshot event mismatch",
                    extra={
                        "aitos_extra": {
                            "symbol": symbol,
                            "trigger_event_id": event.event_id,
                            "snapshot_version": ctx.snapshot_version,
                            "snapshot_symbol": ctx.snapshot_symbol,
                            "snapshot_trade_event_id": ctx.snapshot_trade_event_id,
                            "event_source_time": (
                                _event_source_time(event).isoformat()
                                if kline_event and _event_source_time(event)
                                else None
                            ),
                            "source_time_complete": ctx.source_time_complete,
                            "mismatch_count": _BRIDGE_SNAPSHOT_MISMATCHES,
                        }
                    },
                )
            ctx = MarketContext(source="snapshot_event_mismatch")
        ctx_kwargs = ctx.as_kwargs()
    except Exception as exc:  # noqa: BLE001
        logger.debug("position market context unavailable: %s", exc)
        ctx = MarketContext(source="context_error")
        ctx_kwargs = {}

    for trade in matching_trades:
        await trade_lifecycle.update_price(trade.trade_id, current_price, **ctx_kwargs)
        _BRIDGE_DELIVERIES += 1
        if _BRIDGE_DELIVERIES == 1 or _BRIDGE_DELIVERIES % 100 == 0:
            logger.info(
                "POSITION_MONITOR market bridge delivered live price",
                extra={
                    "aitos_extra": {
                        "deliveries": _BRIDGE_DELIVERIES,
                        "trade_id": trade.trade_id,
                        "symbol": symbol,
                        "price": current_price,
                        "topic": event.topic,
                        "market_event_id": event.event_id,
                        "context_source": ctx.source if provider else "none",
                        "snapshot_version": ctx.snapshot_version if provider else None,
                        "snapshot_symbol": ctx.snapshot_symbol if provider else None,
                        "snapshot_trade_event_id": (
                            ctx.snapshot_trade_event_id if provider else None
                        ),
                        "snapshot_book_event_id": (
                            ctx.snapshot_book_event_id if provider else None
                        ),
                        "matched_positions": len(matching_trades),
                    }
                },
            )

    from aitos.trading.price_freshness import get_global_tracker

    get_global_tracker().note_seen(symbol)

    return True


def install_trade_lifecycle_market_bridge() -> None:
    """Install a canonical market bridge at both lifecycle and EventBus edges.

    The lifecycle wrapper preserves compatibility for direct callers. The
    EventBus wrapper is the production-critical path: it replaces the exact
    bound ``TradeLifecycle.handle_event`` callback supplied to
    ``EventBus.subscribe`` before Redis consumers are created.
    """
    from aitos.eventbus.redis_bus import EventBus
    from aitos.trading.lifecycle import TradeLifecycle

    if not getattr(TradeLifecycle, "_aitos_canonical_market_bridge_installed", False):
        original_handle_event = TradeLifecycle.handle_event

        async def _canonical_handle_event(self: Any, event: Event):
            provider = getattr(self, "market_context_provider", None)
            if await handle_position_market_event(self, provider, event):
                return None
            return await original_handle_event(self, event)

        TradeLifecycle.handle_event = _canonical_handle_event
        TradeLifecycle._aitos_canonical_market_bridge_installed = True

    if getattr(EventBus, "_aitos_canonical_position_subscription_installed", False):
        return

    original_subscribe = EventBus.subscribe

    async def _canonical_subscribe(
        self: Any,
        topic: str,
        handler: Callable[..., Any],
        group: str = "default",
        start_id: str = "0",
        live_only: bool | None = None,
        max_in_flight: int = 1,
        recover_pending: bool = False,
        concurrency_class: str = "default",
        single_active_group: bool = False,
        serialize_handlers: bool | None = None,
    ):
        """Preserve EventBus.subscribe compatibility while binding the bridge.

        ``live_only=True`` is accepted for older semantic consumers and is
        translated to the EventBus' canonical ``start_id='$'`` contract.
        Explicit ``start_id`` remains authoritative when ``live_only`` is not
        provided.
        """
        if live_only is True:
            start_id = "$"
        elif live_only is False and start_id == "$":
            start_id = "0"

        lifecycle = getattr(handler, "__self__", None)
        is_position_lifecycle = (
            lifecycle is not None
            and hasattr(lifecycle, "get_open_trades")
            and hasattr(lifecycle, "update_price")
            and hasattr(lifecycle, "market_context_provider")
        )
        is_market_topic = topic.startswith("market.kline.") or topic.startswith(
            "market.trade."
        )
        if is_position_lifecycle and is_market_topic:

            async def _position_market_handler(event: Event):
                provider = getattr(lifecycle, "market_context_provider", None)
                return await handle_position_market_event(lifecycle, provider, event)

            handler = _position_market_handler
            logger.info(
                "Canonical position market handler bound to EventBus subscription",
                extra={
                    "aitos_extra": {
                        "topic": topic,
                        "group": group,
                    }
                },
            )
        return await original_subscribe(
            self,
            topic,
            handler,
            group=group,
            start_id=start_id,
            max_in_flight=max_in_flight,
            recover_pending=recover_pending,
            live_only=live_only,
            concurrency_class=concurrency_class,
            single_active_group=single_active_group,
            serialize_handlers=serialize_handlers,
        )

    EventBus.subscribe = _canonical_subscribe  # type: ignore[method-assign]
    EventBus._aitos_canonical_position_subscription_installed = True  # type: ignore[attr-defined]
    logger.info("Canonical position market-event bridge installed")


install_trade_lifecycle_market_bridge()
