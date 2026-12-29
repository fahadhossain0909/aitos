"""Compatibility bridge from legacy exchange models to canonical events."""

from __future__ import annotations

import time
from datetime import datetime, timezone

from aitos.core.immutable import freeze_scalar_mapping_sequence
from aitos.exchange.orderbook import DepthUpdate
from aitos.models.market import Kline
from aitos.models.market import OrderBookSnapshot as LegacyBook
from aitos.models.market import TradeTick

from .contracts import MarketEvent, MarketEventType, MarketSource


def _received() -> datetime:
    return datetime.now(timezone.utc)


def _frame_stage_timestamps(
    supplied: dict[str, float] | None = None,
) -> dict[str, float]:
    """Preserve producer-task websocket timing after managed-queue handoff."""
    if supplied is not None:
        timing = dict(supplied)
    else:
        try:
            from aitos.exchange.connect_raw_dynamic import current_ws_frame_timing

            timing = current_ws_frame_timing()
        except Exception:
            timing = {}
    if timing:
        timing.setdefault("event_normalized_monotonic", time.monotonic())
        timing.setdefault("event_normalized_epoch_ms", time.time() * 1000.0)
    return timing


def trade_event(
    trade: TradeTick,
    *,
    market_type: str = "futures",
    source: MarketSource = MarketSource.WEBSOCKET,
    stage_timestamps: dict[str, float] | None = None,
) -> MarketEvent:
    received = _received()
    return MarketEvent(
        event_type=MarketEventType.TRADE,
        exchange="binance",
        market=market_type,
        symbol=trade.symbol,
        event_time=trade.timestamp,
        payload=trade.to_dict(),
        source=source,
        ingest_time=received,
        sequence=trade.trade_id,
        correlation_id=f"binance:{market_type}:{trade.symbol}:{trade.trade_id}",
        stage_timestamps=_frame_stage_timestamps(stage_timestamps),
    )


def book_snapshot_event(
    book: LegacyBook,
    *,
    market_type: str = "futures",
    source: MarketSource = MarketSource.WEBSOCKET,
    stage_timestamps: dict[str, float] | None = None,
) -> MarketEvent:
    received = _received()
    depth_event = book.depth_event
    if isinstance(depth_event, dict):
        reductions = depth_event.get("reductions")
        if type(reductions) is list and reductions:
            try:
                frozen_reductions = freeze_scalar_mapping_sequence(reductions)
            except TypeError:
                # Unknown reduction payloads retain the general deep-freeze path.
                pass
            else:
                depth_event = dict(depth_event)
                depth_event["reductions"] = frozen_reductions
    return MarketEvent(
        event_type=MarketEventType.BOOK_SNAPSHOT,
        exchange="binance",
        market=market_type,
        symbol=book.symbol,
        event_time=book.timestamp,
        payload={
            "bids": freeze_scalar_mapping_sequence(
                {"price": p, "quantity": q} for p, q in book.bids
            ),
            "asks": freeze_scalar_mapping_sequence(
                {"price": p, "quantity": q} for p, q in book.asks
            ),
            "last_update_id": book.last_update_id,
            **({"depth_event": depth_event} if depth_event is not None else {}),
        },
        source=source,
        ingest_time=received,
        sequence=book.last_update_id,
        correlation_id=f"binance:{market_type}:{book.symbol}:book:{book.last_update_id}",
        stage_timestamps=_frame_stage_timestamps(stage_timestamps),
    )


def book_delta_event(
    delta: DepthUpdate,
    *,
    symbol: str,
    market_type: str = "futures",
    source: MarketSource = MarketSource.WEBSOCKET,
    stage_timestamps: dict[str, float] | None = None,
) -> MarketEvent:
    """Convert a raw Binance depth update without losing exchange sequence data."""
    received = _received()
    event_time = datetime.fromtimestamp(delta.event_time_ms / 1000, tz=timezone.utc)
    return MarketEvent(
        event_type=MarketEventType.BOOK_DELTA,
        exchange="binance",
        market=market_type,
        symbol=symbol,
        event_time=event_time,
        payload={
            "first_update_id": delta.first_update_id,
            "final_update_id": delta.final_update_id,
            "previous_update_id": delta.previous_update_id,
            "bids": [{"price": p, "quantity": q} for p, q in delta.bids],
            "asks": [{"price": p, "quantity": q} for p, q in delta.asks],
        },
        source=source,
        ingest_time=received,
        sequence=delta.final_update_id,
        correlation_id=f"binance:{market_type}:{symbol}:depth:{delta.final_update_id}",
        stage_timestamps=_frame_stage_timestamps(stage_timestamps),
    )


def kline_event(
    kline: Kline,
    *,
    market_type: str = "futures",
    source: MarketSource = MarketSource.WEBSOCKET,
    stage_timestamps: dict[str, float] | None = None,
) -> MarketEvent:
    received = _received()
    return MarketEvent(
        event_type=MarketEventType.KLINE,
        exchange="binance",
        market=market_type,
        symbol=kline.symbol,
        event_time=kline.close_time,
        payload=kline.to_dict(),
        source=source,
        ingest_time=received,
        correlation_id=f"binance:{market_type}:{kline.symbol}:kline:{kline.timeframe}",
        stage_timestamps=_frame_stage_timestamps(stage_timestamps),
    )
