"""Bounded Binance producers for canonical auxiliary market-data channels."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from typing import Any

from aitos.exchange.managed_streams import ManagedStreamSet
from aitos.logging_setup import get_logger

from .binance_adapter import BinanceCanonicalMarketDataAdapter
from .contracts import MarketEvent, MarketEventType, MarketSource

TICKER_TIMEFRAME = "1s"
OPEN_INTEREST_POLL_SECONDS = 15.0
OPEN_INTEREST_FETCH_TIMEOUT_SECONDS = 5.0
OPEN_INTEREST_RETRY_DELAY_SECONDS = 0.5
INSTRUMENT_POLL_SECONDS = 300.0
TOP_SYMBOL_LIMIT = 50

logger = get_logger("aitos.market_data.binance_auxiliary")


def _dt(ms: float | str | None) -> datetime:
    if ms is None:
        return datetime.now(timezone.utc)
    return datetime.fromtimestamp(float(ms) / 1000.0, tz=timezone.utc)


def _event(
    event_type: MarketEventType,
    symbol: str,
    payload: dict[str, Any],
    event_time: datetime,
    stage_timestamps: dict[str, float] | None = None,
) -> MarketEvent:
    frame_timestamps: dict[str, float] = {}
    if event_type not in {MarketEventType.OPEN_INTEREST, MarketEventType.INSTRUMENT}:
        if stage_timestamps is not None:
            frame_timestamps = dict(stage_timestamps)
        else:
            try:
                from aitos.exchange.connect_raw_dynamic import current_ws_frame_timing

                frame_timestamps = current_ws_frame_timing()
            except Exception:
                frame_timestamps = {}
        if frame_timestamps:
            frame_timestamps.setdefault("event_normalized_monotonic", time.monotonic())
            frame_timestamps.setdefault(
                "event_normalized_epoch_ms", time.time() * 1000.0
            )

    return MarketEvent(
        event_type=event_type,
        exchange="binance",
        market="usd_m_futures",
        symbol=symbol,
        event_time=event_time,
        payload=payload,
        source=(
            MarketSource.WEBSOCKET
            if event_type
            not in {MarketEventType.OPEN_INTEREST, MarketEventType.INSTRUMENT}
            else MarketSource.REST
        ),
        correlation_id=f"binance:usd_m_futures:{symbol}:{event_type.value}:{event_time.timestamp()}",
        stage_timestamps=frame_timestamps,
    )


class _ManagedFundingEventStream:
    """Convert a dynamically managed mark-price socket into funding events."""

    def __init__(
        self, adapter: "BinanceAuxiliaryMarketDataAdapter", symbols: list[str]
    ) -> None:
        self._adapter = adapter

        def to_stream(symbol: str) -> str:
            return f"{symbol.lower()}@markPrice@1s"

        bounded = list(dict.fromkeys(s.upper() for s in symbols if s))[
            :TOP_SYMBOL_LIMIT
        ]
        self._stream = ManagedStreamSet(
            adapter.exchange,
            "funding",
            [to_stream(symbol) for symbol in bounded],
            to_stream=to_stream,
        )
        self._to_stream = to_stream
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def __aiter__(self) -> "_ManagedFundingEventStream":
        return self

    async def __anext__(self) -> MarketEvent:
        data, stream_name = await self._stream.__anext__()
        symbol = stream_name.split("@", 1)[0].upper()
        frame_timing = data.get("_aitos_ws_frame_timing", {})
        payload = {
            "symbol": symbol,
            "funding_rate": float(data.get("r", 0.0)),
            "mark_price": float(data.get("p", 0.0)),
            "index_price": float(data.get("i", 0.0)),
            "next_funding_time": data.get("T"),
            "event_time": data.get("E"),
        }
        return _event(
            MarketEventType.FUNDING,
            symbol,
            payload,
            _dt(data.get("E")),
            stage_timestamps=frame_timing,
        )

    async def update_symbols(self, symbols: list[str]) -> bool:
        if self._closed:
            return False
        bounded = (await self._adapter._valid_symbols(symbols))[:TOP_SYMBOL_LIMIT]
        return await self._stream.update_symbols(bounded)

    async def aclose(self) -> None:
        self._closed = True
        await self._stream.aclose()


class BinanceAuxiliaryMarketDataAdapter(BinanceCanonicalMarketDataAdapter):
    """Real producers for ticker/funding/liquidation and REST-polled OI/instruments."""

    async def stream_all_ticker_snapshots(
        self,
    ) -> AsyncIterator[list[dict[str, Any]]]:
        """Yield each raw all-market ticker frame as one batch.

        The universe context consumes every symbol, but only a small rotating
        allowlist is published to Redis. Keeping the frame batched avoids
        scheduling one coroutine per symbol on the live event loop.
        """
        async for data, _name in self.exchange._raw_stream(
            ["!ticker@arr"], emit_reconnect=True
        ):
            items = data if isinstance(data, list) else [data]
            batch = [item for item in items if isinstance(item, dict)]
            if batch:
                yield batch

    def ticker_event_from_snapshot(
        self, item: dict[str, Any]
    ) -> MarketEvent | None:
        """Convert one USD-M ticker snapshot only when durable fan-out needs it."""
        if not isinstance(item, dict):
            return None
        try:
            if int(item.get("st", 1)) != 1:
                return None
        except (TypeError, ValueError):
            return None
        symbol = str(item.get("s", "")).upper()
        if not symbol:
            return None
        try:
            event_time = _dt(item.get("E"))
        except (TypeError, ValueError, OverflowError):
            return None
        return _event(MarketEventType.TICKER, symbol, dict(item), event_time)

    async def stream_all_tickers(self) -> AsyncIterator[MarketEvent]:
        """Compatibility stream that expands batched all-market snapshots."""
        async for items in self.stream_all_ticker_snapshots():
            for item in items:
                event = self.ticker_event_from_snapshot(item)
                if event is not None:
                    yield event

    async def stream_tickers(self, symbols: list[str]) -> AsyncIterator[MarketEvent]:
        bounded = (await self._valid_symbols(symbols))[:TOP_SYMBOL_LIMIT]
        if not bounded:
            return
        streams = [f"{s.lower()}@ticker" for s in bounded]
        async for data, stream_name in self.exchange._raw_stream(
            streams, emit_reconnect=True
        ):
            symbol = stream_name.split("@", 1)[0].upper()
            yield _event(MarketEventType.TICKER, symbol, dict(data), _dt(data.get("E")))

    def stream_funding_managed(self, symbols: list[str]) -> _ManagedFundingEventStream:
        """Create a mark-price feed with incremental symbol SUBSCRIBE updates."""
        return _ManagedFundingEventStream(self, symbols)

    async def stream_funding(self, symbols: list[str]) -> AsyncIterator[MarketEvent]:
        bounded = (await self._valid_symbols(symbols))[:TOP_SYMBOL_LIMIT]
        if not bounded:
            return
        streams = [f"{s.lower()}@markPrice@1s" for s in bounded]
        async for data, stream_name in self.exchange._raw_stream(
            streams, emit_reconnect=True
        ):
            symbol = stream_name.split("@", 1)[0].upper()
            payload = {
                "symbol": symbol,
                "funding_rate": float(data.get("r", 0.0)),
                "mark_price": float(data.get("p", 0.0)),
                "index_price": float(data.get("i", 0.0)),
                "next_funding_time": data.get("T"),
                "event_time": data.get("E"),
            }
            yield _event(MarketEventType.FUNDING, symbol, payload, _dt(data.get("E")))

    async def stream_liquidations(
        self, symbols: list[str] | None = None
    ) -> AsyncIterator[MarketEvent]:
        allowed = {s.upper() for s in (symbols or [])}
        async for data, _ in self.exchange._raw_stream(
            ["!forceOrder@arr"], emit_reconnect=True
        ):
            orders = data if isinstance(data, list) else [data]
            for item in orders:
                order = item.get("o", item)
                symbol = str(order.get("s", "")).upper()
                if allowed and symbol not in allowed:
                    continue
                event_time = _dt(item.get("E", order.get("T")))
                payload = {
                    "symbol": symbol,
                    "side": order.get("S"),
                    "order_type": order.get("o"),
                    "time_in_force": order.get("f"),
                    "quantity": float(order.get("q", 0.0)),
                    "price": float(order.get("p", 0.0)),
                    "average_price": float(order.get("ap", 0.0)),
                    "status": order.get("X"),
                    "event_time": order.get("T"),
                }
                yield _event(MarketEventType.LIQUIDATION, symbol, payload, event_time)

    async def _fetch_oi_with_timeout(
        self, symbol: str
    ) -> tuple[str, MarketEvent | None]:
        """Fetch a single symbol's OI with a timeout so one slow symbol
        doesn't stall the entire poll cycle for every other symbol.

        One bounded retry absorbs transient throttling: this poll fires
        ~50 concurrent REST calls every 15s and a small fraction time out
        under burst rate limits; retrying once after a short delay recovers
        most misses without meaningfully delaying the cycle.
        """
        for attempt in (1, 2):
            try:
                oi = await asyncio.wait_for(
                    self.exchange.fetch_open_interest(symbol),
                    timeout=OPEN_INTEREST_FETCH_TIMEOUT_SECONDS,
                )
                return symbol, _event(
                    MarketEventType.OPEN_INTEREST,
                    oi.symbol,
                    {
                        "symbol": oi.symbol,
                        "open_interest": oi.open_interest,
                        "timestamp": oi.timestamp.isoformat(),
                    },
                    oi.timestamp,
                )
            except asyncio.TimeoutError:
                if attempt == 1:
                    await asyncio.sleep(OPEN_INTEREST_RETRY_DELAY_SECONDS)
                    continue
                logger.warning(
                    "open_interest fetch timed out",
                    extra={"aitos_extra": {"symbol": symbol}},
                )
                return symbol, None
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug(
                    "open_interest fetch failed",
                    extra={"aitos_extra": {"symbol": symbol}},
                )
                return symbol, None
        return symbol, None

    async def stream_open_interest(
        self, symbols: list[str]
    ) -> AsyncIterator[MarketEvent]:
        bounded = (await self._valid_symbols(symbols))[:TOP_SYMBOL_LIMIT]
        if not bounded:
            return
        while True:
            # Fetch all symbols concurrently with per-symbol timeouts so a
            # single slow/unresponsive REST call doesn't stall the entire
            # poll cycle for every other symbol (BTCUSDT was seeing 15s
            # receive gaps because the sequential loop blocked on other
            # symbols first).
            results = await asyncio.gather(
                *(self._fetch_oi_with_timeout(s) for s in bounded),
                return_exceptions=True,
            )
            for result in results:
                if isinstance(result, BaseException):
                    continue
                _symbol, event = result
                if event is not None:
                    yield event
            await asyncio.sleep(OPEN_INTEREST_POLL_SECONDS)

    async def stream_open_interest_dynamic(
        self, symbol_provider: Callable[[], list[str]]
    ) -> AsyncIterator[MarketEvent]:
        """Poll the latest symbol set without restarting the producer task."""
        while True:
            bounded = (await self._valid_symbols(symbol_provider()))[:TOP_SYMBOL_LIMIT]
            results = await asyncio.gather(
                *(self._fetch_oi_with_timeout(s) for s in bounded),
                return_exceptions=True,
            )
            for result in results:
                if isinstance(result, BaseException):
                    continue
                _symbol, event = result
                if event is not None:
                    yield event
            await asyncio.sleep(OPEN_INTEREST_POLL_SECONDS)

    async def stream_instruments(
        self, symbols: list[str]
    ) -> AsyncIterator[MarketEvent]:
        requested = await self._valid_symbols(symbols)
        while True:
            try:
                filters = await self.exchange.fetch_exchange_info(requested or None)
                now = datetime.now(timezone.utc)
                for symbol, value in filters.items():
                    payload = {
                        "symbol": symbol,
                        "tick_size": value.tick_size,
                        "step_size": value.step_size,
                        "min_notional": value.min_notional,
                        "quantity_precision": value.quantity_precision,
                        "price_precision": value.price_precision,
                    }
                    yield _event(MarketEventType.INSTRUMENT, symbol, payload, now)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            await asyncio.sleep(INSTRUMENT_POLL_SECONDS)

    async def stream_instruments_dynamic(
        self, symbol_provider: Callable[[], list[str]]
    ) -> AsyncIterator[MarketEvent]:
        """Refresh instrument metadata for the current symbol set in place."""
        while True:
            try:
                requested = await self._valid_symbols(symbol_provider())
                filters = await self.exchange.fetch_exchange_info(requested or None)
                now = datetime.now(timezone.utc)
                for symbol, value in filters.items():
                    payload = {
                        "symbol": symbol,
                        "tick_size": value.tick_size,
                        "step_size": value.step_size,
                        "min_notional": value.min_notional,
                        "quantity_precision": value.quantity_precision,
                        "price_precision": value.price_precision,
                    }
                    yield _event(MarketEventType.INSTRUMENT, symbol, payload, now)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("dynamic instrument metadata poll failed")
            await asyncio.sleep(INSTRUMENT_POLL_SECONDS)
