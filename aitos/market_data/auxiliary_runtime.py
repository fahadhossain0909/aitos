"""Runtime for non-trade/non-book canonical market-data producers."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

from aitos.logging_setup import get_logger

from .binance_auxiliary import BinanceAuxiliaryMarketDataAdapter
from .contracts import MarketSource
from .gateway import MarketDataGateway

logger = get_logger("aitos.market_data.auxiliary_runtime")


class BinanceAuxiliaryMarketDataRuntime:
    """Run bounded ticker/funding/OI plus global liquidation and instrument feeds."""

    def __init__(
        self,
        adapter: BinanceAuxiliaryMarketDataAdapter,
        gateway: MarketDataGateway,
        symbols: list[str],
    ) -> None:
        self.adapter = adapter
        self.gateway = gateway
        self.symbols = list(dict.fromkeys(s.upper() for s in symbols if s))[:50]
        self._tasks: list[asyncio.Task] = []
        self._drain_tasks: list[asyncio.Task] = []
        self._stopped = True
        self._lock = asyncio.Lock()
        self._funding_stream = None
        self._dynamic_open_interest = False
        self._dynamic_instrument = False
        # All-market tickers are state snapshots. When a snapshot handler is
        # attached it consumes every item in-process, and only symbols that
        # durable Redis consumers actually need are published to the gateway.
        self._ticker_snapshot_handler: Callable | None = None
        self._ticker_snapshot_batch_handler: Callable | None = None
        self._ticker_publish_anchor_symbols: set[str] = set()
        self._ticker_publish_symbols: set[str] | None = None
        self._ticker_snapshot_events = 0
        self._ticker_skipped_publish = 0
        self._ticker_handler_errors = 0

    def set_ticker_snapshot_handler(self, handler: Callable | None) -> None:
        """Deliver all-market tickers in-process instead of per-event Redis fan-out."""
        self._ticker_snapshot_handler = handler

    def set_ticker_snapshot_batch_handler(self, handler: Callable | None) -> None:
        """Consume one complete all-market ticker frame in a single callback."""
        self._ticker_snapshot_batch_handler = handler

    def set_ticker_publish_symbols(self, symbols) -> None:
        """Restrict Redis ticker publication to symbols durable consumers need.

        ``None`` preserves the historical publish-everything behaviour.
        """
        self._ticker_publish_anchor_symbols = (
            set() if symbols is None else {str(s).upper() for s in symbols}
        )
        self._ticker_publish_symbols = (
            None
            if symbols is None
            else self._ticker_publish_anchor_symbols | set(self.symbols)
        )

    async def start(self) -> None:
        if not self._stopped:
            return
        self._stopped = False
        self.gateway.begin_connect()
        self._drain_tasks = [
            asyncio.create_task(self._drain_loop(), name="market-data-auxiliary-drain")
        ]
        ticker_batches = getattr(self.adapter, "stream_all_ticker_snapshots", None)
        if callable(ticker_batches):
            self._start("ticker", lambda: ticker_batches())
        else:
            self._start("ticker", lambda: self.adapter.stream_all_tickers())
        managed_funding = getattr(self.adapter, "stream_funding_managed", None)
        if callable(managed_funding):

            def funding_factory():
                if self._funding_stream is None or self._funding_stream.closed:
                    self._funding_stream = managed_funding(self.symbols)
                return self._funding_stream

            self._funding_stream = managed_funding(self.symbols)
            self._start("funding", funding_factory)
        else:
            self._start("funding", lambda: self.adapter.stream_funding(self.symbols))
        dynamic_oi = getattr(self.adapter, "stream_open_interest_dynamic", None)
        self._dynamic_open_interest = callable(dynamic_oi)
        if self._dynamic_open_interest:
            self._start(
                "open_interest",
                lambda: dynamic_oi(lambda: self.symbols),
            )
        else:
            self._start(
                "open_interest", lambda: self.adapter.stream_open_interest(self.symbols)
            )
        self._start("liquidation", lambda: self.adapter.stream_liquidations())
        dynamic_instruments = getattr(self.adapter, "stream_instruments_dynamic", None)
        self._dynamic_instrument = callable(dynamic_instruments)
        if self._dynamic_instrument:
            self._start(
                "instrument",
                lambda: dynamic_instruments(lambda: self.symbols),
            )
        else:
            self._start(
                "instrument", lambda: self.adapter.stream_instruments(self.symbols)
            )
        logger.info(
            "Binance auxiliary market-data runtime started",
            extra={"aitos_extra": {"symbols": self.symbols}},
        )

    def _start(self, name: str, factory: Callable) -> None:
        self._tasks.append(
            asyncio.create_task(self._run(name, factory), name=f"market-data-{name}")
        )

    async def _drain_loop(self) -> None:
        while not self._stopped:
            try:
                await self.gateway.drain_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "auxiliary gateway drain failed",
                    extra={"aitos_extra": {"error": str(exc)}},
                )
                await asyncio.sleep(0.05)

    async def _run(self, name: str, factory: Callable) -> None:
        delay = 1.0
        while not self._stopped:
            stream = None
            try:
                stream = factory().__aiter__()
                while not self._stopped:
                    event = await stream.__anext__()
                    if name == "ticker" and isinstance(event, list):
                        self.gateway.mark_connected()
                        converter = getattr(
                            self.adapter, "ticker_event_from_snapshot", None
                        )
                        snapshot_handler_ok = False
                        if self._ticker_snapshot_batch_handler is not None:
                            try:
                                await self._ticker_snapshot_batch_handler(event)
                                snapshot_handler_ok = True
                            except Exception:
                                self._ticker_handler_errors += 1
                        elif self._ticker_snapshot_handler is not None:
                            try:
                                for item in event:
                                    ticker_event = (
                                        converter(item) if callable(converter) else None
                                    )
                                    if ticker_event is not None:
                                        await self._ticker_snapshot_handler(
                                            ticker_event
                                        )
                                        snapshot_handler_ok = True
                            except Exception:
                                self._ticker_handler_errors += 1
                        valid_tickers = 0
                        for item in event:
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
                            valid_tickers += 1
                            if (
                                self._ticker_publish_symbols is not None
                                and symbol not in self._ticker_publish_symbols
                            ):
                                self._ticker_skipped_publish += 1
                                continue
                            ticker_event = (
                                converter(item) if callable(converter) else None
                            )
                            if ticker_event is not None:
                                await self.gateway.accept_async(ticker_event)
                        if snapshot_handler_ok:
                            self._ticker_snapshot_events += valid_tickers
                        delay = 1.0
                        continue
                    if event.source == MarketSource.WEBSOCKET:
                        self.gateway.mark_connected()
                    if name == "ticker" and self._ticker_snapshot_handler is not None:
                        try:
                            await self._ticker_snapshot_handler(event)
                            self._ticker_snapshot_events += 1
                        except Exception:
                            # Snapshot state must never stop the producer; the
                            # next frame carries the full market state again.
                            self._ticker_handler_errors += 1
                        if (
                            self._ticker_publish_symbols is not None
                            and event.symbol.upper() not in self._ticker_publish_symbols
                        ):
                            self._ticker_skipped_publish += 1
                            continue
                    await self.gateway.accept_async(event)
                    delay = 1.0
            except StopAsyncIteration:
                pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._stopped:
                    self.gateway.mark_reconnecting()
                    logger.warning(
                        "auxiliary market-data producer failed",
                        extra={
                            "aitos_extra": {
                                "stream": name,
                                "error": str(exc),
                                "delay": delay,
                            }
                        },
                    )
            finally:
                if stream is not None and hasattr(stream, "aclose"):
                    await stream.aclose()
            if not self._stopped:
                await asyncio.sleep(delay)
                delay = min(delay * 2.0, 30.0)

    async def update_symbols(self, symbols: list[str] | tuple[str, ...]) -> bool:
        normalized = list(dict.fromkeys(s.upper() for s in symbols if s))[:50]
        async with self._lock:
            if normalized == self.symbols:
                return False
            self.symbols = normalized
            if self._ticker_publish_symbols is not None:
                self._ticker_publish_symbols = (
                    self._ticker_publish_anchor_symbols | set(normalized)
                )
            if self._stopped:
                return True
            names = set()
            if self._funding_stream is None:
                names.add("funding")
            if not self._dynamic_open_interest:
                names.add("open_interest")
            if not self._dynamic_instrument:
                names.add("instrument")
            tasks = [
                t
                for t in self._tasks
                if t.get_name().removeprefix("market-data-") in names
            ]
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self._tasks = [t for t in self._tasks if t not in tasks]
            if self._funding_stream is not None:
                if self._funding_stream.closed:
                    self._funding_stream = self.adapter.stream_funding_managed(
                        self.symbols
                    )
                else:
                    await self._funding_stream.update_symbols(self.symbols)
            if "funding" in names:
                self._start(
                    "funding", lambda: self.adapter.stream_funding(self.symbols)
                )
            if "open_interest" in names:
                self._start(
                    "open_interest",
                    lambda: self.adapter.stream_open_interest(self.symbols),
                )
            if "instrument" in names:
                self._start(
                    "instrument",
                    lambda: self.adapter.stream_instruments(self.symbols),
                )
            return True

    async def stop(self) -> None:
        self._stopped = True
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._funding_stream = None
        for task in self._drain_tasks:
            task.cancel()
        if self._drain_tasks:
            await asyncio.gather(*self._drain_tasks, return_exceptions=True)
        self._drain_tasks.clear()
        self.gateway.stop()

    def snapshot(self) -> dict[str, object]:
        return {
            "running": not self._stopped,
            "symbols": list(self.symbols),
            "active_producers": [t.get_name() for t in self._tasks if not t.done()],
            "ticker_routing": {
                "snapshot_handler": self._ticker_snapshot_handler is not None,
                "publish_symbols": (
                    sorted(self._ticker_publish_symbols)
                    if self._ticker_publish_symbols is not None
                    else None
                ),
                "snapshot_events": self._ticker_snapshot_events,
                "skipped_publish": self._ticker_skipped_publish,
                "handler_errors": self._ticker_handler_errors,
            },
            "gateway": self.gateway.snapshot(),
        }
