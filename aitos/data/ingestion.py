"""Compatibility facade for the canonical market-data runtime."""

from __future__ import annotations

import asyncio
import os
from typing import Any

from aitos.config.settings import get_settings
from aitos.intelligence.historical_market_intelligence import HistoricalEvidenceStore
from aitos.intelligence.scanner_cpu import get_scanner_cpu_executor
from aitos.intelligence.universe_market_context import UniverseMarketContext
from aitos.logging_setup import get_logger
from aitos.market_data.auxiliary_runtime import BinanceAuxiliaryMarketDataRuntime
from aitos.market_data.binance_adapter import BinanceCanonicalMarketDataAdapter
from aitos.market_data.binance_auxiliary import BinanceAuxiliaryMarketDataAdapter
from aitos.market_data.bus import MarketDataBus
from aitos.market_data.contracts import MarketEventType
from aitos.market_data.deep_orderbook import DeepOrderBookStore
from aitos.market_data.deep_orderbook_collector import DeepOrderBookCollector
from aitos.market_data.gateway import MarketDataGateway
from aitos.market_data.persistence_sink import CanonicalMarketDataPersistenceSink
from aitos.market_data.runtime import CanonicalMarketDataRuntime

from .ingestion_legacy import DataIngestionService as _LegacyDataIngestionService
from .ingestion_legacy import (
    kline_topic,
    liquidity_topic,
    live_state_topic,
    orderbook_topic,
    orderflow_topic,
    trade_topic,
)

logger = get_logger("aitos.data.ingestion")
DEEP_HISTORICAL_SYMBOLS = ("BTCUSDT", "LTCUSDT")
DEEP_ORDERBOOK_LEVELS = 100
LIVE_ORDERBOOK_LEVELS = 1000
LIVE_ORDERBOOK_FALLBACK_LEVELS = 100
LIVE_DEEP_ANCHOR = "BTCUSDT"
LIVE_DEEP_NON_BTC = 2
LIVE_TRADE_SYMBOLS = 50
LIVE_KLINE_SYMBOLS = 6
LIVE_KLINE_TIMEFRAME = "1m"
AUXILIARY_SYMBOLS = 50


def _configured_positive_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        logger.warning("Invalid %s=%r; using default %d", name, raw, default)
        return default
    return value if value > 0 else default


def _configured_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    logger.warning("Invalid %s=%r; using default %s", name, raw, default)
    return default


def _persistence_worker_configuration(cpu_worker_budget: int) -> tuple[int, int]:
    """Size async persistence fan-out and per-worker batch headroom."""
    budget = max(1, int(cpu_worker_budget))
    # Durable inbox/projection is network-I/O bound. Allow one extra I/O
    # worker on larger hosts, but keep each subscription within the public
    # Keep the durable subscription below the process-wide Redis consumer
    # concurrency budget while allowing enough in-flight work to amortize
    # durable batch writes on the six-vCPU staging profile.
    workers = min(4, budget + 1 if budget >= 3 else budget)
    return workers, min(48, max(16, workers * 16))


class DataIngestionService(_LegacyDataIngestionService):
    """Legacy-compatible facade backed by bounded canonical market-data runtimes."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._publish_all_ticker_symbols = bool(
            kwargs.pop("publish_all_ticker_symbols", False)
        )
        live_trade_handler = kwargs.get("live_trade_handler")
        live_orderbook_handler = kwargs.get("live_orderbook_handler")
        scanner = next(
            (
                getattr(handler, "__self__", None)
                for handler in (live_trade_handler, live_orderbook_handler)
                if getattr(getattr(handler, "__self__", None), "module_id", None)
                == "opportunity-scanner"
            ),
            None,
        )
        self._canonical_mode = scanner is not None
        if self._canonical_mode:
            kwargs["live_trade_handler"] = None
            kwargs["live_orderbook_handler"] = None
        elif live_trade_handler is None and live_orderbook_handler is None:

            async def _legacy_trade_sink(_trade) -> None:
                return None

            async def _legacy_book_sink(_book) -> None:
                return None

            kwargs["live_trade_handler"] = _legacy_trade_sink
            kwargs["live_orderbook_handler"] = _legacy_book_sink
        super().__init__(*args, **kwargs)
        self._canonical_runtime: CanonicalMarketDataRuntime | None = None
        self._auxiliary_runtime: BinanceAuxiliaryMarketDataRuntime | None = None
        self._deep_runtime: CanonicalMarketDataRuntime | None = None
        self._canonical_persistence: CanonicalMarketDataPersistenceSink | None = None
        self._deep_collector: DeepOrderBookCollector | None = None
        self._deep_history_enabled = _configured_bool(
            "AITOS_ENABLE_DEEP_HISTORY", False
        )
        self._ranking_hook_installed = False
        self._scanner = scanner
        self._universe_market_context: UniverseMarketContext | None = None
        self._universe_context_started = False
        self._historical_evidence_store: HistoricalEvidenceStore | None = None
        self._staged_scanner_install_task: asyncio.Task | None = None
        self._live_trade_symbols: list[str] = []
        self._live_kline_symbols: list[str] = []
        if self._canonical_mode:
            market_type = str(getattr(self._exchange, "market_type", "usd_m_futures"))
            market_bus = MarketDataBus(self._event_bus)
            if self._scanner is not None:
                live_cache = getattr(self._scanner, "_live_cache", None)
                if live_cache is not None:

                    async def dispatch_to_scanner(event) -> None:
                        if event.event_type == MarketEventType.TRADE:
                            await live_cache._on_trade_event(event)
                        elif event.event_type == MarketEventType.BOOK_SNAPSHOT:
                            await live_cache._on_book_event(event)

                    market_bus.set_local_dispatcher(dispatch_to_scanner)
            gateway = MarketDataGateway(
                venue="binance", market_type=market_type, publisher=market_bus.publish
            )
            normalized_symbols = {s.upper() for s in self._symbols}
            initial_orderbooks = (
                [LIVE_DEEP_ANCHOR]
                if LIVE_DEEP_ANCHOR in normalized_symbols
                else self._symbols[:1]
            )
            initial_trades = (
                [LIVE_DEEP_ANCHOR]
                if LIVE_DEEP_ANCHOR in normalized_symbols
                else self._symbols[:1]
            )
            self._live_trade_symbols = list(initial_trades)
            live_orderbook_levels = _configured_positive_int(
                "AITOS_LIVE_ORDERBOOK_LEVELS", LIVE_ORDERBOOK_LEVELS
            )
            live_orderbook_fallback = _configured_positive_int(
                "AITOS_LIVE_ORDERBOOK_FALLBACK_LEVELS", LIVE_ORDERBOOK_FALLBACK_LEVELS
            )
            self._canonical_runtime = CanonicalMarketDataRuntime(
                adapter=BinanceCanonicalMarketDataAdapter(
                    self._exchange, market_type=market_type
                ),
                market_bus=market_bus,
                gateway=gateway,
                symbols=initial_trades,
                orderbook_symbols=initial_orderbooks,
                orderbook_levels=live_orderbook_levels,
                orderbook_fallback_levels=live_orderbook_fallback,
                kline_symbols=[],
                enable_klines=True,
            )
            auxiliary_bus = MarketDataBus(self._event_bus)
            auxiliary_gateway = MarketDataGateway(
                venue="binance",
                market_type=market_type,
                publisher=auxiliary_bus.publish,
            )
            self._auxiliary_runtime = BinanceAuxiliaryMarketDataRuntime(
                adapter=BinanceAuxiliaryMarketDataAdapter(
                    self._exchange, market_type=market_type
                ),
                gateway=auxiliary_gateway,
                symbols=initial_trades,
            )
            historical_orderbook_levels = (
                get_settings().tuning.storage.historical_orderbook_levels
            )
            persistence_workers, persistence_max_in_flight = (
                _persistence_worker_configuration(
                    get_settings().tuning.hardware.cpu_worker_budget
                )
            )
            self._canonical_persistence = CanonicalMarketDataPersistenceSink(
                self._event_bus,
                self._repository,
                historical_book_symbols=DEEP_HISTORICAL_SYMBOLS,
                book_interval_seconds=1.0,
                historical_orderbook_levels=historical_orderbook_levels,
                historical_trade_symbols=DEEP_HISTORICAL_SYMBOLS,
                # Persistence is async I/O; use the available worker budget to
                # overlap durable inbox and projection writes. Bound in-flight
                # deliveries proportionally so each worker can still form batches.
                workers=persistence_workers,
                consumer_max_in_flight=persistence_max_in_flight,
            )
            if self._deep_history_enabled:
                deep_adapter = BinanceCanonicalMarketDataAdapter(
                    self._exchange, market_type=market_type
                )
                deep_bus = MarketDataBus(self._event_bus)
                deep_gateway = MarketDataGateway(
                    venue="binance", market_type=market_type, publisher=deep_bus.publish
                )
                self._deep_runtime = CanonicalMarketDataRuntime(
                    adapter=deep_adapter,
                    market_bus=deep_bus,
                    gateway=deep_gateway,
                    symbols=[],
                    orderbook_symbols=list(DEEP_HISTORICAL_SYMBOLS),
                    orderbook_levels=historical_orderbook_levels,
                    enable_trades=False,
                    enable_orderbooks=True,
                )
                if self._repository is not None:
                    self._deep_collector = DeepOrderBookCollector(
                        deep_adapter,
                        DeepOrderBookStore(self._repository),
                        symbols=DEEP_HISTORICAL_SYMBOLS,
                    )
            self._install_ranking_hook(scanner)

    @property
    def market_data_bus(self) -> MarketDataBus | None:
        """Return the canonical bus for explicitly opted-in shadow consumers.

        The bus is unavailable in legacy ingestion mode. Exposing this narrow
        read-only handle avoids reaching into the runtime's private fields.
        """
        runtime = self._canonical_runtime
        return runtime.market_bus if runtime is not None else None

    def _install_ranking_hook(self, scanner: Any) -> None:
        if scanner is None or self._ranking_hook_installed:
            return
        from aitos.intelligence.staged_scanner import install_staged_scan

        ingestion = self
        scanner._aitos_universe_market_context = self._universe_market_context
        scanner._aitos_historical_redis = getattr(self._event_bus, "_redis", None)

        async def on_stage(symbols: list[str], stage: str) -> None:
            if stage == "TOP_50":
                active_symbols = list(dict.fromkeys(s.upper() for s in symbols if s))
                scanner._symbols = active_symbols[: scanner._tuning.scanner.universe_limit]
                scanner._symbol_set = {symbol.upper() for symbol in scanner._symbols}
                live_cache = getattr(scanner, "_live_cache", None)
                if live_cache is not None:
                    live_cache.update_symbols(scanner._symbols)
                await ingestion.update_live_trade_symbols(scanner._symbols)
                if ingestion._auxiliary_runtime is not None:
                    await ingestion._auxiliary_runtime.update_symbols(scanner._symbols)
            elif stage == "TOP_5":
                await ingestion.update_live_kline_symbols(symbols)
            elif stage == "TOP_2":
                await ingestion.update_live_deep_orderbooks(symbols)
            logger.info(
                "scanner market-data stage reached",
                extra={
                    "aitos_extra": {
                        "stage": stage,
                        "symbol_count": len(symbols),
                        "symbols": list(symbols),
                    }
                },
            )

        self._staged_scanner_install_task = asyncio.create_task(
            install_staged_scan(scanner, on_stage), name="aitos-install-staged-scanner"
        )
        self._ranking_hook_installed = True

    async def update_live_trade_symbols(
        self, symbols: list[str] | tuple[str, ...]
    ) -> bool:
        candidates = [s.upper() for s in symbols if s]
        if LIVE_DEEP_ANCHOR in {s.upper() for s in self._symbols}:
            candidates = [LIVE_DEEP_ANCHOR, *candidates]
        normalized = list(dict.fromkeys(candidates))[:LIVE_TRADE_SYMBOLS]
        if self._canonical_runtime is None or normalized == self._live_trade_symbols:
            return False
        previous = list(self._live_trade_symbols)
        # Delegate to the runtime's own trade-symbol update: when the
        # adapter supports managed streams this reconfigures the existing
        # websocket connection in place (no cancel, no reconnect, no
        # orderbook re-bootstrap, no freshness gap) instead of tearing down
        # and recreating the whole trade stream on every scan cycle.
        changed = await self._canonical_runtime.update_trade_symbols(normalized)
        if changed:
            self._live_trade_symbols = normalized
            logger.info(
                "live trade subscription reconfigured",
                extra={
                    "aitos_extra": {
                        "previous_symbols": previous,
                        "trade_symbols": normalized,
                    }
                },
            )
        return changed

    async def update_live_kline_symbols(
        self, symbols: list[str] | tuple[str, ...]
    ) -> bool:
        candidates = [s.upper() for s in symbols if s]
        if LIVE_DEEP_ANCHOR in {s.upper() for s in self._symbols}:
            candidates = [LIVE_DEEP_ANCHOR, *candidates]
        normalized = list(dict.fromkeys(candidates))[:LIVE_KLINE_SYMBOLS]
        if self._canonical_runtime is None:
            return False
        changed = await self._canonical_runtime.update_kline_symbols(normalized)
        if changed:
            self._live_kline_symbols = normalized
        return changed

    async def update_live_deep_orderbooks(
        self, ranked_non_btc_symbols: list[str] | tuple[str, ...]
    ) -> bool:
        candidates = [
            s.upper()
            for s in ranked_non_btc_symbols
            if s and s.upper() != LIVE_DEEP_ANCHOR
        ][:LIVE_DEEP_NON_BTC]
        symbols = list(dict.fromkeys([LIVE_DEEP_ANCHOR, *candidates]))
        if LIVE_DEEP_ANCHOR not in {s.upper() for s in self._symbols}:
            symbols = candidates
        if self._canonical_runtime is None:
            return False
        return await self._canonical_runtime.update_orderbook_symbols(symbols)

    async def initialize(self, config: dict[str, Any]) -> None:
        if self._initialized:
            return
        if self._canonical_mode:
            await self._exchange.connect()
            self._initialized = True
        else:
            await super().initialize(config)
        if self._canonical_runtime is not None:
            if self._universe_market_context is None:
                self._universe_market_context = UniverseMarketContext(
                    getattr(self._event_bus, "_redis", None),
                    executor=get_scanner_cpu_executor(),
                )
            # The universe context is hot state, not history: feed it
            # in-process from the all-market ticker frame instead of making
            # every ticker a Redis stream event with its own round-trip.
            await self._universe_market_context.start()
            if self._auxiliary_runtime is not None:
                self._auxiliary_runtime.set_ticker_snapshot_handler(
                    self._universe_market_context.on_ticker
                )
                self._auxiliary_runtime.set_ticker_snapshot_batch_handler(
                    self._universe_market_context.on_ticker_snapshot_batch
                )
                self._auxiliary_runtime.set_ticker_publish_symbols(
                    None
                    if self._publish_all_ticker_symbols
                    else DEEP_HISTORICAL_SYMBOLS
                )
            self._universe_context_started = True
            if self._scanner is not None:
                self._scanner._aitos_universe_market_context = (
                    self._universe_market_context
                )
                self._scanner._aitos_historical_redis = getattr(
                    self._event_bus, "_redis", None
                )
                self._scanner._aitos_historical_repository = self._repository
            client = getattr(self._repository, "_client", None)
            if client is not None:
                evidence_store = HistoricalEvidenceStore(client)
                try:
                    await evidence_store.ensure_schema()
                except Exception:
                    logger.exception("historical evidence store initialization failed")
                else:
                    self._historical_evidence_store = evidence_store
                    if self._scanner is not None:
                        self._scanner._aitos_historical_evidence_store = evidence_store
            if self._canonical_persistence is not None:
                await self._canonical_persistence.initialize()
            await self._canonical_runtime.start()
            if self._auxiliary_runtime is not None:
                await self._auxiliary_runtime.start()
            if self._deep_runtime is not None:
                await self._deep_runtime.start()
            if self._deep_collector is not None:
                await self._deep_collector.start()

    async def health_check(self):
        status = await super().health_check()
        if self._canonical_runtime is not None:
            canonical = self._canonical_runtime.gateway.snapshot()
            h = canonical["health"]
            status.details["canonical_market_data"] = canonical
            status.details["local_market_data_dispatch"] = (
                self._canonical_runtime.market_bus.local_dispatch_snapshot()
            )
            status.details["trade_stream_messages_received"] = h["received_events"]
            status.details["trade_events_received"] = h["accepted_events"]
            status.details["trade_stream_restarts"] = h["reconnect_count"]
            status.details["trade_stream_idle_timeouts"] = h["stream_idle_timeouts"]
            status.details["trade_parse_errors"] = h["decode_errors"]
            status.details["trade_stream_errors"] = h["reconnect_count"]
            status.details["trade_downstream_errors"] = h["publish_errors"]
            status.details["trade_stream_dropped"] = h["dropped_events"]
            status.details["trade_freshness_drops"] = h["freshness_drops"]
            status.details["last_trade_event_time"] = h.get("last_event_at")
            status.details["canonical_trade_health_source"] = (
                "market_data.gateway.health"
            )
            status.details["live_trade_symbols"] = list(self._live_trade_symbols)
            status.details["live_kline_symbols"] = list(self._live_kline_symbols)
            status.details["live_kline_timeframe"] = LIVE_KLINE_TIMEFRAME
            status.details["live_deep_orderbook_symbols"] = list(
                self._canonical_runtime.orderbook_symbols
            )
            status.details["live_orderbook_levels"] = (
                self._canonical_runtime.orderbook_levels
            )
            status.details["live_orderbook_fallback_levels"] = (
                self._canonical_runtime.orderbook_fallback_levels
            )
        if self._auxiliary_runtime is not None:
            status.details["auxiliary_market_data"] = self._auxiliary_runtime.snapshot()
        if self._universe_market_context is not None:
            status.details["universe_market_context"] = (
                self._universe_market_context.health_snapshot()
            )
        if self._scanner is not None:
            hmie = getattr(self._scanner, "_aitos_historical_intelligence", None)
            if hmie is not None:
                status.details["historical_intelligence"] = dict(hmie.metrics)
        status.details["deep_history_enabled"] = self._deep_history_enabled
        if self._deep_runtime is not None:
            status.details["deep_market_data"] = self._deep_runtime.gateway.snapshot()
        if self._deep_collector is not None:
            status.details["deep_orderbook_collector"] = self._deep_collector.snapshot()
        if self._canonical_persistence is not None:
            status.details["canonical_persistence"] = (
                self._canonical_persistence.snapshot()
            )
        return status

    async def shutdown(self, grace_period_seconds: float = 30.0) -> None:
        if self._staged_scanner_install_task is not None:
            self._staged_scanner_install_task.cancel()
            await asyncio.gather(
                self._staged_scanner_install_task, return_exceptions=True
            )
            self._staged_scanner_install_task = None
        # Stop producers before waiting for their downstream subscribers and
        # persistence consumers.  Otherwise a continuously-fed subscription
        # can keep shutdown busy while the market-data runtimes are still
        # publishing, leaving their worker tasks alive for the whole grace
        # period.
        if self._auxiliary_runtime is not None:
            await self._auxiliary_runtime.stop()
        if self._deep_runtime is not None:
            await self._deep_runtime.stop()
        if self._canonical_runtime is not None:
            await self._canonical_runtime.stop()
            await self._canonical_runtime.market_bus.shutdown_local_dispatcher(
                grace_period_seconds=min(1.0, max(0.0, grace_period_seconds))
            )
        if self._universe_market_context is not None and self._universe_context_started:
            await self._universe_market_context.stop()
            self._universe_context_started = False
        if self._deep_collector is not None:
            await self._deep_collector.stop()
        if self._canonical_persistence is not None:
            await self._canonical_persistence.shutdown()
        await super().shutdown(grace_period_seconds)


from .trade_recovery_guard import install_trade_recovery_guard
from .transport_telemetry import install_transport_telemetry

install_transport_telemetry(DataIngestionService)
install_trade_recovery_guard(DataIngestionService)

__all__ = [
    "DataIngestionService",
    "kline_topic",
    "liquidity_topic",
    "live_state_topic",
    "orderbook_topic",
    "orderflow_topic",
    "trade_topic",
]
