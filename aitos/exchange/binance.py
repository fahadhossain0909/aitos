"""Binance USDT-M Futures exchange adapter."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import os
import time
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlencode

import aiohttp

from aitos.core.json_codec import loads as json_loads
from aitos.exchange.base import ExchangeAdapter
from aitos.exchange.connect_raw_dynamic import connect_raw_dynamic
from aitos.exchange.managed_streams import ManagedOrderBookStream, ManagedStreamSet
from aitos.exchange.orderbook import LocalOrderBook, OrderBookSequenceError
from aitos.exchange.parsing import (
    parse_agg_trade_ws,
    parse_depth_diff_ws,
    parse_funding_rate_rest,
    parse_kline_rest,
    parse_kline_ws,
    parse_open_interest_rest,
    parse_order_book_rest,
    parse_trade_rest,
)
from aitos.exchange.rate_limiter import TokenBucketRateLimiter
from aitos.exchange.symbol_filters import SymbolFilters, parse_exchange_info
from aitos.logging_setup import get_logger
from aitos.market_data.endpoints import (
    BINANCE_USDM_WS_COMBINED,
    BINANCE_USDM_WS_MAX_LIFETIME_SECONDS,
    BINANCE_USDM_WS_PUBLIC_COMBINED,
    BINANCE_USDM_WS_PUBLIC_RAW,
    BINANCE_USDM_WS_RAW,
)
from aitos.models.market import (
    FundingRate,
    Kline,
    OpenInterest,
    OrderBookSnapshot,
    TradeTick,
)

logger = get_logger("aitos.exchange.binance")
REST_BASE_URL = os.getenv(
    "AITOS_BINANCE_FUTURES_REST_BASE_URL", "https://fapi.binance.com"
).rstrip("/")
WS_MARKET_BASE_URL = BINANCE_USDM_WS_COMBINED
WS_MARKET_RAW_BASE_URL = BINANCE_USDM_WS_RAW
WS_PUBLIC_BASE_URL = BINANCE_USDM_WS_PUBLIC_COMBINED
WS_PUBLIC_RAW_BASE_URL = BINANCE_USDM_WS_PUBLIC_RAW
DEFAULT_RATE_LIMIT_CAPACITY = 2000
DEFAULT_RATE_LIMIT_REFILL_PER_SECOND = 2000 / 60
MAX_BACKOFF_SECONDS = 60.0
INITIAL_BACKOFF_SECONDS = 1.0
RECONNECT_STABLE_SECONDS = 30.0
ORDERBOOK_BOOTSTRAP_QUEUE_SIZE = 5000
ORDERBOOK_BOOTSTRAP_READY_TIMEOUT_SECONDS = 30.0
WS_PING_INTERVAL_SECONDS = float(
    os.getenv("AITOS_BINANCE_WS_PING_INTERVAL_SECONDS", "20")
)
WS_PING_TIMEOUT_SECONDS = float(
    os.getenv("AITOS_BINANCE_WS_PING_TIMEOUT_SECONDS", "30")
)
WS_OPEN_TIMEOUT_SECONDS = float(
    os.getenv("AITOS_BINANCE_WS_OPEN_TIMEOUT_SECONDS", "10")
)
if WS_PING_INTERVAL_SECONDS <= 0 or WS_PING_TIMEOUT_SECONDS <= WS_PING_INTERVAL_SECONDS:
    raise ValueError(
        "Binance websocket ping timeout must be greater than a positive ping interval"
    )
BINANCE_MAX_STREAMS_PER_CONNECTION = 200


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class BinanceFuturesAdapter(ExchangeAdapter):
    def __init__(
        self,
        session_factory: Callable[[], aiohttp.ClientSession] = aiohttp.ClientSession,
        ws_connector: Callable[..., Any] | None = None,
        rate_limiter: TokenBucketRateLimiter | None = None,
        api_key: str | None = None,
        api_secret: str | None = None,
        environment: str | None = None,
    ) -> None:
        self._session_factory = session_factory
        configured_environment = (
            environment
            if environment is not None
            else os.getenv("AITOS_BINANCE_FUTURES_ENVIRONMENT")
        )
        if configured_environment is None:
            # Preserve the repository's existing paper/staging convention.
            # The explicit AITOS variable always takes precedence.
            legacy_testnet = os.getenv("BINANCE_TESTNET")
            if legacy_testnet is None:
                configured_environment = "mainnet"
            elif legacy_testnet.strip().lower() in {"1", "true", "yes", "on"}:
                configured_environment = "testnet"
            elif legacy_testnet.strip().lower() in {"0", "false", "no", "off"}:
                configured_environment = "mainnet"
            else:
                raise ValueError("BINANCE_TESTNET must be a boolean value")
        selected_environment = configured_environment.strip().lower()
        if selected_environment not in {"mainnet", "testnet"}:
            raise ValueError(
                "AITOS_BINANCE_FUTURES_ENVIRONMENT must be 'mainnet' or 'testnet'"
            )
        self.environment = selected_environment
        if self.environment == "testnet":
            self._rest_base_url = os.getenv(
                "AITOS_BINANCE_FUTURES_TESTNET_REST_BASE_URL",
                "https://demo-fapi.binance.com",
            ).rstrip("/")
            testnet_ws_base = os.getenv(
                "AITOS_BINANCE_FUTURES_TESTNET_WS_BASE_URL",
                "wss://demo-fstream.binance.com",
            ).rstrip("/")
            self._ws_market_base_url = os.getenv(
                "AITOS_BINANCE_FUTURES_TESTNET_WS_COMBINED_URL",
                f"{testnet_ws_base}/market/stream",
            ).rstrip("/")
            self._ws_market_raw_base_url = os.getenv(
                "AITOS_BINANCE_FUTURES_TESTNET_WS_RAW_URL",
                f"{testnet_ws_base}/market/ws",
            ).rstrip("/")
            self._ws_public_base_url = os.getenv(
                "AITOS_BINANCE_FUTURES_TESTNET_WS_PUBLIC_COMBINED_URL",
                f"{testnet_ws_base}/public/stream",
            ).rstrip("/")
            self._ws_public_raw_base_url = os.getenv(
                "AITOS_BINANCE_FUTURES_TESTNET_WS_PUBLIC_RAW_URL",
                f"{testnet_ws_base}/public/ws",
            ).rstrip("/")
            # Testnet credentials are intentionally isolated: never fall back
            # to mainnet environment variables when testnet is selected.
            self._api_key = (
                api_key
                if api_key is not None
                else os.getenv("BINANCE_FUTURES_TESTNET_API_KEY")
            )
            self._api_secret = (
                api_secret
                if api_secret is not None
                else os.getenv("BINANCE_FUTURES_TESTNET_API_SECRET")
            )
        else:
            self._rest_base_url = REST_BASE_URL
            self._ws_market_base_url = WS_MARKET_BASE_URL
            self._ws_market_raw_base_url = WS_MARKET_RAW_BASE_URL
            self._ws_public_base_url = WS_PUBLIC_BASE_URL
            self._ws_public_raw_base_url = WS_PUBLIC_RAW_BASE_URL
            self._api_key = (
                api_key if api_key is not None else os.getenv("BINANCE_API_KEY")
            )
            self._api_secret = (
                api_secret
                if api_secret is not None
                else os.getenv("BINANCE_API_SECRET")
            )
        self._session: aiohttp.ClientSession | None = None
        self._ws_transport: dict[str, Any] = {
            "state": "idle",
            "current_url": None,
            "streams": [],
            "connect_attempts": 0,
            "successful_handshakes": 0,
            "frames_received": 0,
            "market_events_received": 0,
            "close_count": 0,
            "connection_failure_count": 0,
            "intentional_close_count": 0,
            "normal_close_count": 0,
            "abnormal_close_count": 0,
            "lifecycle_rotation_count": 0,
            "recv_timeout_count": 0,
            "ping_timeout_count": 0,
            "last_disconnect_class": None,
            "last_close_stream": None,
            "last_connection_uptime_seconds": None,
            "managed_queues": {},
            "managed_connections": {},
            "ping_interval_seconds": WS_PING_INTERVAL_SECONDS,
            "ping_timeout_seconds": WS_PING_TIMEOUT_SECONDS,
            "last_ping_rtt_ms": None,
            "max_ping_rtt_ms": 0.0,
            "subscription_mode": "combined_url",
            "last_connect_started_at": None,
            "last_handshake_at": None,
            "last_first_frame_at": None,
            "last_market_event_at": None,
            "last_close_at": None,
            "last_close_code": None,
            "last_close_reason": None,
            "last_error_type": None,
            "last_error": None,
        }
        if ws_connector is None:
            import websockets

            ws_connector = lambda url: websockets.connect(
                url,
                ping_interval=WS_PING_INTERVAL_SECONDS,
                ping_timeout=WS_PING_TIMEOUT_SECONDS,
                open_timeout=WS_OPEN_TIMEOUT_SECONDS,
            )
        self._ws_connector = ws_connector
        self._rate_limiter = rate_limiter or TokenBucketRateLimiter(
            capacity=DEFAULT_RATE_LIMIT_CAPACITY,
            refill_per_second=DEFAULT_RATE_LIMIT_REFILL_PER_SECOND,
        )

    def websocket_transport_snapshot(self) -> dict[str, Any]:
        """Return a copy of transport-stage telemetry safe for health reports."""
        snapshot = dict(self._ws_transport)
        snapshot["streams"] = list(self._ws_transport.get("streams", []))
        queues = self._ws_transport.get("managed_queues", {})
        snapshot["managed_queues"] = (
            {key: dict(value) for key, value in queues.items()}
            if isinstance(queues, dict)
            else {}
        )
        connections = self._ws_transport.get("managed_connections", {})
        snapshot["managed_connections"] = (
            {key: dict(value) for key, value in connections.items()}
            if isinstance(connections, dict)
            else {}
        )
        snapshot["e2e_receive"] = dict(getattr(self, "_e2e_ws_stats", {}))
        snapshot["e2e_recent"] = list(getattr(self, "_e2e_ws_recent", ()))
        source_samples = sorted(getattr(self, "_e2e_source_age_samples_ms", ()))
        wait_samples = sorted(getattr(self, "_e2e_receive_wait_samples_ms", ()))

        def percentile(samples: list[float], fraction: float) -> float | None:
            if not samples:
                return None
            index = min(
                len(samples) - 1,
                max(0, int(len(samples) * fraction + 0.999999) - 1),
            )
            return round(samples[index], 3)

        snapshot["e2e_receive_percentiles"] = {
            "source_age_ms": {
                "count": len(source_samples),
                "p50": percentile(source_samples, 0.50),
                "p95": percentile(source_samples, 0.95),
                "p99": percentile(source_samples, 0.99),
                "max": round(source_samples[-1], 3) if source_samples else None,
            },
            "receive_wait_ms": {
                "count": len(wait_samples),
                "p50": percentile(wait_samples, 0.50),
                "p95": percentile(wait_samples, 0.95),
                "p99": percentile(wait_samples, 0.99),
                "max": round(wait_samples[-1], 3) if wait_samples else None,
            },
        }
        return snapshot

    async def connect(self) -> None:
        if self._session is None or self._session.closed:
            self._session = self._session_factory()

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()

    async def fetch_klines(
        self, symbol: str, timeframe: str, limit: int = 500
    ) -> list[Kline]:
        weight = 5 if limit <= 100 else (10 if limit <= 500 else 25)
        raw = await self._get(
            "/fapi/v1/klines",
            {"symbol": symbol, "interval": timeframe, "limit": limit},
            weight,
        )
        # REST klines include the in-progress candle; the adapter contract
        # promises closed candles only, so remove it at the source boundary.
        return [
            candle
            for row in raw
            if (
                candle := parse_kline_rest(row, symbol=symbol, timeframe=timeframe)
            ).is_closed
        ]

    async def fetch_order_book(self, symbol: str, limit: int = 50) -> OrderBookSnapshot:
        weight = 2 if limit <= 50 else (5 if limit <= 100 else 10)
        return parse_order_book_rest(
            await self._get(
                "/fapi/v1/depth", {"symbol": symbol, "limit": limit}, weight
            ),
            symbol=symbol,
        )

    async def fetch_recent_trades(
        self, symbol: str, limit: int = 500
    ) -> list[TradeTick]:
        raw = await self._get("/fapi/v1/trades", {"symbol": symbol, "limit": limit}, 5)
        return [parse_trade_rest(row, symbol=symbol) for row in raw]

    async def fetch_funding_rate(self, symbol: str) -> FundingRate:
        return parse_funding_rate_rest(
            await self._get("/fapi/v1/premiumIndex", {"symbol": symbol}, 1)
        )

    async def fetch_open_interest(self, symbol: str) -> OpenInterest:
        return parse_open_interest_rest(
            await self._get("/fapi/v1/openInterest", {"symbol": symbol}, 1)
        )

    async def fetch_income_history(
        self,
        *,
        start_time_ms: int,
        end_time_ms: int | None = None,
        income_type: str | None = None,
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        """Fetch signed USDⓈ-M account-income rows for fee/funding reconciliation.

        Credentials are read from constructor injection or BINANCE_API_KEY /
        BINANCE_API_SECRET. The method is read-only and never places orders.
        Pagination advances by exchange timestamp and rejects non-progressing
        pages to avoid silently skipping or looping over exchange history.
        """
        if not self._api_key or not self._api_secret:
            raise RuntimeError(
                "Binance account-income history requires API credentials"
            )
        if start_time_ms < 0 or (
            end_time_ms is not None and end_time_ms < start_time_ms
        ):
            raise ValueError("invalid income-history time range")
        if not 1 <= limit <= 1000:
            raise ValueError("income-history limit must be between 1 and 1000")

        rows: list[dict[str, Any]] = []
        requested_end = (
            int(end_time_ms)
            if end_time_ms is not None
            else int(datetime.now(timezone.utc).timestamp() * 1000)
        )
        # Binance income history limits each query window to seven days.
        window_start = int(start_time_ms)
        while window_start <= requested_end:
            window_end = min(requested_end, window_start + 7 * 24 * 60 * 60 * 1000 - 1)
            cursor = window_start
            while cursor <= window_end:
                params: dict[str, Any] = {
                    "startTime": cursor,
                    "endTime": window_end,
                    "limit": limit,
                    "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
                    "recvWindow": 5000,
                }
                if income_type:
                    params["incomeType"] = income_type
                query = urlencode(params)
                signature = hmac.new(
                    self._api_secret.encode("utf-8"),
                    query.encode("utf-8"),
                    hashlib.sha256,
                ).hexdigest()
                await self._rate_limiter.acquire(30)
                await self.connect()
                assert self._session is not None
                async with self._session.get(
                    f"{self._rest_base_url}/fapi/v1/income?{query}&signature={signature}",
                    headers={"X-MBX-APIKEY": self._api_key},
                ) as response:
                    response.raise_for_status()
                    page = await response.json()
                if not isinstance(page, list):
                    raise RuntimeError(
                        "Binance income endpoint returned a non-list payload"
                    )
                rows.extend(page)
                if len(page) < limit:
                    break
                timestamps = [int(item.get("time", -1)) for item in page]
                next_cursor = max(timestamps, default=-1) + 1
                if next_cursor <= cursor:
                    raise RuntimeError(
                        "Binance income pagination made no forward progress"
                    )
                cursor = next_cursor
            window_start = window_end + 1
        unique: dict[str, dict[str, Any]] = {}
        for row in rows:
            transaction_id = str(row.get("tranId", "")).strip()
            if transaction_id:
                unique[transaction_id] = row
        return sorted(
            unique.values(),
            key=lambda item: (int(item.get("time", 0)), str(item.get("tranId", ""))),
        )

    async def fetch_24h_tickers(self) -> list[dict[str, Any]]:
        """Fetch USDⓈ-M 24h ticker statistics for liquidity-aware universe ranking."""
        return await self._get("/fapi/v1/ticker/24hr", {}, 40)

    async def fetch_exchange_info(
        self, symbols: list[str] | None = None
    ) -> dict[str, SymbolFilters]:
        all_filters = parse_exchange_info(
            await self._get("/fapi/v1/exchangeInfo", {}, 1)
        )
        return (
            all_filters
            if symbols is None
            else {s: all_filters[s] for s in symbols if s in all_filters}
        )

    async def stream_klines(
        self, symbols: list[str], timeframe: str
    ) -> AsyncIterator[Kline]:
        streams = [f"{s.lower()}@kline_{timeframe}" for s in dict.fromkeys(symbols)]
        async for data, _ in self._raw_stream(streams, emit_reconnect=True):
            yield parse_kline_ws(data)

    async def stream_trades(self, symbols: list[str]) -> AsyncIterator[TradeTick]:
        normalized = list(dict.fromkeys(s.upper() for s in symbols))
        if not normalized:
            return
        streams = [f"{s.lower()}@aggTrade" for s in normalized]
        async for data, _ in self._raw_stream(streams, emit_reconnect=True):
            yield parse_agg_trade_ws(data)

    async def stream_order_book(
        self, symbols: list[str], levels: int = 20
    ) -> AsyncIterator[OrderBookSnapshot]:
        if not symbols:
            return
        streams = [f"{s.lower()}@depth@100ms" for s in dict.fromkeys(symbols)]
        symbol_by_stream = {f"{s.lower()}@depth@100ms": s for s in symbols}
        queue: asyncio.Queue[tuple[Any, str]] = asyncio.Queue(
            maxsize=ORDERBOOK_BOOTSTRAP_QUEUE_SIZE
        )
        ready = asyncio.Event()

        async def producer() -> None:
            try:
                async for data, stream_name in self._raw_stream(
                    streams, emit_reconnect=True
                ):
                    ready.set()
                    try:
                        queue.put_nowait((data, stream_name))
                    except asyncio.QueueFull:
                        while not queue.empty():
                            try:
                                queue.get_nowait()
                            except asyncio.QueueEmpty:
                                break
                        queue.put_nowait((data, stream_name))
            except asyncio.CancelledError:
                raise

        async def bootstrap(symbol: str) -> LocalOrderBook:
            book = LocalOrderBook(symbol=symbol, max_levels=levels)
            book.seed(await self.fetch_order_book(symbol, limit=max(levels, 50)))
            return book

        producer_task = asyncio.create_task(producer())
        books: dict[str, LocalOrderBook] = {}
        try:
            await asyncio.wait_for(
                ready.wait(), timeout=ORDERBOOK_BOOTSTRAP_READY_TIMEOUT_SECONDS
            )
            for symbol in symbols:
                books[symbol] = await bootstrap(symbol)
            while True:
                data, stream_name = await queue.get()
                symbol = symbol_by_stream.get(stream_name)
                if symbol is None:
                    continue
                try:
                    snapshot = books[symbol].apply(parse_depth_diff_ws(data))
                except OrderBookSequenceError:
                    books[symbol] = await bootstrap(symbol)
                    continue
                if snapshot is not None:
                    yield snapshot
        finally:
            producer_task.cancel()
            await asyncio.gather(producer_task, return_exceptions=True)

    async def stream_order_books(
        self, symbols: list[str], levels: int = 20
    ) -> AsyncIterator[OrderBookSnapshot]:
        async for snapshot in self.stream_order_book(symbols, levels):
            yield snapshot

    async def stream_order_book_deltas(
        self, symbols: list[str]
    ) -> AsyncIterator[tuple[str, Any]]:
        if not symbols:
            return
        streams = [f"{s.lower()}@depth@100ms" for s in dict.fromkeys(symbols)]
        async for data, stream_name in self._raw_stream(streams, emit_reconnect=True):
            symbol = stream_name.split("@", 1)[0].upper()
            try:
                yield symbol, parse_depth_diff_ws(data)
            except Exception as exc:
                logger.error(
                    "Binance depth delta invalid",
                    extra={"aitos_extra": {"symbol": symbol, "error": str(exc)}},
                )

    @staticmethod
    def _partition_streams(
        streams: list[str], max_per_connection: int = BINANCE_MAX_STREAMS_PER_CONNECTION
    ) -> list[list[str]]:
        if max_per_connection <= 0:
            raise ValueError("max_per_connection must be positive")
        unique = list(dict.fromkeys(streams))
        return [
            unique[i : i + max_per_connection]
            for i in range(0, len(unique), max_per_connection)
        ]

    @staticmethod
    def _is_public_ws_stream(stream: str) -> bool:
        normalized = stream.lower()
        return (
            "@depth" in normalized
            or "@bookticker" in normalized
            or normalized == "!bookticker"
        )

    @classmethod
    def _select_ws_route(
        cls,
        streams: list[str],
        market_route: tuple[str, str],
        public_route: tuple[str, str],
    ) -> tuple[str, str]:
        public_flags = [cls._is_public_ws_stream(stream) for stream in streams]
        if any(public_flags) and not all(public_flags):
            raise ValueError(
                "Binance public depth/bookTicker streams must use a separate "
                "WebSocket connection from regular market streams"
            )
        return public_route if public_flags and all(public_flags) else market_route

    def _get_ws_base_url(self, streams: list[str]) -> tuple[str, str]:
        """Route high-frequency depth/bookTicker separately from market streams."""
        return self._select_ws_route(
            streams,
            (self._ws_market_base_url, self._ws_market_raw_base_url),
            (self._ws_public_base_url, self._ws_public_raw_base_url),
        )

    async def _get(self, path: str, params: dict[str, Any], weight: int) -> Any:
        await self._rate_limiter.acquire(weight)
        await self.connect()
        assert self._session is not None
        async with self._session.get(
            f"{self._rest_base_url}{path}", params=params
        ) as response:
            response.raise_for_status()
            return await response.json()

    @classmethod
    def _ws_base_url(cls, streams: list[str]) -> str:
        """Return the mainnet endpoint for a homogeneous Binance stream set."""
        market, _ = cls._select_ws_route(
            streams,
            (WS_MARKET_BASE_URL, WS_MARKET_RAW_BASE_URL),
            (WS_PUBLIC_BASE_URL, WS_PUBLIC_RAW_BASE_URL),
        )
        return market

    async def _raw_stream(
        self, streams: list[str], emit_reconnect: bool = False
    ) -> AsyncIterator[tuple[Any, str]]:
        if not streams:
            return
        shards = self._partition_streams(streams)
        if len(shards) == 1:
            base_url, _ = self._get_ws_base_url(shards[0])
            url = f"{base_url}?streams={'/'.join(shards[0])}"
            async for item in self._connect_raw(url, None, emit_reconnect, shards[0]):
                yield item
            return

        iterators = []
        for shard in shards:
            base_url, _ = self._get_ws_base_url(shard)
            iterators.append(
                self._connect_raw(
                    f"{base_url}?streams={'/'.join(shard)}",
                    None,
                    emit_reconnect,
                    shard,
                ).__aiter__()
            )
        tasks: dict[asyncio.Task, int] = {
            asyncio.create_task(iterator.__anext__()): index
            for index, iterator in enumerate(iterators)
        }
        try:
            while tasks:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    index = tasks.pop(task)
                    try:
                        yield task.result()
                    except StopAsyncIteration:
                        continue
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.error(
                            "Binance sharded websocket iterator failed",
                            extra={
                                "aitos_extra": {"shard_index": index, "error": str(exc)}
                            },
                        )
                    else:
                        tasks[asyncio.create_task(iterators[index].__anext__())] = index
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.gather(
                *(iterator.aclose() for iterator in iterators), return_exceptions=True
            )

    async def _connect_raw(
        self,
        url: str,
        direct_stream: str | None,
        emit_reconnect: bool,
        streams: list[str] | None = None,
    ) -> AsyncIterator[tuple[Any, str]]:
        backoff = INITIAL_BACKOFF_SECONDS
        while True:
            ws = None
            lifetime_timeout = None
            connected_at: float | None = None
            try:
                started_at = _now_iso()
                self._ws_transport.update(
                    {
                        "state": "connecting",
                        "current_url": url,
                        "streams": list(
                            streams or ([direct_stream] if direct_stream else [])
                        ),
                        "connect_attempts": self._ws_transport["connect_attempts"] + 1,
                        "last_connect_started_at": started_at,
                        "last_error_type": None,
                        "last_error": None,
                    }
                )
                logger.info(
                    "Binance websocket connecting",
                    extra={
                        "aitos_extra": {
                            "stage": "connect_started",
                            "url": url,
                            "streams": streams or [direct_stream],
                        }
                    },
                )
                async with self._ws_connector(url) as ws:
                    connected_at = time.monotonic()
                    handshake_at = _now_iso()
                    self._ws_transport.update(
                        {
                            "state": "connected",
                            "successful_handshakes": self._ws_transport[
                                "successful_handshakes"
                            ]
                            + 1,
                            "last_handshake_at": handshake_at,
                        }
                    )
                    logger.info(
                        "Binance websocket connected",
                        extra={
                            "aitos_extra": {
                                "stage": "handshake_complete",
                                "url": url,
                                "subscription_mode": "combined_url",
                            }
                        },
                    )
                    logger.info(
                        "Binance websocket subscription active",
                        extra={
                            "aitos_extra": {
                                "stage": "subscription_active",
                                "mode": "combined_url",
                                "streams": streams or [direct_stream],
                            }
                        },
                    )
                    first_message = True
                    lifetime_timeout = asyncio.timeout(
                        BINANCE_USDM_WS_MAX_LIFETIME_SECONDS
                    )
                    async with lifetime_timeout:
                        while True:
                            raw_message = await ws.recv()
                            self._ws_transport["frames_received"] += 1
                            if first_message:
                                first_at = _now_iso()
                                self._ws_transport["last_first_frame_at"] = first_at
                                logger.info(
                                    "Binance websocket first frame received",
                                    extra={
                                        "aitos_extra": {
                                            "stage": "first_frame",
                                            "url": url,
                                        }
                                    },
                                )
                                first_message = False
                            envelope = json_loads(raw_message)
                            if direct_stream is not None:
                                payload, stream_name = envelope, direct_stream
                            else:
                                payload, stream_name = envelope.get(
                                    "data", envelope
                                ), envelope.get("stream", "")
                            self._ws_transport["market_events_received"] += 1
                            self._ws_transport["last_market_event_at"] = _now_iso()
                            yield payload, stream_name
            except asyncio.CancelledError:
                raise
            except StopAsyncIteration:
                self._ws_transport.update(
                    {
                        "state": "closed",
                        "last_close_at": _now_iso(),
                        "last_close_code": getattr(ws, "close_code", None),
                        "last_close_reason": getattr(ws, "close_reason", None),
                    }
                )
                return
            except TimeoutError as exc:
                if ws is None:
                    self._ws_transport.update(
                        {
                            "state": "error",
                            "connection_failure_count": (
                                self._ws_transport["connection_failure_count"] + 1
                            ),
                            "last_close_at": _now_iso(),
                            "last_disconnect_class": "connect_failure",
                            "last_error_type": type(exc).__name__,
                            "last_error": str(exc)[:500],
                        }
                    )
                    logger.error(
                        "Binance websocket connection timed out",
                        extra={
                            "aitos_extra": {
                                "stage": "connect_timeout",
                                "url": url,
                                "error_type": type(exc).__name__,
                            }
                        },
                    )
                elif lifetime_timeout is not None and lifetime_timeout.expired():
                    self._ws_transport.update(
                        {
                            "state": "lifecycle_rotation",
                            "last_close_at": _now_iso(),
                            "last_close_code": getattr(ws, "close_code", None),
                            "last_close_reason": getattr(ws, "close_reason", None),
                            "last_disconnect_class": "lifecycle_rotation",
                            "lifecycle_rotation_count": (
                                self._ws_transport["lifecycle_rotation_count"] + 1
                            ),
                        }
                    )
                    logger.info(
                        "Binance websocket reached proactive lifecycle rotation",
                        extra={
                            "aitos_extra": {
                                "stage": "lifecycle_rotation",
                                "url": url,
                                "close_code": getattr(ws, "close_code", None),
                                "close_reason": getattr(ws, "close_reason", None),
                            }
                        },
                    )
                else:
                    self._ws_transport.update(
                        {
                            "state": "reconnecting",
                            "close_count": self._ws_transport["close_count"] + 1,
                            "abnormal_close_count": (
                                self._ws_transport["abnormal_close_count"] + 1
                            ),
                            "recv_timeout_count": (
                                self._ws_transport["recv_timeout_count"] + 1
                            ),
                            "last_close_at": _now_iso(),
                            "last_close_code": getattr(ws, "close_code", None),
                            "last_close_reason": getattr(ws, "close_reason", None),
                            "last_disconnect_class": "recv_timeout",
                            "last_error_type": type(exc).__name__,
                            "last_error": str(exc)[:500],
                        }
                    )
                    logger.error(
                        "Binance websocket receive timed out before planned lifecycle rotation",
                        extra={
                            "aitos_extra": {
                                "stage": "recv_timeout",
                                "url": url,
                                "error_type": type(exc).__name__,
                                "planned_lifetime_seconds": (
                                    BINANCE_USDM_WS_MAX_LIFETIME_SECONDS
                                ),
                            }
                        },
                    )
            except Exception as exc:
                close_code = getattr(ws, "close_code", None)
                close_reason = getattr(ws, "close_reason", None)
                self._ws_transport.update(
                    {
                        "state": "reconnecting",
                        "close_count": self._ws_transport["close_count"] + 1,
                        "last_close_at": _now_iso(),
                        "last_close_code": close_code,
                        "last_close_reason": close_reason,
                        "last_disconnect_class": "abnormal_error",
                        "last_error_type": type(exc).__name__,
                        "last_error": str(exc)[:500],
                    }
                )
                if "keepalive ping timeout" in str(exc).lower():
                    self._ws_transport["ping_timeout_count"] += 1
                logger.error(
                    "Binance websocket disconnected; reconnecting",
                    extra={
                        "aitos_extra": {
                            "stage": "disconnect",
                            "url": url,
                            "error_type": type(exc).__name__,
                            "error": str(exc),
                            "close_code": close_code,
                            "close_reason": close_reason,
                            "backoff_seconds": backoff,
                        }
                    },
                )
            else:
                close_code = getattr(ws, "close_code", None)
                close_reason = getattr(ws, "close_reason", None)
                self._ws_transport.update(
                    {
                        "state": "reconnecting",
                        "close_count": self._ws_transport["close_count"] + 1,
                        "last_close_at": _now_iso(),
                        "last_close_code": close_code,
                        "last_close_reason": close_reason,
                    }
                )
                logger.warning(
                    "Binance websocket stream ended; reconnecting",
                    extra={
                        "aitos_extra": {
                            "stage": "stream_end",
                            "url": url,
                            "close_code": close_code,
                            "close_reason": close_reason,
                        }
                    },
                )
            if (
                connected_at is not None
                and time.monotonic() - connected_at >= RECONNECT_STABLE_SECONDS
            ):
                backoff = INITIAL_BACKOFF_SECONDS
            if emit_reconnect:
                logger.warning(
                    "Binance market stream reconnecting",
                    extra={
                        "aitos_extra": {
                            "stage": "reconnect_wait",
                            "streams": streams or [direct_stream],
                            "backoff_seconds": backoff,
                        }
                    },
                )
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)

    async def _connect_raw_dynamic(
        self,
        get_streams: Callable[[], list[str]],
        changed: asyncio.Event,
        emit_reconnect: bool,
        label: str,
    ) -> AsyncIterator[tuple[Any, str]]:
        """Delegate to shared incremental SUBSCRIBE/UNSUBSCRIBE implementation."""
        async for item in connect_raw_dynamic(
            self, get_streams, changed, emit_reconnect, label
        ):
            yield item
        return

    def stream_trades_managed(self, symbols: list[str]) -> ManagedStreamSet:
        """Long-lived trade subscription; update via ``update_symbols()``.

        Unlike ``stream_trades``, changing the symbol set does not cancel
        or reconnect the underlying websocket — it sends an incremental
        SUBSCRIBE/UNSUBSCRIBE control frame on the live connection.
        """

        def to_stream(symbol: str) -> str:
            return f"{symbol.lower()}@aggTrade"

        streams = [to_stream(s) for s in dict.fromkeys(s.upper() for s in symbols)]
        return ManagedStreamSet(self, "trades", streams, to_stream=to_stream)

    def stream_klines_managed(
        self, symbols: list[str], timeframe: str
    ) -> ManagedStreamSet:
        """Long-lived kline subscription; update via ``update_symbols()``."""

        def to_stream(symbol: str) -> str:
            return f"{symbol.lower()}@kline_{timeframe}"

        streams = [to_stream(s) for s in dict.fromkeys(s.upper() for s in symbols)]
        return ManagedStreamSet(self, "klines", streams, to_stream=to_stream)

    def stream_order_book_managed(
        self,
        symbols: list[str],
        levels: int = 20,
        snapshot_levels: int | None = None,
    ) -> ManagedOrderBookStream:
        """Long-lived orderbook subscription; update via ``update_symbols()``.

        Existing per-symbol ``LocalOrderBook`` state is preserved across
        symbol-set updates — only newly-added symbols get REST-bootstrapped,
        instead of every symbol being re-bootstrapped on every change.
        """
        return ManagedOrderBookStream(
            self, symbols, levels, snapshot_levels=snapshot_levels
        )

    async def __aenter__(self) -> BinanceFuturesAdapter:
        await self.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()
