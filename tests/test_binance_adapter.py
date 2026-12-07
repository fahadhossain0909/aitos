import asyncio
import json
import re
import time

import pytest
from aioresponses import aioresponses

from aitos.exchange.binance import (
    REST_BASE_URL,
    WS_MARKET_BASE_URL,
    WS_PUBLIC_BASE_URL,
    BinanceFuturesAdapter,
)
from tests.test_binance_parsing import (
    SAMPLE_DEPTH_REST,
    SAMPLE_KLINE_ROW,
    SAMPLE_OPEN_INTEREST,
    SAMPLE_PREMIUM_INDEX,
    SAMPLE_TRADE_REST,
)


@pytest.mark.asyncio
async def test_fetch_klines_parses_response():
    async with BinanceFuturesAdapter() as adapter:
        with aioresponses() as m:
            m.get(
                f"{REST_BASE_URL}/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=2",
                payload=[SAMPLE_KLINE_ROW, SAMPLE_KLINE_ROW],
            )
            klines = await adapter.fetch_klines("BTCUSDT", "1m", limit=2)
    assert len(klines) == 2
    assert klines[0].symbol == "BTCUSDT"
    assert klines[0].close == 65080.25


@pytest.mark.asyncio
async def test_fetch_order_book_parses_response():
    async with BinanceFuturesAdapter() as adapter:
        with aioresponses() as m:
            m.get(
                f"{REST_BASE_URL}/fapi/v1/depth?symbol=BTCUSDT&limit=50",
                payload=SAMPLE_DEPTH_REST,
            )
            book = await adapter.fetch_order_book("BTCUSDT", limit=50)
    assert book.last_update_id == 1027024
    assert book.best_bid == 65000.00


@pytest.mark.asyncio
async def test_fetch_recent_trades_parses_response():
    async with BinanceFuturesAdapter() as adapter:
        with aioresponses() as m:
            fresh_trade = {**SAMPLE_TRADE_REST, "time": int(time.time() * 1000)}
            m.get(
                f"{REST_BASE_URL}/fapi/v1/trades?symbol=BTCUSDT&limit=1",
                payload=[fresh_trade],
            )
            trades = await adapter.fetch_recent_trades("BTCUSDT", limit=1)
    assert len(trades) == 1
    assert trades[0].trade_id == 28457


@pytest.mark.asyncio
async def test_fetch_funding_rate_parses_response():
    async with BinanceFuturesAdapter() as adapter:
        with aioresponses() as m:
            m.get(
                f"{REST_BASE_URL}/fapi/v1/premiumIndex?symbol=BTCUSDT",
                payload=SAMPLE_PREMIUM_INDEX,
            )
            funding = await adapter.fetch_funding_rate("BTCUSDT")
    assert funding.mark_price == 65010.5


@pytest.mark.asyncio
async def test_fetch_open_interest_parses_response():
    async with BinanceFuturesAdapter() as adapter:
        with aioresponses() as m:
            m.get(
                f"{REST_BASE_URL}/fapi/v1/openInterest?symbol=BTCUSDT",
                payload=SAMPLE_OPEN_INTEREST,
            )
            oi = await adapter.fetch_open_interest("BTCUSDT")
    assert oi.open_interest == 45123.456


@pytest.mark.asyncio
async def test_fetch_exchange_info_parses_and_filters_by_symbol():
    sample = {
        "symbols": [
            {
                "symbol": "BTCUSDT",
                "quantityPrecision": 3,
                "pricePrecision": 1,
                "filters": [
                    {"filterType": "LOT_SIZE", "stepSize": "0.001"},
                    {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
            {
                "symbol": "ETHUSDT",
                "quantityPrecision": 2,
                "pricePrecision": 2,
                "filters": [
                    {"filterType": "LOT_SIZE", "stepSize": "0.01"},
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
        ]
    }
    async with BinanceFuturesAdapter() as adapter:
        with aioresponses() as m:
            m.get(f"{REST_BASE_URL}/fapi/v1/exchangeInfo", payload=sample)
            all_filters = await adapter.fetch_exchange_info()
    assert set(all_filters.keys()) == {"BTCUSDT", "ETHUSDT"}
    assert all_filters["BTCUSDT"].step_size == 0.001


@pytest.mark.asyncio
async def test_fetch_exchange_info_narrows_to_requested_symbols():
    sample = {
        "symbols": [
            {
                "symbol": "BTCUSDT",
                "quantityPrecision": 3,
                "pricePrecision": 1,
                "filters": [
                    {"filterType": "LOT_SIZE", "stepSize": "0.001"},
                    {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
            {
                "symbol": "ETHUSDT",
                "quantityPrecision": 2,
                "pricePrecision": 2,
                "filters": [],
            },
        ]
    }
    async with BinanceFuturesAdapter() as adapter:
        with aioresponses() as m:
            m.get(f"{REST_BASE_URL}/fapi/v1/exchangeInfo", payload=sample)
            filtered = await adapter.fetch_exchange_info(symbols=["BTCUSDT"])
    assert set(filtered.keys()) == {"BTCUSDT"}


@pytest.mark.asyncio
async def test_fetch_before_connect_auto_connects():
    adapter = BinanceFuturesAdapter()
    with aioresponses() as m:
        m.get(
            f"{REST_BASE_URL}/fapi/v1/openInterest?symbol=BTCUSDT",
            payload=SAMPLE_OPEN_INTEREST,
        )
        oi = await adapter.fetch_open_interest("BTCUSDT")
    assert oi.open_interest == 45123.456


class FakeWebSocket:
    """Minimal fake matching the websockets receive contract."""

    def __init__(self, messages: list[dict]):
        self._messages = iter(messages)
        self.url = None

    def __call__(self, url: str):
        self.url = url
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    async def recv(self):
        try:
            return json.dumps(next(self._messages))
        except StopIteration as exc:
            raise StopAsyncIteration from exc


@pytest.mark.asyncio
async def test_stream_klines_yields_parsed_events_from_market_stream_endpoint():
    from tests.test_binance_parsing import SAMPLE_KLINE_WS

    envelope = {"stream": "btcusdt@kline_1m", "data": SAMPLE_KLINE_WS}
    fake_ws = FakeWebSocket([envelope])
    adapter = BinanceFuturesAdapter(ws_connector=fake_ws)

    received = []

    async def consume():
        async for kline in adapter.stream_klines(["BTCUSDT"], "1m"):
            received.append(kline)
            if len(received) >= 1:
                return

    await asyncio.wait_for(consume(), timeout=5)
    assert len(received) == 1
    assert received[0].symbol == "BTCUSDT"
    assert fake_ws.url == (f"{WS_MARKET_BASE_URL}?streams=btcusdt@kline_1m")


@pytest.mark.asyncio
async def test_stream_trades_yields_parsed_events_from_market_stream_endpoint():
    from tests.test_binance_parsing import SAMPLE_AGG_TRADE_WS

    envelopes = [
        {"stream": "btcusdt@aggTrade", "data": SAMPLE_AGG_TRADE_WS},
        {
            "stream": "ethusdt@aggTrade",
            "data": {
                **SAMPLE_AGG_TRADE_WS,
                "s": "ETHUSDT",
                "a": 1000000,
                "l": 1000005,
            },
        },
    ]
    fake_ws = FakeWebSocket(envelopes)
    adapter = BinanceFuturesAdapter(ws_connector=fake_ws)

    received = []

    async def consume():
        async for trade in adapter.stream_trades(["BTCUSDT", "ETHUSDT"]):
            received.append(trade)
            if len(received) >= 2:
                return

    await asyncio.wait_for(consume(), timeout=5)
    assert [trade.symbol for trade in received] == ["BTCUSDT", "ETHUSDT"]
    # TradeTick.trade_id is the canonical raw-trade cursor across aggTrade,
    # @trade, and REST. For aggTrade this is the payload's last raw ID (l),
    # not its aggregate ID (a).
    assert received[0].trade_id == 105
    assert received[1].trade_id == 1000005
    assert fake_ws.url == (
        f"{WS_MARKET_BASE_URL}?streams=btcusdt@aggTrade/ethusdt@aggTrade"
    )


@pytest.mark.asyncio
async def test_stream_order_book_uses_public_stream_endpoint():
    fake_ws = FakeWebSocket([])
    adapter = BinanceFuturesAdapter(ws_connector=fake_ws)

    producer_task = asyncio.create_task(
        adapter.stream_order_book(["BTCUSDT"], levels=20).__anext__()
    )
    try:
        await asyncio.sleep(0.1)
        assert fake_ws.url == (f"{WS_PUBLIC_BASE_URL}?streams=btcusdt@depth@100ms")
    finally:
        producer_task.cancel()
        await asyncio.gather(producer_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_fetch_income_history_requires_credentials():
    adapter = BinanceFuturesAdapter(api_key=None, api_secret=None)
    with pytest.raises(RuntimeError, match="requires API credentials"):
        await adapter.fetch_income_history(start_time_ms=1)


@pytest.mark.asyncio
async def test_fetch_income_history_signs_request_and_deduplicates_transactions():
    pattern = re.compile(
        re.escape(f"{REST_BASE_URL}/fapi/v1/income") + r"\?.*signature=[a-f0-9]{64}"
    )
    rows = [
        {
            "incomeType": "COMMISSION",
            "income": "-0.01",
            "asset": "USDT",
            "symbol": "BTCUSDT",
            "time": 100,
            "tranId": 10,
        },
        {
            "incomeType": "FUNDING_FEE",
            "income": "0.02",
            "asset": "USDT",
            "symbol": "BTCUSDT",
            "time": 200,
            "tranId": 11,
        },
    ]
    async with BinanceFuturesAdapter(
        api_key="test-key", api_secret="test-secret"
    ) as adapter:
        with aioresponses() as mocked:
            mocked.get(pattern, payload=rows)
            result = await adapter.fetch_income_history(
                start_time_ms=1, end_time_ms=300, limit=10
            )
    assert [row["tranId"] for row in result] == [10, 11]


def test_testnet_environment_uses_isolated_credentials(monkeypatch):
    monkeypatch.setenv("BINANCE_API_KEY", "mainnet-key")
    monkeypatch.setenv("BINANCE_API_SECRET", "mainnet-secret")
    monkeypatch.delenv("BINANCE_FUTURES_TESTNET_API_KEY", raising=False)
    monkeypatch.delenv("BINANCE_FUTURES_TESTNET_API_SECRET", raising=False)

    adapter = BinanceFuturesAdapter(environment="testnet")

    assert adapter.environment == "testnet"
    assert adapter._api_key is None
    assert adapter._api_secret is None
    assert adapter._rest_base_url == "https://demo-fapi.binance.com"
    assert adapter._ws_market_base_url == (
        "wss://demo-fstream.binance.com/market/stream"
    )
    assert adapter._ws_market_raw_base_url == (
        "wss://demo-fstream.binance.com/market/ws"
    )
    assert adapter._ws_public_base_url == (
        "wss://demo-fstream.binance.com/public/stream"
    )
    assert adapter._ws_public_raw_base_url == (
        "wss://demo-fstream.binance.com/public/ws"
    )


def test_testnet_environment_reads_only_testnet_credentials(monkeypatch):
    monkeypatch.setenv("BINANCE_API_KEY", "mainnet-key")
    monkeypatch.setenv("BINANCE_API_SECRET", "mainnet-secret")
    monkeypatch.setenv("BINANCE_FUTURES_TESTNET_API_KEY", "testnet-key")
    monkeypatch.setenv("BINANCE_FUTURES_TESTNET_API_SECRET", "testnet-secret")

    adapter = BinanceFuturesAdapter(environment="testnet")

    assert adapter._api_key == "testnet-key"
    assert adapter._api_secret == "testnet-secret"


def test_invalid_binance_futures_environment_fails_closed():
    with pytest.raises(ValueError, match="must be 'mainnet' or 'testnet'"):
        BinanceFuturesAdapter(environment="production")


@pytest.mark.asyncio
async def test_testnet_rest_requests_use_demo_endpoint():
    from aitos.models.market import OpenInterest

    adapter = BinanceFuturesAdapter(environment="testnet")
    with aioresponses() as mocked:
        mocked.get(
            "https://demo-fapi.binance.com/fapi/v1/openInterest?symbol=BTCUSDT",
            payload=SAMPLE_OPEN_INTEREST,
        )
        result = await adapter.fetch_open_interest("BTCUSDT")

    assert isinstance(result, OpenInterest)
    assert result.open_interest == 45123.456


@pytest.mark.asyncio
async def test_testnet_websocket_stream_uses_demo_market_route():
    from tests.test_binance_parsing import SAMPLE_AGG_TRADE_WS

    fake_ws = FakeWebSocket(
        [{"stream": "btcusdt@aggTrade", "data": SAMPLE_AGG_TRADE_WS}]
    )
    adapter = BinanceFuturesAdapter(environment="testnet", ws_connector=fake_ws)

    received = []

    async def consume():
        async for trade in adapter.stream_trades(["BTCUSDT"]):
            received.append(trade)
            return

    await asyncio.wait_for(consume(), timeout=5)

    assert len(received) == 1
    assert fake_ws.url == (
        "wss://demo-fstream.binance.com/market/stream?streams=btcusdt@aggTrade"
    )


def test_legacy_binance_testnet_flag_selects_demo_endpoints(monkeypatch):
    monkeypatch.delenv("AITOS_BINANCE_FUTURES_ENVIRONMENT", raising=False)
    monkeypatch.setenv("BINANCE_TESTNET", "true")

    adapter = BinanceFuturesAdapter()

    assert adapter.environment == "testnet"
    assert adapter._rest_base_url == "https://demo-fapi.binance.com"


def test_explicit_futures_environment_overrides_legacy_testnet_flag(monkeypatch):
    monkeypatch.setenv("BINANCE_TESTNET", "true")
    monkeypatch.setenv("AITOS_BINANCE_FUTURES_ENVIRONMENT", "mainnet")

    adapter = BinanceFuturesAdapter()

    assert adapter.environment == "mainnet"
    assert adapter._rest_base_url == REST_BASE_URL


@pytest.mark.asyncio
async def test_testnet_income_history_uses_testnet_credentials_and_demo_endpoint():
    pattern = re.compile(
        re.escape("https://demo-fapi.binance.com/fapi/v1/income")
        + r"\\?.*signature=[a-f0-9]{64}"
    )
    rows = [
        {
            "incomeType": "COMMISSION",
            "income": "-0.01",
            "asset": "USDT",
            "symbol": "BTCUSDT",
            "time": 100,
            "tranId": 901,
        }
    ]
    adapter = BinanceFuturesAdapter(
        environment="testnet",
        api_key="testnet-key",
        api_secret="testnet-secret",
    )
    with aioresponses() as mocked:
        mocked.get(pattern, payload=rows)
        result = await adapter.fetch_income_history(
            start_time_ms=1, end_time_ms=300, limit=10
        )

    assert [row["tranId"] for row in result] == [901]
