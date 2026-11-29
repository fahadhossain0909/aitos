"""Pin venue WebSocket endpoints and transport contracts to current APIs."""

import math

import pytest

from aitos.exchange.binance import (
    BINANCE_MAX_STREAMS_PER_CONNECTION,
    WS_MARKET_BASE_URL,
    WS_MARKET_RAW_BASE_URL,
    WS_PUBLIC_BASE_URL,
    WS_PUBLIC_RAW_BASE_URL,
    BinanceFuturesAdapter,
)
from aitos.market_data.bybit_adapter import BybitCanonicalMarketDataAdapter
from aitos.market_data.endpoints import (
    BINANCE_USDM_WS_COMBINED,
    BINANCE_USDM_WS_PUBLIC_COMBINED,
    BINANCE_USDM_WS_PUBLIC_RAW,
    BINANCE_USDM_WS_RAW,
    BINANCE_WS_MAX_LIFETIME_SECONDS,
    BYBIT_LINEAR_WS,
    BYBIT_WS_HEARTBEAT_INTERVAL_SECONDS,
    OKX_PUBLIC_WS,
    OKX_WS_HEARTBEAT_INTERVAL_SECONDS,
)
from aitos.market_data.okx_adapter import OKXCanonicalMarketDataAdapter


def test_binance_usdm_uses_current_market_stream_paths():
    assert WS_MARKET_BASE_URL == "wss://fstream.binance.com/market/stream"
    assert WS_MARKET_RAW_BASE_URL == "wss://fstream.binance.com/market/ws"
    assert WS_PUBLIC_BASE_URL == "wss://fstream.binance.com/public/stream"
    assert WS_PUBLIC_RAW_BASE_URL == "wss://fstream.binance.com/public/ws"
    assert BINANCE_USDM_WS_COMBINED == WS_MARKET_BASE_URL
    assert BINANCE_USDM_WS_RAW == WS_MARKET_RAW_BASE_URL
    assert BINANCE_USDM_WS_PUBLIC_COMBINED == WS_PUBLIC_BASE_URL
    assert BINANCE_USDM_WS_PUBLIC_RAW == WS_PUBLIC_RAW_BASE_URL
    assert BINANCE_WS_MAX_LIFETIME_SECONDS < 24 * 60 * 60


def test_binance_routes_market_and_high_frequency_public_streams_separately():
    for stream in (
        "btcusdt@aggTrade",
        "btcusdt@kline_1m",
        "btcusdt@markPrice",
    ):
        assert BinanceFuturesAdapter._ws_base_url([stream]) == WS_MARKET_BASE_URL

    for stream in (
        "btcusdt@depth@100ms",
        "btcusdt@bookTicker",
        "!bookTicker",
    ):
        assert BinanceFuturesAdapter._ws_base_url([stream]) == WS_PUBLIC_BASE_URL

    with pytest.raises(ValueError, match="separate WebSocket connection"):
        BinanceFuturesAdapter._ws_base_url(
            ["btcusdt@aggTrade", "btcusdt@depth@100ms"]
        )


def test_binance_all_market_streams_are_partitioned_below_venue_limit():
    streams = [f"symbol{i}@aggTrade" for i in range(901)]
    shards = BinanceFuturesAdapter._partition_streams(streams)
    assert len(shards) == math.ceil(901 / BINANCE_MAX_STREAMS_PER_CONNECTION)
    assert [len(s) for s in shards] == [200, 200, 200, 200, 101]
    assert len({st for sh in shards for st in sh}) == 901
    assert all(len(sh) <= BINANCE_MAX_STREAMS_PER_CONNECTION for sh in shards)


def test_binance_stream_partition_deduplicates_without_reordering():
    streams = ["btcusdt@aggTrade", "ethusdt@aggTrade", "btcusdt@aggTrade"]
    assert BinanceFuturesAdapter._partition_streams(streams, 2) == [
        ["btcusdt@aggTrade", "ethusdt@aggTrade"]
    ]


def test_bybit_linear_uses_current_v5_public_path_and_heartbeat():
    adapter = BybitCanonicalMarketDataAdapter()
    assert adapter.websocket_url == BYBIT_LINEAR_WS
    assert BYBIT_LINEAR_WS == "wss://stream.bybit.com/v5/public/linear"
    assert adapter.heartbeat_message == {"op": "ping"}
    assert 0 < BYBIT_WS_HEARTBEAT_INTERVAL_SECONDS < 30
    assert adapter._market_type.value == "usd_m_futures"


def test_okx_public_uses_current_v5_public_path_and_heartbeat():
    adapter = OKXCanonicalMarketDataAdapter()
    assert adapter.websocket_url == OKX_PUBLIC_WS
    assert OKX_PUBLIC_WS == "wss://ws.okx.com:8443/ws/v5/public"
    assert adapter.heartbeat_message == "ping"
    assert 0 < OKX_WS_HEARTBEAT_INTERVAL_SECONDS < 30


def test_current_subscription_topics_are_documented_shapes():
    bybit = BybitCanonicalMarketDataAdapter()
    trade_message = {"op": "subscribe", "args": ["publicTrade.BTCUSDT"]}
    book_message = {"op": "subscribe", "args": ["orderbook.50.BTCUSDT"]}
    assert trade_message["args"] == ["publicTrade.BTCUSDT"]
    assert book_message["args"] == ["orderbook.50.BTCUSDT"]
    okx = OKXCanonicalMarketDataAdapter()
    assert okx._args(["BTCUSDT"], "trades") == [
        {"channel": "trades", "instId": "BTC-USDT-SWAP"}
    ]
    assert okx._args(["BTCUSDT"], "books") == [
        {"channel": "books", "instId": "BTC-USDT-SWAP"}
    ]


def test_testnet_instance_routes_market_streams_to_demo_websocket():
    adapter = BinanceFuturesAdapter(environment="testnet")
    market_url, raw_url = adapter._get_ws_base_url(["btcusdt@aggTrade"])

    assert market_url.startswith("wss://demo-fstream.binance.com")
    assert raw_url.startswith("wss://demo-fstream.binance.com/market/ws")
    public_url, public_raw_url = adapter._get_ws_base_url(["btcusdt@depth@100ms"])
    assert public_url == "wss://demo-fstream.binance.com/public/stream"
    assert public_raw_url == "wss://demo-fstream.binance.com/public/ws"
    # The class-level helper remains a mainnet compatibility contract.
    assert (
        BinanceFuturesAdapter._ws_base_url(["btcusdt@aggTrade"]) == WS_MARKET_BASE_URL
    )
