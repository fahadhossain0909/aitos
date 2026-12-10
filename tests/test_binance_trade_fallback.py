import pytest

import aitos.exchange.binance as binance_module
from aitos.exchange.binance import BinanceFuturesAdapter
from aitos.models.market import TradeSide


def _agg_payload(symbol: str, trade_id: int = 1) -> dict:
    return {
        "e": "aggTrade",
        "E": 1_700_000_000_000,
        "s": symbol,
        "a": trade_id,
        "p": "100.0",
        "q": "1.0",
        "f": trade_id,
        "l": trade_id,
        "T": 1_700_000_000_000,
        "m": False,
    }


@pytest.mark.asyncio
async def test_trade_stream_uses_bounded_combined_stream(monkeypatch):
    calls = []

    async def fake_raw_stream(streams, emit_reconnect=False):
        calls.append((streams, emit_reconnect))
        yield _agg_payload("BTCUSDT", trade_id=2), streams[0]

    adapter = BinanceFuturesAdapter()
    monkeypatch.setattr(adapter, "_raw_stream", fake_raw_stream)

    tick = await anext(adapter.stream_trades(["btcusdt", "BTCUSDT"]))

    assert tick.symbol == "BTCUSDT"
    assert tick.trade_id == 2
    assert tick.side is TradeSide.BUY
    assert calls == [(["btcusdt@aggTrade"], True)]


@pytest.mark.asyncio
async def test_empty_trade_symbols_do_not_open_websocket(monkeypatch):
    called = False

    async def fake_raw_stream(streams, emit_reconnect=False):
        nonlocal called
        called = True
        yield {}, ""

    adapter = BinanceFuturesAdapter()
    monkeypatch.setattr(adapter, "_raw_stream", fake_raw_stream)

    stream = adapter.stream_trades([])
    with pytest.raises(StopAsyncIteration):
        await anext(stream)

    assert called is False


def test_trade_stream_no_longer_exposes_per_symbol_fallback():
    assert not hasattr(BinanceFuturesAdapter, "_direct_raw_stream")
    assert not hasattr(binance_module, "TRADE_STREAM_IDLE_FALLBACK_SECONDS")
    assert not hasattr(binance_module, "TRADE_STREAM_PRIMARY_RETRY_SECONDS")


def test_trade_stream_connection_bound_for_large_universe():
    streams = [f"symbol{i}@aggTrade" for i in range(848)]
    shards = BinanceFuturesAdapter._partition_streams(streams)

    assert len(shards) == 5
    assert [len(shard) for shard in shards] == [200, 200, 200, 200, 48]
    assert all(
        len(shard) <= binance_module.BINANCE_MAX_STREAMS_PER_CONNECTION
        for shard in shards
    )

@pytest.mark.asyncio
async def test_binance_short_lived_handshakes_keep_exponential_backoff(monkeypatch):
    import json

    import aitos.exchange.binance as binance_module

    class _Socket:
        def __init__(self, trade_id):
            self.trade_id = trade_id

        async def recv(self):
            if self.trade_id is None:
                raise RuntimeError("injected short-lived disconnect")
            trade_id, self.trade_id = self.trade_id, None
            return json.dumps(_agg_payload("BTCUSDT", trade_id))

    class _Context:
        def __init__(self, socket):
            self.socket = socket

        async def __aenter__(self):
            return self.socket

        async def __aexit__(self, *_args):
            return None

    contexts = [_Context(_Socket(i)) for i in (1, 2, 3)]
    adapter = BinanceFuturesAdapter(
        ws_connector=lambda _url: contexts.pop(0)
    )
    delays = []

    async def record_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(binance_module.asyncio, "sleep", record_sleep)
    monkeypatch.setattr(binance_module.time, "monotonic", lambda: 100.0)
    stream = adapter._connect_raw(
        "wss://example.invalid/stream",
        "btcusdt@aggTrade",
        emit_reconnect=False,
    )

    first = await anext(stream)
    second = await anext(stream)
    third = await anext(stream)
    await stream.aclose()

    assert [item[0]["a"] for item in (first, second, third)] == [1, 2, 3]
    assert delays == [1.0, 2.0]

