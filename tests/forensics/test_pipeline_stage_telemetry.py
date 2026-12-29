import json
import time

import pytest

from aitos.forensics.pipeline_stage_telemetry import _WSReceiveProxy, install


class FakeWebSocket:
    async def recv(self):
        event_ms = int(time.time() * 1000) - 25
        return json.dumps(
            {
                "stream": "btcusdt@aggTrade",
                "data": {"s": "BTCUSDT", "E": event_ms - 1, "l": 123, "T": event_ms},
            }
        )

    async def __anext__(self):
        return await self.recv()


class FakeAdapter:
    def __init__(self):
        self._ws_transport = {}


@pytest.mark.asyncio
async def test_websocket_receive_proxy_instruments_recv_method():
    adapter = FakeAdapter()
    proxy = _WSReceiveProxy(FakeWebSocket(), adapter)

    message = await proxy.recv()

    assert "btcusdt@aggTrade" in message
    assert adapter._e2e_ws_stats["messages"] == 1
    assert adapter._e2e_ws_stats["bytes"] > 0
    assert adapter._e2e_ws_stats["source_age_max_ms"] >= 0
    assert adapter._e2e_ws_stats["receive_wait_max_ms"] >= 0
    assert adapter._e2e_ws_recent[-1]["trace_id"] == "md:BTCUSDT:123"


def test_install_wraps_binance_adapter_connector():
    from aitos.exchange.binance import BinanceFuturesAdapter

    class FakeContext:
        async def __aenter__(self):
            return FakeWebSocket()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    install()
    adapter = BinanceFuturesAdapter(ws_connector=lambda url: FakeContext())

    assert adapter._pipeline_stage_ws_connector_wrapped is True
    assert (
        adapter._ws_connector("wss://example.invalid").__class__.__name__
        == "_WSContextProxy"
    )


def test_binance_transport_snapshot_exposes_receive_percentiles():
    from collections import deque

    from aitos.exchange.binance import BinanceFuturesAdapter

    adapter = BinanceFuturesAdapter(ws_connector=lambda url: None)
    adapter._e2e_ws_stats = {"messages": 4, "bytes": 100}
    adapter._e2e_ws_recent = deque([{"trace_id": "md:BTCUSDT:1"}], maxlen=50)
    adapter._e2e_source_age_samples_ms = deque([10.0, 20.0, 30.0, 40.0], maxlen=512)
    adapter._e2e_receive_wait_samples_ms = deque([1.0, 2.0, 3.0, 4.0], maxlen=512)

    snapshot = adapter.websocket_transport_snapshot()

    assert snapshot["e2e_receive"]["messages"] == 4
    assert snapshot["e2e_recent"][0]["trace_id"] == "md:BTCUSDT:1"
    assert snapshot["e2e_receive_percentiles"]["source_age_ms"]["p99"] == 40.0
    assert snapshot["e2e_receive_percentiles"]["receive_wait_ms"]["max"] == 4.0


def test_pipeline_stage_install_is_idempotent_and_wires_live_state():
    from aitos.intelligence.live_state import LiveMarketStateStore

    install()

    assert getattr(LiveMarketStateStore, "_e2e_on_trade_installed", False) is True


def test_operational_entrypoints_install_pipeline_telemetry_before_runtime_start():
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    for name in ("run_paper_trading.py", "run_live_trading.py"):
        source = (root / name).read_text(encoding="utf-8")
        install_at = source.index(
            "from aitos.forensics.pipeline_stage_telemetry import install"
        )
        call_at = source.index("    install()", install_at)
        runtime_at = source.index("await _run_", call_at)
        assert install_at < call_at < runtime_at


@pytest.mark.asyncio
async def test_zero_transaction_timestamp_falls_back_to_valid_exchange_time():
    class ZeroTransactionTimeWebSocket:
        async def recv(self):
            event_ms = int(time.time() * 1000) - 25
            return json.dumps(
                {
                    "stream": "btcusdt@markPrice@1s",
                    "data": {"s": "BTCUSDT", "T": 0, "E": event_ms},
                }
            )

    adapter = FakeAdapter()
    proxy = _WSReceiveProxy(ZeroTransactionTimeWebSocket(), adapter)

    await proxy.recv()

    sample = adapter._e2e_ws_recent[-1]
    assert sample["exchange_event_ms"] > 0
    assert 0 <= sample["source_age_ms"] < 1000


@pytest.mark.asyncio
async def test_future_exchange_timestamp_is_reported_as_clock_skew_not_zero_age():
    class FutureTimestampWebSocket:
        async def recv(self):
            event_ms = int(time.time() * 1000) + 500
            return json.dumps(
                {
                    "stream": "btcusdt@aggTrade",
                    "data": {"s": "BTCUSDT", "T": event_ms, "E": event_ms},
                }
            )

    adapter = FakeAdapter()
    proxy = _WSReceiveProxy(FutureTimestampWebSocket(), adapter)

    await proxy.recv()

    sample = adapter._e2e_ws_recent[-1]
    assert sample["source_age_ms"] is None
    assert sample["source_clock_skew_ms"] >= 400
    assert len(getattr(adapter, "_e2e_source_age_samples_ms", ())) == 0


@pytest.mark.asyncio
async def test_mark_price_uses_event_time_not_next_funding_time():
    class MarkPriceWebSocket:
        async def recv(self):
            event_ms = int(time.time() * 1000) - 25
            funding_ms = event_ms + 4 * 60 * 60 * 1000
            return json.dumps(
                {
                    "stream": "btcusdt@markPrice@1s",
                    "data": {
                        "e": "markPriceUpdate",
                        "E": event_ms,
                        "T": funding_ms,
                        "s": "BTCUSDT",
                    },
                }
            )

    adapter = FakeAdapter()
    proxy = _WSReceiveProxy(MarkPriceWebSocket(), adapter)

    await proxy.recv()

    sample = adapter._e2e_ws_recent[-1]
    assert sample["exchange_event_ms"] == event_ms
    assert 0 <= sample["source_age_ms"] < 1000
    assert sample["source_clock_skew_ms"] is None


@pytest.mark.asyncio
async def test_kline_uses_event_time_not_candle_close_time():
    class KlineWebSocket:
        async def recv(self):
            event_ms = int(time.time() * 1000) - 25
            close_ms = event_ms + 60_000
            return json.dumps(
                {
                    "stream": "btcusdt@kline_1m",
                    "data": {
                        "e": "kline",
                        "E": event_ms,
                        "s": "BTCUSDT",
                        "k": {"t": event_ms - 60_000, "T": close_ms},
                    },
                }
            )

    adapter = FakeAdapter()
    proxy = _WSReceiveProxy(KlineWebSocket(), adapter)

    await proxy.recv()

    sample = adapter._e2e_ws_recent[-1]
    assert sample["exchange_event_ms"] == event_ms
    assert 0 <= sample["source_age_ms"] < 1000
    assert sample["source_clock_skew_ms"] is None
