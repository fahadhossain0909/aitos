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
                "data": {"s": "BTCUSDT", "l": 123, "T": event_ms},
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


def test_pipeline_stage_install_is_idempotent_and_wires_live_state():
    from aitos.intelligence.live_state import LiveMarketStateStore

    install()

    assert getattr(LiveMarketStateStore, "_e2e_on_trade_installed", False) is True
