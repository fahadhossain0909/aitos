"""Safety and lifecycle tests for the authenticated Binance Testnet drill."""

from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from aitos.spot.models import (  # noqa: E402
    SpotOrderSide,
    SpotOrderStatus,
    SpotOrderType,
)
from scripts.binance_testnet_drill import run_drill  # noqa: E402


class _FakeOrder:
    def __init__(
        self, client_order_id: str, status: SpotOrderStatus = SpotOrderStatus.NEW
    ):
        self.order_id = 9001
        self.client_order_id = client_order_id
        self.side = SpotOrderSide.BUY
        self.status = status


class _FakeAdapter:
    def __init__(self, *, testnet: bool = True):
        self.base_url = (
            "https://testnet.binance.vision" if testnet else "https://api.binance.com"
        )
        self.calls: list[tuple[str, object]] = []
        self.placed_request = None

    async def connect(self):
        self.calls.append(("connect", None))

    async def close(self):
        self.calls.append(("close", None))

    async def sync_server_time(self):
        self.calls.append(("sync_server_time", None))
        return 1_798_465_340_000

    async def exchange_info(self):
        self.calls.append(("exchange_info", None))
        return {"BTCUSDT": object()}

    async def account(self):
        self.calls.append(("account", None))
        return []

    async def ticker_24h(self, symbol):
        self.calls.append(("ticker_24h", symbol))
        return {"lastPrice": "50000.00"}

    async def place_order(self, request):
        self.placed_request = request
        self.calls.append(("place_order", request))
        return _FakeOrder(request.client_order_id)

    async def query_order(self, symbol, *, client_order_id=None, order_id=None):
        self.calls.append(("query_order", client_order_id))
        return _FakeOrder(client_order_id, SpotOrderStatus.CANCELED)

    async def cancel_order(self, symbol, *, client_order_id=None, order_id=None):
        self.calls.append(("cancel_order", client_order_id))
        return {"status": "CANCELED", "origClientOrderId": client_order_id}

    def rate_limit_snapshot(self):
        self.calls.append(("rate_limit_snapshot", None))
        return {"weight": 0}


@pytest.mark.asyncio
async def test_drill_refuses_mainnet_endpoint_and_missing_credentials(monkeypatch):
    monkeypatch.delenv("AITOS_TESTNET_API_KEY", raising=False)
    monkeypatch.delenv("AITOS_TESTNET_API_SECRET", raising=False)
    with pytest.raises(RuntimeError, match="AITOS_TESTNET_API_KEY"):
        await run_drill("BTCUSDT", adapter=_FakeAdapter(testnet=True))

    monkeypatch.setenv("AITOS_TESTNET_API_KEY", "test-only-key")
    monkeypatch.setenv("AITOS_TESTNET_API_SECRET", "test-only-secret")
    with pytest.raises(RuntimeError, match="non-testnet endpoint"):
        await run_drill("BTCUSDT", adapter=_FakeAdapter(testnet=False))


@pytest.mark.asyncio
async def test_drill_submits_only_non_marketable_limit_and_cancels(monkeypatch):
    monkeypatch.setenv("AITOS_TESTNET_API_KEY", "test-only-key")
    monkeypatch.setenv("AITOS_TESTNET_API_SECRET", "test-only-secret")
    adapter = _FakeAdapter()
    evidence = await run_drill("BTCUSDT", adapter=adapter)

    assert evidence["passed"] is True
    assert evidence["testnet_only"] is True
    assert evidence["no_market_orders"] is True
    request = adapter.placed_request
    assert request.order_type is SpotOrderType.LIMIT
    assert request.side is SpotOrderSide.BUY
    assert request.price > Decimal("50000")  # non-marketable buy
    assert request.time_in_force == "GTC"
    assert request.client_order_id.startswith("aitos-td-")
    assert [call[0] for call in adapter.calls] == [
        "sync_server_time",
        "exchange_info",
        "account",
        "ticker_24h",
        "place_order",
        "query_order",
        "cancel_order",
        "query_order",
        "rate_limit_snapshot",
    ]
