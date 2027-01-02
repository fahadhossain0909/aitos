"""Safety tests for the read-only Binance USD-M Futures Testnet preflight."""

from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from aitos.execution.binance_executor import TESTNET_URL  # noqa: E402
from scripts.binance_futures_testnet_preflight import (  # noqa: E402
    _credentials,
    run_preflight,
)


class _FakeExecutor:
    def __init__(self, *, testnet: bool = True):
        self._base_url = TESTNET_URL if testnet else "https://fapi.binance.com"
        self.calls: list[str] = []

    async def get_position_mode(self):
        self.calls.append("get_position_mode")
        return False

    async def get_position_risk(self):
        self.calls.append("get_position_risk")
        return [
            {"symbol": "BTCUSDT", "positionAmt": "0"},
            {"symbol": "ETHUSDT", "positionAmt": "0.02"},
        ]

    async def get_open_orders(self):
        self.calls.append("get_open_orders")
        return []

    async def get_open_algo_orders(self):
        self.calls.append("get_open_algo_orders")
        return []

    async def get_account_equity_decimal(self):
        self.calls.append("get_account_equity_decimal")
        return Decimal("1000.00")


def test_credentials_are_testnet_specific(monkeypatch):
    monkeypatch.delenv("BINANCE_FUTURES_TESTNET_API_KEY", raising=False)
    monkeypatch.delenv("BINANCE_FUTURES_TESTNET_API_SECRET", raising=False)
    monkeypatch.setenv("BINANCE_API_KEY", "mainnet-key")
    monkeypatch.setenv("BINANCE_API_SECRET", "mainnet-secret")
    with pytest.raises(RuntimeError, match="BINANCE_FUTURES_TESTNET_API_KEY"):
        _credentials()


@pytest.mark.asyncio
async def test_preflight_refuses_mainnet_endpoint():
    with pytest.raises(RuntimeError, match="non-testnet URL"):
        await run_preflight(_FakeExecutor(testnet=False))


@pytest.mark.asyncio
async def test_preflight_reads_account_inventory_without_write_operations():
    executor = _FakeExecutor()
    evidence = await run_preflight(executor)

    assert evidence == {
        "passed": True,
        "environment": "binance-usdm-demo-testnet",
        "endpoint": TESTNET_URL,
        "authenticated": True,
        "read_only": True,
        "write_operations": 0,
        "position_mode_hedge": False,
        "position_rows": 2,
        "open_positions": 1,
        "open_orders": 0,
        "open_conditional_orders": 0,
        "account_equity_available": True,
    }
    assert executor.calls == [
        "get_position_mode",
        "get_position_risk",
        "get_open_orders",
        "get_open_algo_orders",
        "get_account_equity_decimal",
    ]


@pytest.mark.asyncio
async def test_preflight_rejects_malformed_position_inventory():
    class _MalformedExecutor(_FakeExecutor):
        async def get_position_risk(self):
            self.calls.append("get_position_risk")
            return [{"symbol": "BTCUSDT", "positionAmt": "NaN"}]

    with pytest.raises(RuntimeError, match="non-finite"):
        await run_preflight(_MalformedExecutor())
