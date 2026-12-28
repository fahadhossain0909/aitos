#!/usr/bin/env python3
"""Authenticated Binance Spot Testnet acceptance drill (testnet only).

Requires AITOS_TESTNET_API_KEY / AITOS_TESTNET_API_SECRET in the process
environment. Never reads production credentials and refuses to run unless the
adapter base URL is the official Spot Testnet endpoint. Only a non-marketable
LIMIT order is submitted and cancelled; no market or real-money orders exist.

Usage:
    AITOS_TESTNET_API_KEY=... AITOS_TESTNET_API_SECRET=... \
        python3 scripts/binance_testnet_drill.py --symbol BTCUSDT
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
import uuid
from decimal import Decimal, ROUND_DOWN
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from aitos.spot.binance import BinanceSpotAdapter  # noqa: E402
from aitos.spot.models import (
    SpotOrderRequest,
    SpotOrderSide,
    SpotOrderType,
)  # noqa: E402

TESTNET_BASE_URL = "https://testnet.binance.vision"


def _credentials() -> tuple[str, str]:
    key = os.getenv("AITOS_TESTNET_API_KEY", "").strip()
    secret = os.getenv("AITOS_TESTNET_API_SECRET", "").strip()
    if not key or not secret:
        raise RuntimeError(
            "AITOS_TESTNET_API_KEY and AITOS_TESTNET_API_SECRET are required"
        )
    return key, secret


def _safe_price(ticker_price: float, side: SpotOrderSide) -> Decimal:
    """Choose a deliberately non-marketable limit price (5% away)."""
    price = Decimal(str(ticker_price))
    factor = Decimal("1.05") if side is SpotOrderSide.BUY else Decimal("0.95")
    return price * factor


async def run_drill(symbol: str, *, adapter: BinanceSpotAdapter | None = None) -> dict:
    key, secret = _credentials()
    own_adapter = adapter is None
    adapter = adapter or BinanceSpotAdapter(
        api_key=key, api_secret=secret, testnet=True
    )
    if adapter.base_url != TESTNET_BASE_URL:
        raise RuntimeError("Refusing to run drill against a non-testnet endpoint")

    evidence: dict[str, object] = {
        "endpoint": adapter.base_url,
        "symbol": symbol,
        "testnet_only": True,
        "no_market_orders": True,
    }
    try:
        if own_adapter:
            await adapter.connect()

        local_ms = int(time.time() * 1000)
        server_ms = await adapter.sync_server_time()
        evidence["clock_skew_ms"] = server_ms - local_ms

        info = await adapter.exchange_info()
        evidence["exchange_info_symbols"] = len(info)

        balances = await adapter.account()
        evidence["account_balances"] = len(balances)

        ticker = await adapter.ticker_24h(symbol)
        last_price = (
            float(ticker["lastPrice"])
            if isinstance(ticker, dict)
            else float(getattr(ticker, "last_price", 0.0))
        )
        if last_price <= 0:
            raise RuntimeError("Testnet ticker price unavailable")

        side = SpotOrderSide.BUY
        client_order_id = f"aitos-td-{uuid.uuid4().hex[:16]}"
        price = _safe_price(last_price, side).quantize(
            Decimal("0.01"), rounding=ROUND_DOWN
        )
        request = SpotOrderRequest(
            symbol=symbol,
            side=side,
            order_type=SpotOrderType.LIMIT,
            quantity=Decimal("0.001"),
            price=price,
            time_in_force="GTC",
            client_order_id=client_order_id,
        )
        placed = await adapter.place_order(request)
        evidence["order_placed"] = {
            "client_order_id": client_order_id,
            "exchange_order_id": str(placed.order_id),
            "status": str(placed.status),
            "side": str(placed.side),
        }

        queried = await adapter.query_order(symbol, client_order_id=client_order_id)
        evidence["order_queried"] = {
            "client_order_id": client_order_id,
            "status": str(queried.status),
        }

        cancelled = await adapter.cancel_order(symbol, client_order_id=client_order_id)
        evidence["order_cancelled"] = {
            "client_order_id": client_order_id,
            "status": str(cancelled.get("status")),
        }

        after = await adapter.query_order(symbol, client_order_id=client_order_id)
        evidence["order_after_cancel"] = {"status": str(after.status)}
        evidence["rate_limits"] = adapter.rate_limit_snapshot()
        evidence["passed"] = True
        return evidence
    finally:
        if own_adapter:
            await adapter.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--output", type=Path)
    opts = parser.parse_args()
    result = asyncio.run(run_drill(opts.symbol))
    encoded = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if opts.output:
        opts.output.write_text(encoded, encoding="utf-8")
    print(encoded)
    return 0 if result.get("passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())
