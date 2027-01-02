#!/usr/bin/env python3
"""Read-only authenticated Binance USD-M Futures Demo/Testnet preflight.

This preflight verifies the dedicated Futures demo credentials and authenticated
account inventory. It never submits, modifies, cancels, or sets leverage on an
order or account. Write-side order lifecycle acceptance requires a separate
explicitly approved test-order budget.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from aitos.execution.binance_executor import (  # noqa: E402
    TESTNET_URL,
    BinanceFuturesOrderExecutor,
)


def _credentials() -> tuple[str, str]:
    """Read only dedicated Futures Demo/Testnet credentials."""
    key = os.getenv("BINANCE_FUTURES_TESTNET_API_KEY", "").strip()
    secret = os.getenv("BINANCE_FUTURES_TESTNET_API_SECRET", "").strip()
    if not key or not secret:
        raise RuntimeError(
            "BINANCE_FUTURES_TESTNET_API_KEY and "
            "BINANCE_FUTURES_TESTNET_API_SECRET are required"
        )
    return key, secret


async def run_preflight(
    executor: BinanceFuturesOrderExecutor | Any | None = None,
) -> dict[str, Any]:
    """Verify authenticated read-only Futures account endpoints."""
    own_executor = executor is None
    if own_executor:
        key, secret = _credentials()
        executor = BinanceFuturesOrderExecutor(
            api_key=key,
            api_secret=secret,
            testnet=True,
        )

    if getattr(executor, "_base_url", None) != TESTNET_URL:
        raise RuntimeError("Refusing authenticated preflight against non-testnet URL")

    try:
        if own_executor:
            await executor.connect()

        position_mode = await executor.get_position_mode()
        positions = await executor.get_position_risk()
        open_orders = await executor.get_open_orders()
        open_algo_orders = await executor.get_open_algo_orders()
        equity = await executor.get_account_equity_decimal()

        if not isinstance(positions, list):
            raise RuntimeError("Futures position inventory is not a complete list")
        if not isinstance(open_orders, list):
            raise RuntimeError("Futures open-order inventory is not a complete list")
        if not isinstance(open_algo_orders, list):
            raise RuntimeError(
                "Futures conditional-order inventory is not a complete list"
            )
        if isinstance(equity, bool) or not isinstance(equity, (Decimal, int, float)):
            raise RuntimeError("Futures account equity response is invalid")

        open_positions = 0
        for row in positions:
            if not isinstance(row, dict):
                raise RuntimeError(
                    "Futures position inventory contains a malformed row"
                )
            try:
                amount = Decimal(str(row.get("positionAmt", "0")))
            except Exception as exc:
                raise RuntimeError("Futures position amount is invalid") from exc
            if not amount.is_finite():
                raise RuntimeError("Futures position amount is non-finite")
            if amount != 0:
                open_positions += 1

        return {
            "passed": True,
            "environment": "binance-usdm-demo-testnet",
            "endpoint": TESTNET_URL,
            "authenticated": True,
            "read_only": True,
            "write_operations": 0,
            "position_mode_hedge": bool(position_mode),
            "position_rows": len(positions),
            "open_positions": open_positions,
            "open_orders": len(open_orders),
            "open_conditional_orders": len(open_algo_orders),
            "account_equity_available": True,
        }
    finally:
        if own_executor:
            await executor.close()


async def _main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    try:
        evidence = await run_preflight()
    except Exception as exc:
        print(
            json.dumps(
                {
                    "passed": False,
                    "environment": "binance-usdm-demo-testnet",
                    "read_only": True,
                    "error_type": type(exc).__name__,
                    "error": str(exc)[:300],
                },
                indent=2,
                sort_keys=True,
            )
        )
        return 1
    print(json.dumps(evidence, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_main()))
