"""Order execution abstraction.

Live order placement against Binance (or any venue) is intentionally out
of scope for this module — per the AI Constitution, any production
trading action must clear ``AIKernel.enforce_governance`` first, and a
live executor is its own security-sensitive piece of work (API key
handling, order validation, retry/idempotency semantics) that deserves a
dedicated phase rather than being bolted onto the lifecycle state machine.

``SimulatedOrderExecutor`` (paper trading / sandbox agents, spec's
"sandbox only" weight tier) fills instantly at the requested price so the
rest of the Trade Lifecycle can be built and tested against a real
interface today.
"""

from __future__ import annotations

import math
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any

from aitos.models.trade import TradeSide


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class OrderRequest:
    symbol: str
    side: TradeSide
    quantity: float
    reference_price: float
    order_type: str = "MARKET"
    client_order_id: str | None = None
    # Executors must fail closed if venue reduce-only semantics are unavailable.
    reduce_only: bool = False
    # Durable ownership hint for recovering an accepted protective order after a crash.
    owner_trade_id: str | None = None
    # Bounded domain context for post-crash Trade reconstruction.
    execution_context: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OrderResult:
    order_id: str
    symbol: str
    side: TradeSide
    filled_quantity: float
    fill_price: float
    filled_at: str = field(default_factory=_utc_now_iso)
    success: bool = True
    error: str | None = None
    client_order_id: str | None = None


class OrderExecutor(ABC):
    @abstractmethod
    async def submit_order(self, request: OrderRequest) -> OrderResult: ...

    @property
    def requires_exchange_execution(self) -> bool:
        """Live positions must be reduced at the venue, never by local PnL alone."""
        return False

    @property
    def intent_store(self):
        """Durable venue intent journal, when the adapter provides one."""
        return None

    def has_unresolved_orders(self, symbol: str | None = None) -> bool:
        return False

    def acknowledge_execution(self, client_order_id: str, trade_id: str) -> None:
        """Called only after durable lifecycle application, where supported."""

    def acknowledge_protection(self, result: OrderResult, trade_id: str) -> None:
        """Only acknowledge accepted protection after its ID is durably owned."""
        if result.client_order_id:
            self.acknowledge_execution(result.client_order_id, trade_id)

    async def get_order_status(self, symbol: str, order_id: str) -> dict | None:
        """Return authoritative venue order state, or None when unsupported."""
        return None

    async def get_order_by_client_id(
        self, symbol: str, client_order_id: str
    ) -> dict | None:
        """Look up an order by client id after an ambiguous submission."""
        return None

    @property
    def supports_exchange_side_stops(self) -> bool:
        """Whether this executor can place resting stop/take-profit orders
        on the exchange itself (vs. the Trade Lifecycle only monitoring
        virtually via ``update_price``). ``False`` by default — override in
        executors that actually support it (e.g. ``BinanceFuturesOrderExecutor``)."""
        return False

    async def place_stop_loss_order(
        self,
        symbol: str,
        side: TradeSide,
        quantity: float,
        stop_price: float,
        *,
        owner_trade_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderResult:
        raise NotImplementedError(
            f"{type(self).__name__} does not support exchange-side stop orders"
        )

    async def place_take_profit_order(
        self,
        symbol: str,
        side: TradeSide,
        quantity: float,
        take_profit_price: float,
        *,
        owner_trade_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderResult:
        raise NotImplementedError(
            f"{type(self).__name__} does not support exchange-side take-profit orders"
        )

    async def cancel_resting_order(self, symbol: str, order_id: str) -> None:
        raise NotImplementedError(
            f"{type(self).__name__} does not support cancelling resting orders"
        )

    async def get_resting_order_status(self, symbol: str, order_id: str) -> str | None:
        """Return the exchange's status string for a resting order (e.g.
        'FILLED', 'NEW', 'CANCELED'), or ``None`` if not supported."""
        return None


class SimulatedOrderExecutor(OrderExecutor):
    """Paper executor with optional PostgreSQL-backed execution intents."""

    def __init__(
        self,
        slippage_bps: float = 0.0,
        *,
        execution_scope: str = "paper:default",
    ) -> None:
        if not math.isfinite(float(slippage_bps)) or slippage_bps < 0:
            raise ValueError("slippage_bps must be finite and non-negative")
        if not isinstance(execution_scope, str) or not execution_scope.strip():
            raise ValueError("paper execution scope must be non-empty")
        self._slippage_bps = float(slippage_bps)
        self._execution_scope = execution_scope.strip()
        self._order_counter = 0
        self._orders: dict[str, dict] = {}
        self._client_orders: dict[str, str] = {}
        self._canonical_intent_store: Any | None = None
        self._pending_execution: dict[str, str] = {}

    @property
    def execution_scope(self) -> str:
        return self._execution_scope

    @property
    def intent_store(self):
        return self._canonical_intent_store

    @property
    def canonical_intent_store(self):
        return self._canonical_intent_store

    def bind_postgres_intent_store(self, store: Any) -> None:
        if not callable(getattr(store, "begin", None)) or not callable(
            getattr(store, "record_result", None)
        ):
            raise TypeError("PostgreSQL canonical execution-intent store is required")
        if getattr(store, "scope", None) != self.execution_scope:
            raise ValueError("PostgreSQL intent scope differs from paper account scope")
        self._canonical_intent_store = store

    async def refresh_canonical_intent_cache(self) -> dict[str, int]:
        if self._canonical_intent_store is None:
            return {"unresolved": 0}
        rows = await self._canonical_intent_store.unresolved()
        self._pending_execution = {
            str(row["client_id"]): str(row["symbol"]) for row in rows
        }
        return {"unresolved": len(rows)}

    def has_unresolved_orders(self, symbol: str | None = None) -> bool:
        return any(
            symbol is None or pending_symbol == symbol
            for pending_symbol in self._pending_execution.values()
        )

    async def reconcile_pending_orders(self) -> dict[str, Any]:
        """Void interrupted, unfilled simulation intents; leave confirmed fills fenced."""
        if self._canonical_intent_store is None:
            return {
                "unlinked_acknowledged": 0,
                "pending": 0,
                "filled_unlinked": [],
                "terminal_unfilled": [],
                "unresolved": 0,
                "rejected": 0,
            }
        rows = await self._canonical_intent_store.unresolved()
        rejected = 0
        unresolved: list[str] = []
        for row in rows:
            client_id = str(row["client_id"])
            if str(row["state"]).upper() != "SUBMITTING":
                unresolved.append(client_id)
                continue
            result = {
                "order_id": f"sim-{client_id}",
                "symbol": str(row["symbol"]),
                "side": str(row["side"]),
                "filled_quantity": "0",
                "fill_price": "0",
                "filled_at": _utc_now_iso(),
                "success": False,
                "error": "paper process interrupted before durable simulated fill result",
            }
            await self._canonical_intent_store.transition(
                client_id,
                expected_revision=int(row["revision"]),
                expected_state="SUBMITTING",
                new_state="REJECTED",
                result=result,
            )
            rejected += 1
        remaining = await self._canonical_intent_store.unresolved()
        self._pending_execution = {
            str(row["client_id"]): str(row["symbol"]) for row in remaining
        }
        unresolved.extend(
            str(row["client_id"])
            for row in remaining
            if str(row["client_id"]) not in unresolved
        )
        return {
            "unlinked_acknowledged": 0,
            "pending": len(remaining),
            "filled_unlinked": [],
            "terminal_unfilled": [],
            "unresolved": len(remaining),
            "rejected": rejected,
        }

    async def acknowledge_execution_async(
        self, client_order_id: str, trade_id: str
    ) -> None:
        if self._canonical_intent_store is None:
            # Preserve executor-specific synchronous acknowledgement hooks.
            # Live/test adapters may subclass the paper executor to observe or
            # persist acknowledgement without binding a PostgreSQL intent store.
            self.acknowledge_execution(client_order_id, trade_id)
            self._pending_execution.pop(client_order_id, None)
            return
        row = await self._canonical_intent_store.get(client_order_id)
        if row is not None and row["state"] in {"CONFIRMED", "PROTECTED"}:
            row = await self._canonical_intent_store.mark_applied(
                client_order_id, trade_id
            )
        if (
            row is None
            or row["state"] not in {"APPLIED", "TERMINAL"}
            or row.get("trade_id") != trade_id
        ):
            raise RuntimeError(
                "paper execution intent is not atomically applied to its trade"
            )
        self._pending_execution.pop(client_order_id, None)

    @staticmethod
    def _result_from_intent(
        row: dict[str, Any], request: OrderRequest, client_id: str
    ) -> OrderResult:
        raw = row.get("result")
        if not isinstance(raw, dict):
            raise RuntimeError("durable paper execution intent has no result evidence")
        try:
            return OrderResult(
                order_id=str(raw["order_id"]),
                symbol=str(raw["symbol"]),
                side=TradeSide(str(raw["side"])),
                filled_quantity=float(raw["filled_quantity"]),
                fill_price=float(raw["fill_price"]),
                filled_at=str(raw.get("filled_at") or _utc_now_iso()),
                success=bool(raw["success"]),
                error=raw.get("error"),
                client_order_id=client_id,
            )
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise RuntimeError("durable paper execution result is malformed") from exc

    async def submit_order(self, request: OrderRequest) -> OrderResult:
        quantity = float(request.quantity)
        reference_price = float(request.reference_price)
        if (
            not math.isfinite(quantity)
            or not math.isfinite(reference_price)
            or quantity <= 0
            or reference_price <= 0
        ):
            raise ValueError(
                "paper order quantity and reference price must be positive"
            )

        store = self._canonical_intent_store
        client_id = request.client_order_id
        if store is not None:
            client_id = client_id or f"aitos-paper-{uuid.uuid4().hex}"
            if request.client_order_id != client_id:
                request = replace(request, client_order_id=client_id)
            intent_request = {
                "client_order_id": client_id,
                "symbol": request.symbol,
                "side": request.side.value,
                "quantity": str(quantity),
                "reference_price": str(reference_price),
                "order_type": request.order_type,
                "reduce_only": request.reduce_only,
                "owner_trade_id": request.owner_trade_id,
                "execution_context": dict(request.execution_context or {}),
            }
            from aitos.execution.postgres_oms import OMSConflict

            try:
                await store.begin(intent_request)
            except OMSConflict as exc:
                if "execution intent already exists" not in str(exc):
                    raise
                existing = await store.get(client_id)
                if existing is None:
                    raise
                state = str(existing.get("state", "")).upper()
                if state in {"CONFIRMED", "APPLIED", "REJECTED"}:
                    return self._result_from_intent(existing, request, client_id)
                raise RuntimeError(
                    "paper execution intent is unresolved; refusing duplicate simulation"
                ) from exc
            self._pending_execution[client_id] = request.symbol

        self._order_counter += 1
        slippage_factor = 1 + (self._slippage_bps / 10_000) * (
            1 if request.side == TradeSide.LONG else -1
        )
        fill_price = round(reference_price * slippage_factor, 8)
        order_id = (
            f"sim-{client_id}" if store is not None else f"sim-{self._order_counter}"
        )
        result = OrderResult(
            order_id=order_id,
            symbol=request.symbol,
            side=request.side,
            filled_quantity=quantity,
            fill_price=fill_price,
            client_order_id=client_id,
        )
        status = {
            "orderId": order_id,
            "clientOrderId": client_id,
            "symbol": request.symbol,
            "side": (
                "SELL"
                if request.reduce_only and request.side == TradeSide.LONG
                else (
                    "BUY"
                    if request.reduce_only
                    else "BUY" if request.side == TradeSide.LONG else "SELL"
                )
            ),
            "status": "FILLED",
            "executedQty": str(quantity),
            "avgPrice": str(result.fill_price),
            "reduceOnly": request.reduce_only,
        }
        self._orders[order_id] = status
        if client_id:
            self._client_orders[client_id] = order_id
        if store is not None:
            await store.record_result(
                client_id,
                {
                    "order_id": order_id,
                    "symbol": request.symbol,
                    "side": request.side.value,
                    "filled_quantity": str(quantity),
                    "fill_price": str(result.fill_price),
                    "filled_at": result.filled_at,
                    "success": True,
                    "error": None,
                },
            )
        return result

    async def get_order_status(self, symbol: str, order_id: str) -> dict | None:
        return self._orders.get(order_id)

    async def get_order_by_client_id(
        self, symbol: str, client_order_id: str
    ) -> dict | None:
        order_id = self._client_orders.get(client_order_id)
        if order_id:
            return self._orders.get(order_id)
        if self._canonical_intent_store is None:
            return None
        row = await self._canonical_intent_store.get(client_order_id)
        if row is None or not isinstance(row.get("result"), dict):
            return None
        result = row["result"]
        request = row.get("request") or {}
        return {
            "orderId": str(result.get("order_id", "")),
            "clientOrderId": client_order_id,
            "symbol": str(row.get("symbol", symbol)),
            "side": ("BUY" if str(row.get("side", "")).lower() == "long" else "SELL"),
            "status": (
                "FILLED"
                if str(row.get("state", "")).upper() in {"CONFIRMED", "APPLIED"}
                and bool(result.get("success"))
                else "REJECTED"
            ),
            "executedQty": str(result.get("filled_quantity", "0")),
            "avgPrice": str(result.get("fill_price", "0")),
            "reduceOnly": bool(request.get("reduce_only", False)),
        }
