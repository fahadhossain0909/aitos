from __future__ import annotations

import pytest

from aitos.execution.order_executor import OrderRequest, SimulatedOrderExecutor
from aitos.execution.postgres_oms import OMSConflict
from aitos.models.trade import TradeSide


class FakeCanonicalIntentStore:
    scope = "paper:default"

    def __init__(self) -> None:
        self.rows: dict[str, dict] = {}

    async def begin(self, request: dict) -> dict:
        client_id = str(request["client_order_id"])
        if client_id in self.rows:
            raise OMSConflict(
                "execution intent already exists; reconcile, do not resubmit"
            )
        row = {
            "client_id": client_id,
            "scope": self.scope,
            "symbol": request["symbol"],
            "side": request["side"],
            "state": "SUBMITTING",
            "revision": 1,
            "request": dict(request),
            "result": None,
            "trade_id": None,
        }
        self.rows[client_id] = row
        return dict(row)

    async def record_result(self, client_id: str, result: dict) -> dict:
        row = self.rows[client_id]
        row["state"] = "CONFIRMED" if result["success"] else "REJECTED"
        row["result"] = dict(result)
        row["revision"] += 1
        return dict(row)

    async def get(self, client_id: str) -> dict | None:
        row = self.rows.get(client_id)
        return dict(row) if row is not None else None

    async def unresolved(self) -> list[dict]:
        return [
            dict(row)
            for row in self.rows.values()
            if row["state"] in {"SUBMITTING", "CONFIRMED", "PROTECTED"}
        ]

    async def transition(
        self,
        client_id: str,
        *,
        expected_revision: int,
        expected_state: str,
        new_state: str,
        result: dict,
    ) -> dict:
        row = self.rows[client_id]
        assert row["revision"] == expected_revision
        assert row["state"] == expected_state
        row["state"] = new_state
        row["result"] = dict(result)
        row["revision"] += 1
        return dict(row)

    async def mark_applied(self, client_id: str, trade_id: str) -> dict:
        row = self.rows[client_id]
        row["state"] = "APPLIED"
        row["trade_id"] = trade_id
        row["revision"] += 1
        return dict(row)

    async def assert_ready(self) -> None:
        if await self.unresolved():
            raise RuntimeError("unresolved canonical execution intents")


def _request(client_order_id: str = "aitos-entry-test-trade") -> OrderRequest:
    return OrderRequest(
        symbol="BTCUSDT",
        side=TradeSide.LONG,
        quantity=0.01,
        reference_price=100_000.0,
        client_order_id=client_order_id,
        owner_trade_id="test-trade",
        execution_context={"source": "paper-test"},
    )


@pytest.mark.asyncio
async def test_simulated_executor_persists_and_acknowledges_canonical_intent():
    store = FakeCanonicalIntentStore()
    executor = SimulatedOrderExecutor(execution_scope=store.scope)
    executor.bind_postgres_intent_store(store)

    result = await executor.submit_order(_request())

    assert result.success is True
    assert result.client_order_id == "aitos-entry-test-trade"
    row = await store.get(result.client_order_id)
    assert row is not None
    assert row["state"] == "CONFIRMED"
    assert row["result"]["order_id"] == result.order_id
    assert executor.has_unresolved_orders("BTCUSDT") is True

    await store.mark_applied(result.client_order_id, "test-trade")
    await executor.acknowledge_execution_async(result.client_order_id, "test-trade")
    assert executor.has_unresolved_orders("BTCUSDT") is False


@pytest.mark.asyncio
async def test_simulated_executor_reuses_existing_confirmed_result_without_refill():
    store = FakeCanonicalIntentStore()
    executor = SimulatedOrderExecutor(execution_scope=store.scope)
    executor.bind_postgres_intent_store(store)
    request = _request()

    first = await executor.submit_order(request)
    second = await executor.submit_order(request)

    assert second.order_id == first.order_id
    assert second.fill_price == first.fill_price
    assert executor._order_counter == 1
    assert len(store.rows) == 1


@pytest.mark.asyncio
async def test_reconciliation_rejects_interrupted_submitting_intent():
    store = FakeCanonicalIntentStore()
    store.rows["interrupted"] = {
        "client_id": "interrupted",
        "scope": store.scope,
        "symbol": "ETHUSDT",
        "side": "long",
        "state": "SUBMITTING",
        "revision": 3,
        "request": {},
        "result": None,
        "trade_id": None,
    }
    executor = SimulatedOrderExecutor(execution_scope=store.scope)
    executor.bind_postgres_intent_store(store)

    result = await executor.reconcile_pending_orders()

    row = await store.get("interrupted")
    assert row is not None
    assert row["state"] == "REJECTED"
    assert row["result"]["success"] is False
    assert result["rejected"] == 1
    assert result["unresolved"] == 0
    assert executor.has_unresolved_orders() is False


@pytest.mark.asyncio
async def test_confirmed_unapplied_intent_remains_fenced():
    store = FakeCanonicalIntentStore()
    store.rows["confirmed"] = {
        "client_id": "confirmed",
        "scope": store.scope,
        "symbol": "BTCUSDT",
        "side": "long",
        "state": "CONFIRMED",
        "revision": 2,
        "request": {},
        "result": {
            "order_id": "sim-confirmed",
            "symbol": "BTCUSDT",
            "side": "long",
            "filled_quantity": "0.01",
            "fill_price": "100000",
            "filled_at": "2027-01-01T00:00:00+00:00",
            "success": True,
            "error": None,
        },
        "trade_id": None,
    }
    executor = SimulatedOrderExecutor(execution_scope=store.scope)
    executor.bind_postgres_intent_store(store)

    result = await executor.reconcile_pending_orders()

    assert result["unresolved"] == 1
    assert executor.has_unresolved_orders("BTCUSDT") is True
    with pytest.raises(RuntimeError, match="unresolved canonical"):
        await store.assert_ready()


def test_simulated_executor_rejects_mismatched_postgres_scope():
    executor = SimulatedOrderExecutor(execution_scope="paper:default")
    store = FakeCanonicalIntentStore()
    store.scope = "paper:other"

    with pytest.raises(ValueError, match="scope differs"):
        executor.bind_postgres_intent_store(store)


@pytest.mark.asyncio
async def test_async_acknowledgement_preserves_sync_executor_hook_without_store():
    class RecordingExecutor(SimulatedOrderExecutor):
        def __init__(self):
            super().__init__()
            self.acknowledged = []

        def acknowledge_execution(self, client_order_id, trade_id):
            self.acknowledged.append((client_order_id, trade_id))

    executor = RecordingExecutor()

    await executor.acknowledge_execution_async("client-123", "trade-456")

    assert executor.acknowledged == [("client-123", "trade-456")]
