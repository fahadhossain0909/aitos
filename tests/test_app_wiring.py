"""Application composition tests.

Tests calling initialize_all with the default DecisionJournalRepository use a
real ClickHouse service and are explicitly marked integration. Fake exchange
and Redis fixtures do not make those database writes unit tests. Full CI still
runs them; local `-m 'not integration'` intentionally excludes service IO.
See test_app_subscription_ownership.py for database-free route contracts.
"""

import asyncio
from datetime import datetime, timezone

import pytest

from aitos.app import (
    LivePortfolioTracker,
    PaperPortfolioTracker,
    _record_kernel_gate_decision,
    build_system,
    initialize_all,
    run_scan_and_trade_cycle,
    shutdown_all,
)
from aitos.execution.order_executor import SimulatedOrderExecutor
from aitos.intelligence import capital_runtime
from aitos.intelligence.scanner import ScanCandidate
from aitos.markets.contracts import AssetClass, Instrument
from aitos.markets.engine import CrossMarketIntelligenceEngine
from aitos.markets.instrument_master import InstrumentMaster
from aitos.markets.shadow_consumer import MarketDataShadowConsumer
from aitos.models.trade import Trade, TradeLifecycleState, TradeSide
from tests.test_scanner import FakeScannerExchange


@pytest.fixture(autouse=True)
def isolate_app_wiring_capital_ledger(tmp_path, monkeypatch):
    monkeypatch.setattr(
        capital_runtime,
        "get_model_data_dir",
        lambda: tmp_path,
    )


@pytest.mark.asyncio
async def test_kernel_gate_funnel_records_accepted_short_candidate():
    from types import SimpleNamespace

    events = []

    class Scanner:
        async def _record_funnel(self, **event):
            events.append(event)

    candidate = SimpleNamespace(
        symbol="ETHUSDT",
        direction=TradeSide.SHORT,
        composite_score=91.0,
        trace_id="kernel-gate-short-accepted",
    )
    decision = SimpleNamespace(direction="short", confidence=0.91)

    direction_matches, confidence_passes, details = (
        await _record_kernel_gate_decision(Scanner(), candidate, decision, 0.6)
    )

    assert direction_matches is True
    assert confidence_passes is True
    assert details["candidate_direction"] == "short"
    assert events == [
        {
            "symbol": "ETHUSDT",
            "side": "SHORT",
            "stage": "kernel_gate",
            "accepted": True,
            "reason": "kernel_direction_and_confidence_accepted",
            "details": details,
        }
    ]


@pytest.mark.asyncio
async def test_kernel_gate_funnel_records_direction_and_confidence_rejection():
    from types import SimpleNamespace

    events = []

    class Scanner:
        async def _record_funnel(self, **event):
            events.append(event)

    candidate = SimpleNamespace(
        symbol="ETHUSDT",
        direction=TradeSide.SHORT,
        composite_score=68.0,
        trace_id="kernel-gate-short-rejected",
    )
    decision = SimpleNamespace(direction="neutral", confidence=0.55)

    direction_matches, confidence_passes, details = (
        await _record_kernel_gate_decision(Scanner(), candidate, decision, 0.6)
    )

    assert direction_matches is False
    assert confidence_passes is False
    assert details["kernel_direction"] == "neutral"
    assert events[0]["stage"] == "kernel_gate"
    assert events[0]["accepted"] is False
    assert (
        events[0]["reason"]
        == "kernel_direction_mismatch,kernel_confidence_below_minimum"
    )


@pytest.mark.asyncio
async def test_live_portfolio_tracker_prefers_total_margin_equity():
    class EquityAwareExecutor:
        async def get_account_equity(self, asset):
            assert asset == "USDT"
            return 1_250.0

        async def get_account_balance(self, asset):
            return 200.0

    tracker = LivePortfolioTracker(EquityAwareExecutor())

    assert await tracker.refresh_equity() == 1_250.0
    assert tracker._last_known_equity_usd == 1_250.0


async def _wait_for(predicate, timeout=3.0, interval=0.05):
    elapsed = 0.0
    while elapsed < timeout:
        if predicate():
            return True
        await asyncio.sleep(interval)
        elapsed += interval
    return False


async def _seed_live_universe(components):
    """Provide fresh ticker context required by the fail-closed live scanner."""
    from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource

    universe = components.data_ingestion._universe_market_context
    now = datetime.now(timezone.utc)
    for symbol in components.scanner._symbols:
        quote_volume = 1e9 if symbol == "BTCUSDT" else 1e8
        await universe.on_ticker(
            MarketEvent(
                event_type=MarketEventType.TICKER,
                exchange="binance",
                venue="binance",
                market="usd_m_futures",
                market_type="futures",
                symbol=symbol,
                instrument_id=symbol,
                event_time=now,
                source=MarketSource.WEBSOCKET,
                payload={
                    "c": "100",
                    "P": "2",
                    "q": str(quote_volume),
                    "n": "1000",
                    "h": "105",
                    "l": "95",
                    "b": "99.9",
                    "a": "100.1",
                },
            )
        )


@pytest.mark.asyncio
async def test_build_system_wires_all_core_modules(event_bus):
    exchange = FakeScannerExchange()
    executor = SimulatedOrderExecutor()
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=executor,
        symbols=["BTCUSDT", "ETHUSDT"],
        min_score_threshold=0.0,
    )

    assert components.kernel is not None
    assert components.risk_engine is not None
    assert components.scanner is not None
    assert components.trade_lifecycle is not None
    assert components.journal is not None
    assert components.rl_feedback is not None
    assert components.ml_feedback is not None
    assert components.attention_explainer is not None
    assert components.attention_feedback is not None
    # SimulatedOrderExecutor doesn't support exchange-side stops -> no reconciliation scheduler
    assert components.reconciliation is None
    # no graph_driver passed -> no knowledge graph components
    assert components.knowledge_graph is None
    assert components.correlation_updater is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_initialize_all_and_shutdown_all_completes_cleanly(event_bus):
    exchange = FakeScannerExchange()
    executor = SimulatedOrderExecutor()
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=executor,
        symbols=["BTCUSDT"],
        min_score_threshold=0.0,
    )

    await initialize_all(components)

    for module in components.all_modules():
        health = await module.health_check()
        assert health.status.value in ("healthy", "degraded")

    await shutdown_all(components)
    assert exchange.closed is True


@pytest.mark.integration
@pytest.mark.asyncio
async def test_scan_and_trade_cycle_opens_a_position_for_the_trending_symbol(event_bus):
    exchange = (
        FakeScannerExchange()
    )  # BTCUSDT trends, ETHUSDT is choppy (per test_scanner.py's fixture)
    executor = SimulatedOrderExecutor()
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=executor,
        symbols=["BTCUSDT", "ETHUSDT"],
        min_score_threshold=0.0,
    )
    await initialize_all(components)
    await _seed_live_universe(components)
    tracker = PaperPortfolioTracker(starting_equity_usd=10_000.0)

    submitted = await run_scan_and_trade_cycle(components, tracker)

    assert submitted == 1
    open_trades = components.trade_lifecycle.get_open_trades()
    assert len(open_trades) == 1
    assert open_trades[0].symbol == "BTCUSDT"

    await shutdown_all(components)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_scan_and_trade_cycle_does_not_duplicate_an_already_open_symbol(
    event_bus,
):
    exchange = FakeScannerExchange()
    executor = SimulatedOrderExecutor()
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=executor,
        symbols=["BTCUSDT"],
        min_score_threshold=0.0,
    )
    await initialize_all(components)
    await _seed_live_universe(components)
    tracker = PaperPortfolioTracker(starting_equity_usd=10_000.0)

    # Exercise the real candidate batch once, then replay the exact same
    # immutable candidate snapshot. The second cycle is specifically testing
    # the open-symbol guard, not a second market-data ingestion pass (which
    # can block on unrelated feed/backfill work in slower Python 3.10 CI).
    original_iter = components.scanner.iter_candidate_batches
    captured_batches = []

    async def capture_batches():
        async for batch in original_iter():
            snapshot = list(batch)
            captured_batches.append(snapshot)
            yield snapshot

    components.scanner.iter_candidate_batches = capture_batches
    try:
        await asyncio.wait_for(
            run_scan_and_trade_cycle(components, tracker), timeout=30.0
        )
        assert (
            captured_batches
        ), "first scan must produce a deterministic candidate batch"

        async def replay_batches():
            for batch in captured_batches:
                yield list(batch)

        components.scanner.iter_candidate_batches = replay_batches
        second_round_submitted = await asyncio.wait_for(
            run_scan_and_trade_cycle(components, tracker), timeout=10.0
        )

        assert second_round_submitted == 0
        assert len(components.trade_lifecycle.get_open_trades()) == 1
    finally:
        await asyncio.wait_for(shutdown_all(components), timeout=15.0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_price_feed_subscription_auto_updates_open_trades(event_bus):
    """The app-owned EventBus subscription drives the lifecycle price check.

    Seed one deterministic open position directly so this wiring test does not
    depend on scanner history ingestion, websocket startup, or unrelated market
    backlog. The only price update is delivered through the real EventBus.
    """
    exchange = FakeScannerExchange()
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=SimulatedOrderExecutor(),
        symbols=["BTCUSDT"],
        min_score_threshold=0.0,
    )
    await initialize_all(components)

    trade = Trade(
        trade_id="price-feed-subscription",
        symbol="BTCUSDT",
        side=TradeSide.LONG,
        entry_price=100.0,
        quantity=1.0,
        leverage=1.0,
        position_size_usd=100.0,
        risk_amount_usd=5.0,
        strategy_id="subscription-test",
        agent_consensus={},
        explanation="deterministic market-event subscription test",
        sl_price=95.0,
        tp_price=110.0,
        take_profit_levels=[110.0],
        state=TradeLifecycleState.POSITION_OPENED,
        entry_time=datetime.now(timezone.utc).isoformat(),
    )
    components.trade_lifecycle._open_trades[trade.trade_id] = trade

    try:
        from aitos.core.contracts import Event

        await asyncio.wait_for(
            event_bus.publish(
                Event(
                    topic=f"market.kline.{trade.symbol}.15m",
                    payload={"symbol": trade.symbol, "close": 94.0},
                    source_module="test",
                )
            ),
            timeout=5.0,
        )

        closed = await _wait_for(
            lambda: len(components.trade_lifecycle.get_open_trades()) == 0,
            timeout=5.0,
        )
        assert closed is True
        assert (
            components.trade_lifecycle.get_closed_trades()[0].exit_reason
            == "sl_triggered"
        )
    finally:
        await asyncio.wait_for(shutdown_all(components), timeout=10.0)


def test_paper_portfolio_tracker_computes_equity_from_closed_trades():
    tracker = PaperPortfolioTracker(starting_equity_usd=10_000.0)
    now = datetime.now(timezone.utc).isoformat()

    class FakeLifecycle:
        def get_closed_trades(self):
            return [
                Trade(
                    trade_id="t1",
                    symbol="BTCUSDT",
                    side=TradeSide.LONG,
                    entry_price=100.0,
                    quantity=1.0,
                    leverage=5.0,
                    position_size_usd=1000.0,
                    risk_amount_usd=100.0,
                    strategy_id="s",
                    agent_consensus={},
                    explanation="",
                    sl_price=98.0,
                    tp_price=104.0,
                    state=TradeLifecycleState.POSITION_CLOSED,
                    entry_time=now,
                    pnl=250.0,
                    pnl_percent=25.0,
                    exit_time=now,
                )
            ]

        def get_open_trades(self):
            return []

    portfolio = tracker.build_portfolio_state(FakeLifecycle())
    assert portfolio.equity_usd == 10_250.0
    assert portfolio.current_drawdown_pct == 0.0


def test_paper_portfolio_tracker_tracks_drawdown_from_peak():
    tracker = PaperPortfolioTracker(starting_equity_usd=10_000.0)
    now = datetime.now(timezone.utc).isoformat()

    def make_trade(trade_id, pnl):
        return Trade(
            trade_id=trade_id,
            symbol="BTCUSDT",
            side=TradeSide.LONG,
            entry_price=100.0,
            quantity=1.0,
            leverage=5.0,
            position_size_usd=1000.0,
            risk_amount_usd=100.0,
            strategy_id="s",
            agent_consensus={},
            explanation="",
            sl_price=98.0,
            tp_price=104.0,
            state=TradeLifecycleState.POSITION_CLOSED,
            entry_time=now,
            pnl=pnl,
            pnl_percent=pnl / 10,
            exit_time=now,
        )

    class FakeLifecycle:
        def __init__(self, trades):
            self._trades = trades

        def get_closed_trades(self):
            return self._trades

        def get_open_trades(self):
            return []

    # First: up to 10,500 (new peak). Then: back down to 10,000 -> 500/10,500 drawdown.
    tracker.build_portfolio_state(FakeLifecycle([make_trade("t1", 500.0)]))
    portfolio = tracker.build_portfolio_state(
        FakeLifecycle([make_trade("t1", 500.0), make_trade("t2", -500.0)])
    )

    assert portfolio.equity_usd == 10_000.0
    assert portfolio.current_drawdown_pct == pytest.approx(500 / 10_500 * 100)


@pytest.mark.asyncio
async def test_live_portfolio_tracker_queries_real_account_balance():
    from aitos.app import LivePortfolioTracker

    class FakeLiveExecutor:
        def __init__(self):
            self.balances = [1000.0, 1200.0, 900.0]
            self._call = 0

        async def get_account_balance(self, asset="USDT"):
            value = self.balances[self._call]
            self._call += 1
            return value

    executor = FakeLiveExecutor()
    tracker = LivePortfolioTracker(order_executor=executor)

    class EmptyLifecycle:
        def get_open_trades(self):
            return []

    await tracker.refresh_equity()
    portfolio = tracker.build_portfolio_state(EmptyLifecycle())
    assert portfolio.equity_usd == 1000.0
    assert portfolio.peak_equity_usd == 1000.0

    await tracker.refresh_equity()  # 1200 — new peak
    portfolio = tracker.build_portfolio_state(EmptyLifecycle())
    assert portfolio.equity_usd == 1200.0
    assert portfolio.peak_equity_usd == 1200.0

    await tracker.refresh_equity()  # 900 — drawdown from the 1200 peak
    portfolio = tracker.build_portfolio_state(EmptyLifecycle())
    assert portfolio.equity_usd == 900.0
    assert portfolio.peak_equity_usd == 1200.0
    assert portfolio.current_drawdown_pct == pytest.approx((1200 - 900) / 1200 * 100)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_scan_and_trade_cycle_calls_refresh_equity_when_tracker_supports_it(
    event_bus,
):
    exchange = FakeScannerExchange()
    executor = SimulatedOrderExecutor()
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=executor,
        symbols=["BTCUSDT"],
        min_score_threshold=0.0,
    )
    await initialize_all(components)

    refresh_calls = []

    class TrackerWithRefresh:
        def __init__(self):
            self.equity = 5000.0

        async def refresh_equity(self):
            refresh_calls.append(True)
            self.equity = 5000.0

        def build_portfolio_state(self, trade_lifecycle):
            from aitos.risk.models import PortfolioState

            return PortfolioState(equity_usd=self.equity, peak_equity_usd=self.equity)

    await run_scan_and_trade_cycle(components, TrackerWithRefresh())

    assert (
        len(refresh_calls) >= 1
    )  # called at least once per cycle (twice, per current implementation)

    await shutdown_all(components)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_scan_and_trade_cycle_forwards_production_flag_to_opportunities(
    event_bus, kernel
):
    """Governance regression test: is_production/approved_by must actually
    reach AIKernel.enforce_governance via the submitted Opportunity."""
    exchange = FakeScannerExchange()
    executor = SimulatedOrderExecutor()
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=executor,
        symbols=["BTCUSDT"],
        min_score_threshold=0.0,
        kernel=kernel,
    )
    await initialize_all(components)
    tracker = PaperPortfolioTracker(starting_equity_usd=10_000.0)

    # No approved_by -> governance should reject every production opportunity.
    await run_scan_and_trade_cycle(
        components, tracker, is_production=True, approved_by=None
    )
    assert components.trade_lifecycle.get_open_trades() == []
    rejected = (
        components.trade_lifecycle.get_closed_trades()
    )  # rejected trades aren't tracked as "closed" though
    # Rejected trades don't appear in open or closed lists (they're REJECTED state, never stored) —
    # the real proof is simply that nothing opened despite a valid trending symbol being available.

    await shutdown_all(components)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cost_adjustment_event_is_applied_to_trade_lifecycle(event_bus):
    from aitos.core.contracts import Event

    exchange = FakeScannerExchange()
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=SimulatedOrderExecutor(),
        symbols=["BTCUSDT"],
        min_score_threshold=0.0,
    )
    await initialize_all(components)
    now = datetime.now(timezone.utc).isoformat()
    trade = Trade(
        trade_id="cost-adjustment-wiring",
        symbol="BTCUSDT",
        side=TradeSide.LONG,
        entry_price=100.0,
        quantity=1.0,
        leverage=1.0,
        position_size_usd=100.0,
        risk_amount_usd=2.0,
        strategy_id="test",
        agent_consensus={},
        explanation="test position",
        sl_price=98.0,
        tp_price=104.0,
        state=TradeLifecycleState.POSITION_OPENED,
        entry_time=now,
    )
    components.trade_lifecycle._open_trades[trade.trade_id] = trade

    await event_bus.publish(
        Event(
            topic="trade.cost_adjustment",
            payload={
                "trade_id": trade.trade_id,
                "adjustment_id": "binance:income:12345",
                "kind": "fee",
                "amount_usd": 0.12,
            },
            source_module="test",
        )
    )

    applied = await _wait_for(lambda: trade.fees_paid_usd == pytest.approx(0.12))
    assert applied is True
    assert "binance:income:12345" in trade.cost_adjustments

    await shutdown_all(components)


@pytest.mark.asyncio
async def test_restart_unhealthy_auxiliary_module_shuts_down_before_initialize():
    from types import SimpleNamespace

    from aitos.app import restart_unhealthy_modules

    class RestartableModule:
        module_id = "test-auxiliary"

        def __init__(self):
            self.initialized = False
            self.calls = []

        async def health_check(self):
            status = "healthy" if self.initialized else "unhealthy"
            return SimpleNamespace(status=SimpleNamespace(value=status))

        async def shutdown(self):
            self.calls.append("shutdown")
            self.initialized = False

        async def initialize(self, config):
            self.calls.append("initialize")
            self.initialized = True

    module = RestartableModule()

    restarted = await restart_unhealthy_modules([module])

    assert restarted == ["test-auxiliary"]
    assert module.calls == ["shutdown", "initialize"]
    assert module.initialized is True


@pytest.mark.integration
@pytest.mark.asyncio
async def test_opt_in_market_shadow_consumer_follows_app_lifecycle(event_bus):
    exchange = FakeScannerExchange()
    instrument_master = InstrumentMaster(
        [
            Instrument(
                symbol="BTCUSDT",
                asset_class=AssetClass.CRYPTO,
                venue="binance",
                market_type="usd_m_futures",
            )
        ],
        version="test-instruments-v1",
    )
    consumer = MarketDataShadowConsumer(
        engine=CrossMarketIntelligenceEngine(),
        instrument_resolver=instrument_master,
        market_types=("usd_m_futures",),
    )
    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=SimulatedOrderExecutor(),
        symbols=["BTCUSDT"],
        min_score_threshold=0.0,
        market_shadow_consumer=consumer,
    )

    assert components.market_shadow_consumer is consumer
    assert components.data_ingestion.market_data_bus is not None
    assert components.data_ingestion._publish_all_ticker_symbols is True
    assert consumer.snapshot().started is False

    await initialize_all(components)
    assert consumer.snapshot().started is True

    from aitos.market_data.contracts import (
        MarketEvent,
        MarketEventType,
        MarketSource,
    )

    now = datetime.now(timezone.utc)
    await components.data_ingestion.market_data_bus.publish(
        MarketEvent(
            event_type=MarketEventType.TICKER,
            exchange="binance",
            venue="binance",
            market="usd_m_futures",
            market_type="usd_m_futures",
            symbol="BTCUSDT",
            event_time=now,
            source=MarketSource.WEBSOCKET,
            payload={"last_price": "100.0"},
            event_id="shadow-app-wiring-btc-1",
        )
    )
    assert await _wait_for(lambda: consumer.snapshot().processed == 1)
    assert consumer.snapshot().accepted == 1

    await shutdown_all(components)
    assert consumer.snapshot().started is False


@pytest.mark.asyncio
async def test_live_portfolio_tracker_projects_pending_entry_risk():
    now = datetime.now(timezone.utc)

    class EquityAwareExecutor:
        async def get_account_equity(self, asset):
            assert asset == "USDT"
            return 5_000.0

    async def pending_snapshot():
        return {
            "orders": [
                {
                    "orderId": 123,
                    "symbol": "BTCUSDT",
                    "side": "BUY",
                    "positionSide": "BOTH",
                    "type": "LIMIT",
                    "status": "NEW",
                    "origQty": "10",
                    "executedQty": "4",
                    "reduceOnly": False,
                    "closePosition": False,
                }
            ],
            "mark_prices": {"BTCUSDT": "100"},
            "stop_prices": {("BTCUSDT", "LONG"): "95"},
            "leverage_by_symbol": {"BTCUSDT": "2"},
            "orders_observed_at": now,
            "risk_inputs_observed_at": now,
            "now": now,
        }

    tracker = LivePortfolioTracker(
        EquityAwareExecutor(),
        pending_order_snapshot_provider=pending_snapshot,
    )

    class EmptyLifecycle:
        def get_open_trades(self):
            return []

    await tracker.refresh_equity()
    portfolio = tracker.build_portfolio_state(EmptyLifecycle())

    assert len(portfolio.pending_orders) == 1
    pending = portfolio.pending_orders[0]
    assert pending.order_id == "binance:123"
    assert pending.remaining_notional_usd == pytest.approx(600.0)
    assert pending.risk_amount_usd == pytest.approx(30.0)
    assert pending.leverage == pytest.approx(2.0)
    assert portfolio.gross_exposure_usd == pytest.approx(600.0)


@pytest.mark.asyncio
async def test_live_portfolio_tracker_fails_closed_on_stale_pending_risk():
    now = datetime.now(timezone.utc)

    class EquityAwareExecutor:
        async def get_account_equity(self, asset):
            return 5_000.0

    async def stale_snapshot():
        return {
            "orders": [],
            "mark_prices": {},
            "stop_prices": {},
            "leverage_by_symbol": {},
            "orders_observed_at": now.replace(year=now.year - 1),
            "risk_inputs_observed_at": now.replace(year=now.year - 1),
            "now": now,
        }

    tracker = LivePortfolioTracker(
        EquityAwareExecutor(),
        pending_order_snapshot_provider=stale_snapshot,
    )
    with pytest.raises(ValueError, match="stale or incoherent"):
        await tracker.refresh_equity()

    class EmptyLifecycle:
        def get_open_trades(self):
            return []

    with pytest.raises(RuntimeError, match="fresh validated pending-order snapshot"):
        tracker.build_portfolio_state(EmptyLifecycle())


@pytest.mark.asyncio
async def test_runtime_reload_rejects_adaptive_compute_policy_changes(
    event_bus, monkeypatch
):
    import aitos.app as app_module

    components = await build_system(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        order_executor=SimulatedOrderExecutor(),
        symbols=["BTCUSDT"],
        min_score_threshold=0.0,
    )
    current = components.scanner._tuning
    updated_runtime = current.runtime.model_copy(
        update={"adaptive_compute_enabled": True}
    )
    updated = current.model_copy(update={"runtime": updated_runtime})
    monkeypatch.setattr(app_module, "reload_tuning_settings", lambda: updated)

    with pytest.raises(ValueError, match="adaptive compute policy"):
        components.reload_runtime_tuning()


@pytest.mark.asyncio
async def test_build_system_wires_adaptive_concurrency_gate(event_bus, monkeypatch):
    from types import SimpleNamespace

    import aitos.app as app_module

    adaptive_runtime = SimpleNamespace(
        resources=SimpleNamespace(effective_cpus=2.0, memory_limit_mb=4096),
        budget=SimpleNamespace(
            cpu_workers=2,
            memory_budget_mb=1024,
            background_task_limit=1,
            cpu_capacity_units=2.0,
        ),
        pressure_controller=SimpleNamespace(level=0),
    )
    monkeypatch.setattr(
        app_module,
        "create_adaptive_compute_runtime",
        lambda _settings: adaptive_runtime,
    )

    components = await build_system(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        order_executor=SimulatedOrderExecutor(),
        symbols=["BTCUSDT", "ETHUSDT"],
        min_score_threshold=0.0,
    )

    gate = components.scanner._aitos_adaptive_concurrency_gate
    assert gate.max_concurrency == max(
        1, int(components.scanner._tuning.analysis.lightweight_concurrency)
    )
    assert (await gate.snapshot()).limit == min(gate.max_concurrency, 2)
    background_gate = components.scanner._aitos_adaptive_background_gate
    assert background_gate.max_concurrency == max(
        1, int(components.scanner._tuning.hardware.max_background_tasks)
    )
    from aitos.intelligence.scanner_cpu import resolve_cpu_allocation

    allocation = resolve_cpu_allocation()
    assert (await background_gate.snapshot()).limit == min(
        background_gate.max_concurrency, allocation.background_workers
    )
    assert components.scanner._aitos_adaptive_compute_runtime is adaptive_runtime


@pytest.mark.integration
@pytest.mark.asyncio
async def test_scan_and_trade_cycle_accepts_a_high_confidence_short_candidate(
    event_bus, monkeypatch
):
    components = await build_system(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        order_executor=SimulatedOrderExecutor(),
        symbols=["ETHUSDT"],
        min_score_threshold=0.0,
    )
    tracker = PaperPortfolioTracker(starting_equity_usd=10_000.0)
    component_names = (
        "trend_strength",
        "liquidity_quality",
        "order_flow_bias",
        "auction_context",
        "volatility",
        "market_regime",
        "lead_lag",
        "funding_rate",
        "open_interest_trend",
        "rl_confidence",
        "footprint_interaction",
        "graph_historical_support",
    )
    candidate = ScanCandidate(
        symbol="ETHUSDT",
        direction=TradeSide.SHORT,
        composite_score=95.0,
        component_scores={name: 10.0 for name in component_names},
        component_availability={name: True for name in component_names},
        entry_price=100.0,
        regime="trending",
        atr=1.0,
        rationale=["high-confidence short candidate"],
        trace_id="short-candidate-app-wiring",
    )

    async def candidate_batches():
        yield [candidate]

    monkeypatch.setattr(components.scanner, "iter_candidate_batches", candidate_batches)
    kernel_gate_events = []
    original_record_funnel = components.scanner._record_funnel

    async def capture_funnel_event(**event):
        if event.get("stage") == "kernel_gate":
            kernel_gate_events.append(dict(event))
        await original_record_funnel(**event)

    monkeypatch.setattr(components.scanner, "_record_funnel", capture_funnel_event)
    try:
        await initialize_all(components)
        submitted = await asyncio.wait_for(
            run_scan_and_trade_cycle(components, tracker), timeout=30.0
        )
        assert submitted == 1
        open_trades = components.trade_lifecycle.get_open_trades()
        assert len(open_trades) == 1
        assert open_trades[0].symbol == "ETHUSDT"
        assert open_trades[0].side == TradeSide.SHORT
        assert any(
            event.get("side") == TradeSide.SHORT.value and event.get("accepted") is True
            for event in kernel_gate_events
        )
    finally:
        await asyncio.wait_for(shutdown_all(components), timeout=15.0)
