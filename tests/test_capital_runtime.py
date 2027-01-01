from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from aitos.intelligence import capital_runtime
from aitos.intelligence.capital_controls import CapitalControlConfig
from aitos.intelligence.capital_gateway import CapitalGateway
from aitos.intelligence.capital_protection import (
    CapitalReservation,
    ProtectionDecision,
    Reservation,
)
from aitos.intelligence.capital_runtime import (
    _portfolio_consensus,
    _reconcile_open_position_reservations,
    install_capital_guard,
)
from aitos.models.trade import Opportunity, TradeLifecycleState, TradeSide
from aitos.risk.models import (
    PendingOrderExposure,
    PortfolioState,
    PositionExposure,
)
from aitos.trading.lifecycle import TradeLifecycle


@pytest.fixture(autouse=True)
def isolate_capital_runtime_storage(tmp_path, monkeypatch):
    monkeypatch.setattr(
        capital_runtime,
        "get_model_data_dir",
        lambda: tmp_path,
    )


def make_portfolio(**overrides) -> PortfolioState:
    values = dict(equity_usd=10_000.0, peak_equity_usd=10_000.0)
    values.update(overrides)
    return PortfolioState(**values)


def make_opportunity(**overrides) -> Opportunity:
    values = dict(
        symbol="BTCUSDT",
        side=TradeSide.LONG,
        entry_price=100.0,
        stop_loss_price=99.0,
        take_profit_levels=[104.0],
        confidence=0.8,
        strategy_id="capital-test",
        rationale="capital objective test",
    )
    values.update(overrides)
    return Opportunity(**values)


def test_open_position_reconciliation_adopts_expired_prior_owner_reservation(
    tmp_path,
):
    path = tmp_path / "capital_reservations.sqlite3"
    previous = CapitalReservation(path=path, owner_id="previous-runtime")
    current = CapitalReservation(path=path, owner_id="aitos-paper")
    try:
        assert previous.reserve(
            Reservation("BTCUSDT", 50.0, 5.0),
            available_capital_usd=100.0,
            available_risk_usd=10.0,
            capital_limit_usd=100.0,
            risk_limit_usd=10.0,
        )
        previous._conn.execute(
            "UPDATE capital_reservations SET expires_at=? WHERE symbol=?",
            (datetime.now(timezone.utc).timestamp() - 1.0, "BTCUSDT"),
        )
        previous._conn.commit()
        lifecycle = SimpleNamespace(
            get_open_trades=lambda: [
                SimpleNamespace(
                    trade_id="restored-trade",
                    symbol="BTCUSDT",
                    position_size_usd=500.0,
                    leverage=5.0,
                    risk_amount_usd=8.0,
                )
            ]
        )
        _reconcile_open_position_reservations(
            lifecycle, CapitalGateway(reservation=current)
        )
        row = current._conn.execute(
            "SELECT owner_id, capital_usd, risk_budget_usd, expires_at "
            "FROM capital_reservations WHERE symbol=?",
            ("BTCUSDT",),
        ).fetchone()
        assert row[0] == "aitos-paper"
        assert row[1] == pytest.approx(100.0)
        assert row[2] == pytest.approx(8.0)
        assert row[3] == float("inf")
    finally:
        previous.close()
        current.close()


def test_gateway_reservation_coverage_requires_owned_full_open_exposure():
    ledger = CapitalReservation()
    gateway = CapitalGateway(reservation=ledger)
    required = Reservation("BTCUSDT", 100.0, 5.0)

    with pytest.raises(RuntimeError, match="no owned reservation"):
        gateway.assert_reservations_cover([required])

    ledger.restore_confirmed_exposure(Reservation("BTCUSDT", 120.0, 6.0))
    assert gateway.assert_reservations_cover([required]) == {
        "BTCUSDT": Reservation("BTCUSDT", 120.0, 6.0)
    }


def test_gateway_reservation_coverage_rejects_under_reserved_open_exposure():
    ledger = CapitalReservation()
    gateway = CapitalGateway(reservation=ledger)
    assert ledger.reserve(
        Reservation("BTCUSDT", 90.0, 4.0),
        available_capital_usd=100.0,
        available_risk_usd=10.0,
    )

    with pytest.raises(RuntimeError, match="under-covers"):
        gateway.assert_reservations_cover([Reservation("BTCUSDT", 100.0, 5.0)])


def test_gateway_reservation_coverage_rejects_duplicate_symbols():
    gateway = CapitalGateway(reservation=CapitalReservation())
    with pytest.raises(ValueError, match="symbols must be unique"):
        gateway.assert_reservations_cover(
            [
                Reservation("BTCUSDT", 10.0, 1.0),
                Reservation("BTCUSDT", 20.0, 2.0),
            ]
        )


def test_gateway_uses_nearest_target_and_execution_costs():
    estimate = CapitalGateway().estimate_opportunity(
        make_opportunity(take_profit_levels=[103.0, 110.0]),
        fee_bps=10.0,
        slippage_bps=5.0,
    )
    assert estimate.expected_gross_return_pct == pytest.approx(3.0)
    assert estimate.total_cost_pct > 0.15
    assert estimate.expected_net_edge_pct < 2.85


@pytest.mark.asyncio
async def test_runtime_guard_blocks_fee_heavy_or_low_edge_trade(event_bus, risk_engine):
    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    opportunity = make_opportunity(take_profit_levels=[100.05], confidence=0.95)
    trade = await lifecycle.submit_opportunity(opportunity, make_portfolio())
    assert trade.state == TradeLifecycleState.REJECTED
    assert trade.rejection_reason.startswith("capital_objective:")
    assert lifecycle.get_open_trades() == []


@pytest.mark.asyncio
async def test_runtime_guard_rejects_stale_opportunity(event_bus, risk_engine):
    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    stale = (datetime.now(timezone.utc) - timedelta(seconds=31)).isoformat()
    trade = await lifecycle.submit_opportunity(
        make_opportunity(detected_at=stale), make_portfolio()
    )
    assert trade.state == TradeLifecycleState.REJECTED
    assert "opportunity_expired" in trade.rejection_reason


@pytest.mark.asyncio
async def test_runtime_guard_halts_after_daily_loss(event_bus, risk_engine):
    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    trade = await lifecycle.submit_opportunity(
        make_opportunity(), make_portfolio(daily_pnl_pct=-3.0)
    )
    assert trade.state == TradeLifecycleState.REJECTED
    assert "daily_loss_circuit_breaker" in trade.rejection_reason


@pytest.mark.asyncio
async def test_two_consecutive_losses_halves_next_risk_budget(event_bus, risk_engine):
    install_capital_guard()
    normal_lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    reduced_lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await normal_lifecycle.initialize({})
    await reduced_lifecycle.initialize({})
    normal = await normal_lifecycle.submit_opportunity(
        make_opportunity(), make_portfolio(consecutive_losses=0)
    )
    assert normal.state == TradeLifecycleState.POSITION_OPENED
    normal_risk = normal.agent_consensus["capital_objective"]["risk_budget_usd"]
    await normal_lifecycle.close_trade(
        normal.trade_id, normal.entry_price, "release_test_reservation"
    )
    reduced = await reduced_lifecycle.submit_opportunity(
        make_opportunity(), make_portfolio(consecutive_losses=2)
    )
    assert reduced.state == TradeLifecycleState.POSITION_OPENED
    reduced_risk = reduced.agent_consensus["capital_objective"]["risk_budget_usd"]
    assert reduced_risk == pytest.approx(normal_risk * 0.5)
    # The approved budget must cap the real sized position, not just metadata.
    assert reduced.risk_amount_usd <= reduced_risk + 1e-8
    assert reduced.risk_amount_usd == pytest.approx(normal.risk_amount_usd * 0.5)
    await reduced_lifecycle.close_trade(
        reduced.trade_id, reduced.entry_price, "release_test_reservation"
    )
    await normal_lifecycle.shutdown()
    await reduced_lifecycle.shutdown()


@pytest.mark.asyncio
async def test_runtime_guard_allows_eligible_trade(event_bus, risk_engine):
    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    trade = await lifecycle.submit_opportunity(make_opportunity(), make_portfolio())
    assert trade.state == TradeLifecycleState.POSITION_OPENED
    assert trade.agent_consensus["capital_objective"]["eligible"] is True
    assert trade.agent_consensus["capital_objective"]["risk_budget_usd"] <= 100.0
    funnel = lifecycle._aitos_directional_funnel.snapshot()
    assert funnel["stages"]["risk_gate"]["by_side"]["LONG"]["accepted"] >= 1
    assert funnel["stages"]["capital_gate"]["by_side"]["LONG"]["accepted"] >= 1
    assert funnel["stages"]["lifecycle_open"]["by_side"]["LONG"]["accepted"] >= 1
    reservation = lifecycle._aitos_capital_gateway.reservation
    row = reservation._conn.execute(
        "SELECT owner_id, expires_at FROM capital_reservations WHERE symbol=?",
        ("BTCUSDT",),
    ).fetchone()
    assert row[0] == "aitos-paper"
    assert row[1] == float("inf")
    await lifecycle.shutdown()


@pytest.mark.asyncio
async def test_paper_lifecycle_commits_simulated_fill_to_canonical_oms(
    event_bus, risk_engine
):
    install_capital_guard()

    class FakeIntentStore:
        scope = "paper:default"

        def __init__(self):
            self.rows = {}

        async def begin(self, request):
            client_id = request["client_order_id"]
            self.rows[client_id] = {
                "client_id": client_id,
                "state": "SUBMITTING",
                "revision": 1,
                "symbol": request["symbol"],
                "side": request["side"],
                "request": request,
                "result": None,
                "trade_id": None,
            }

        async def record_result(self, client_id, result):
            row = self.rows[client_id]
            row["state"] = "CONFIRMED"
            row["result"] = result
            row["revision"] += 1

        async def get(self, client_id):
            row = self.rows.get(client_id)
            return dict(row) if row is not None else None

        async def mark_applied(self, client_id, trade_id):
            row = self.rows[client_id]
            row["state"] = "APPLIED"
            row["trade_id"] = trade_id
            row["revision"] += 1
            return dict(row)

    class FakeCanonicalWriter:
        def __init__(self, store):
            self.store = store
            self.calls = []

        async def apply_execution_intent(
            self, intent_store, client_order_id, trade, *, ledger_entries
        ):
            assert intent_store is self.store
            assert ledger_entries
            self.calls.append((client_order_id, trade.trade_id))
            await self.store.mark_applied(client_order_id, trade.trade_id)

    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    store = FakeIntentStore()
    lifecycle._order_executor.bind_postgres_intent_store(store)
    writer = FakeCanonicalWriter(store)
    lifecycle._postgres_canonical_oms_writer = writer
    await lifecycle.initialize({})

    trade = await lifecycle.submit_opportunity(make_opportunity(), make_portfolio())

    assert trade.state == TradeLifecycleState.POSITION_OPENED
    assert len(writer.calls) == 1
    client_id, trade_id = writer.calls[0]
    assert client_id == f"aitos-entry-{trade_id}"
    assert store.rows[client_id]["state"] == "APPLIED"
    assert lifecycle._order_executor.has_unresolved_orders() is False
    await lifecycle.shutdown()


def test_gateway_decays_expected_edge_and_confidence_with_opportunity_age(monkeypatch):
    import aitos.intelligence.capital_gateway as gateway_module

    estimate = CapitalGateway().estimate_opportunity(make_opportunity())
    fresh_gateway = CapitalGateway(
        controls=CapitalControlConfig(opportunity_decay_half_life_seconds=15.0)
    )
    stale_gateway = CapitalGateway(
        controls=CapitalControlConfig(opportunity_decay_half_life_seconds=15.0)
    )

    monkeypatch.setattr(gateway_module, "opportunity_age_seconds", lambda _: 0.0)
    fresh = fresh_gateway.evaluate(10_000.0, [estimate]).decisions[0]
    monkeypatch.setattr(gateway_module, "opportunity_age_seconds", lambda _: 15.0)
    stale = stale_gateway.evaluate(10_000.0, [estimate]).decisions[0]

    assert stale.expected_net_edge_pct < fresh.expected_net_edge_pct
    assert any("opportunity_decay_factor=0.500000" in item for item in stale.rationale)
    assert any("opportunity_age_seconds=15.000" in item for item in stale.rationale)


def test_gateway_preserves_rejection_reason_after_opportunity_decay(monkeypatch):
    import aitos.intelligence.capital_gateway as gateway_module
    from aitos.intelligence.capital_runtime import _capital_gate_diagnostics

    gateway = CapitalGateway(
        controls=CapitalControlConfig(
            opportunity_max_age_seconds=60.0,
            opportunity_decay_half_life_seconds=15.0,
        )
    )
    opportunity = make_opportunity(take_profit_levels=[101.0])
    monkeypatch.setattr(gateway_module, "opportunity_age_seconds", lambda _: 30.0)

    decision, allocation = gateway.authorize_opportunity(
        10_000.0,
        opportunity,
        fee_bps=10.0,
        slippage_bps=5.0,
        funding_bps=0.0,
    )

    assert decision.eligible is False
    assert "net_edge_below_minimum" in decision.rejection_reasons
    assert allocation is None
    assert "opportunity_age_seconds=30.000" in decision.rationale
    assert "opportunity_decay_factor=0.250000" in decision.rationale

    diagnostics = _capital_gate_diagnostics(
        gateway=gateway,
        opportunity=opportunity,
        decision=decision,
        fee_bps=10.0,
        slippage_bps=5.0,
        funding_bps=0.0,
    )
    assert diagnostics["opportunity_age_seconds"] == pytest.approx(30.0)
    assert diagnostics["opportunity_decay_factor"] == pytest.approx(0.25)
    assert diagnostics["decayed_expected_gross_return_pct"] == pytest.approx(0.25)


def test_opportunity_decay_half_life_must_be_positive():
    with pytest.raises(ValueError, match="opportunity_decay_half_life_seconds"):
        CapitalControlConfig(opportunity_decay_half_life_seconds=0.0)


def test_gateway_preserves_negative_funding_cost_as_credit():
    estimate = CapitalGateway().estimate_opportunity(
        make_opportunity(),
        fee_bps=4.0,
        slippage_bps=2.0,
        funding_bps=-8.0,
    )
    assert estimate.funding_bps == -8.0
    assert estimate.total_cost_pct < 0.0


def test_portfolio_consensus_uses_actual_stop_risk_and_position_side():
    portfolio = make_portfolio(
        positions=(
            PositionExposure(
                symbol="BTCUSDT",
                notional_usd=5_000.0,
                leverage=5.0,
                side="SHORT",
                risk_amount_usd=150.0,
            ),
        ),
        max_pairwise_correlation=0.85,
    )
    opportunity = make_opportunity(symbol="ETHUSDT")
    result = _portfolio_consensus(portfolio, opportunity)
    assert result["position_risk_pct"]["BTCUSDT"] == pytest.approx(1.5)
    assert result["position_sides"]["BTCUSDT"] == "SHORT"
    assert result["correlations"]["BTCUSDT:ETHUSDT"] == pytest.approx(0.85)


def test_portfolio_consensus_prefers_live_portfolio_over_stale_consensus():
    portfolio = make_portfolio(
        positions=(
            PositionExposure(
                symbol="BTCUSDT",
                notional_usd=5_000.0,
                leverage=5.0,
                side="LONG",
                risk_amount_usd=100.0,
            ),
        )
    )
    opportunity = make_opportunity(
        agent_consensus={
            "position_risk_pct": {"BTCUSDT": 2.0},
            "position_sides": {"BTCUSDT": "SHORT"},
        }
    )
    result = _portfolio_consensus(portfolio, opportunity)
    assert result["position_risk_pct"]["BTCUSDT"] == pytest.approx(1.0)
    assert result["position_sides"]["BTCUSDT"] == "LONG"


def test_capital_gateway_snapshot_preserves_candidate_and_existing_position_sides():
    opportunity = make_opportunity(
        symbol="ETHUSDT",
        side=TradeSide.SHORT,
        agent_consensus={
            "position_risk_pct": {"BTCUSDT": 1.5},
            "position_sides": {"BTCUSDT": "LONG"},
            "correlations": {"BTCUSDT:ETHUSDT": 0.9},
        },
    )
    gateway = CapitalGateway()
    estimate = gateway.estimate_opportunity(opportunity)
    snapshot = gateway._snapshot(10_000.0, estimate)
    assert estimate.metadata["side"] == "SHORT"
    assert snapshot.position_sides == {"BTCUSDT": "LONG"}
    assert snapshot.correlation("BTCUSDT", "ETHUSDT", 0.75) == pytest.approx(0.9)


@pytest.mark.asyncio
async def test_closed_trade_updates_probability_calibration_once(
    event_bus, risk_engine
):
    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    trade = await lifecycle.submit_opportunity(make_opportunity(), make_portfolio())
    assert trade.state == TradeLifecycleState.POSITION_OPENED
    gateway = lifecycle._aitos_capital_gateway
    calibrator = gateway.calibrator
    samples_before = calibrator.samples

    closed = await lifecycle.close_trade(trade.trade_id, 101.0, "test_close")
    assert closed.state == TradeLifecycleState.POSITION_CLOSED
    assert calibrator.samples == samples_before + 1
    assert (
        calibrator.observe(
            closed.agent_consensus["capital_objective"]["predicted_loss_probability"],
            closed.pnl <= 0.0,
            observation_id=closed.trade_id,
        )
        is False
    )
    assert calibrator.samples == samples_before + 1
    await lifecycle.shutdown()


@pytest.mark.asyncio
async def test_late_fee_adjustment_revises_closed_trade_calibration(
    event_bus, risk_engine, tmp_path
):
    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    trade = await lifecycle.submit_opportunity(make_opportunity(), make_portfolio())
    assert trade.state == TradeLifecycleState.POSITION_OPENED
    gateway = lifecycle._aitos_capital_gateway
    from aitos.intelligence.capital_controls import ProbabilityCalibrator

    gateway.calibrator.close()
    calibrator = ProbabilityCalibrator(
        CapitalControlConfig(calibration_min_samples=1),
        path=tmp_path / "late-settlement-calibration.sqlite3",
    )
    gateway.calibrator = calibrator

    closed = await lifecycle.close_trade(trade.trade_id, 101.0, "test_close")
    predicted = closed.agent_consensus["capital_objective"][
        "predicted_loss_probability"
    ]
    assert closed.pnl > 0.0
    assert calibrator.calibrate(predicted) == pytest.approx(0.0)

    await lifecycle.apply_cost_adjustment(
        closed.trade_id,
        adjustment_id="late-fee-1",
        kind="fee",
        amount_usd=100_000.0,
    )
    assert closed.pnl < 0.0
    assert calibrator.samples == 1
    assert calibrator.calibrate(predicted) == pytest.approx(1.0)

    await lifecycle.apply_cost_adjustment(
        closed.trade_id,
        adjustment_id="late-fee-1",
        kind="fee",
        amount_usd=100_000.0,
    )
    assert calibrator.calibrate(predicted) == pytest.approx(1.0)
    await lifecycle.shutdown()


@pytest.mark.asyncio
async def test_open_position_retains_capital_reservation_until_close(
    event_bus, risk_engine, tmp_path, monkeypatch
):
    monkeypatch.setattr(
        capital_runtime,
        "get_model_data_dir",
        lambda: tmp_path,
    )
    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    trade = await lifecycle.submit_opportunity(make_opportunity(), make_portfolio())
    assert trade.state == TradeLifecycleState.POSITION_OPENED
    gateway = lifecycle._aitos_capital_gateway
    reservation = gateway.reservation.get(trade.symbol)
    assert reservation is not None
    assert reservation.capital_usd > 0.0

    await lifecycle.update_price(trade.trade_id, 100.5)
    assert gateway.reservation.get(trade.symbol) is not None

    await lifecycle.close_trade(trade.trade_id, 101.0, "test_close")
    assert gateway.reservation.get(trade.symbol) is None
    await lifecycle.shutdown()


def test_gateway_includes_other_in_flight_reservations_in_correlation_projection():
    class RecordingProtection:
        def __init__(self):
            self.snapshot = None

        def evaluate(self, **kwargs):
            self.snapshot = kwargs["snapshot"]
            requested = kwargs["requested_risk_pct"]
            return ProtectionDecision(
                True,
                1.0,
                requested,
                requested,
                self.snapshot.correlated_risk_pct(),
                self.snapshot.drawdown_pct,
                "approved",
            )

    reservation = CapitalReservation()
    assert reservation.reserve(
        Reservation("BTCUSDT", 1_000.0, 200.0),
        available_capital_usd=10_000.0,
        available_risk_usd=500.0,
    )
    protection = RecordingProtection()
    gateway = CapitalGateway(reservation=reservation, protection=protection)
    estimate = gateway.estimate_opportunity(make_opportunity(symbol="ETHUSDT"))

    gateway.evaluate(10_000.0, [estimate], max_positions=1)

    assert protection.snapshot is not None
    assert protection.snapshot.position_risk_pct["BTCUSDT"] == pytest.approx(2.0)
    assert "BTCUSDT" not in (protection.snapshot.position_sides or {})


def test_gateway_does_not_double_count_reservation_already_in_live_positions():
    reservation = CapitalReservation()
    assert reservation.reserve(
        Reservation("BTCUSDT", 1_000.0, 200.0),
        available_capital_usd=10_000.0,
        available_risk_usd=500.0,
    )
    gateway = CapitalGateway(reservation=reservation)
    estimate = gateway.estimate_opportunity(
        make_opportunity(
            symbol="ETHUSDT",
            agent_consensus={"position_risk_pct": {"BTCUSDT": 1.5}},
        )
    )
    snapshot = gateway._include_in_flight_reservations(
        gateway._snapshot(10_000.0, estimate),
        equity_usd=10_000.0,
    )
    assert snapshot.position_risk_pct["BTCUSDT"] == pytest.approx(1.5)


def test_portfolio_consensus_projects_same_symbol_pending_order_separately():
    portfolio = make_portfolio(
        positions=(
            PositionExposure(
                symbol="btcusdt",
                notional_usd=5_000.0,
                leverage=5.0,
                side="LONG",
                risk_amount_usd=100.0,
            ),
        ),
        pending_orders=(
            PendingOrderExposure(
                order_id="entry-2",
                symbol="BTCUSDT",
                side="LONG",
                remaining_notional_usd=2_000.0,
                risk_amount_usd=50.0,
            ),
        ),
    )
    opportunity = make_opportunity(symbol="ETHUSDT")
    consensus = _portfolio_consensus(portfolio, opportunity)
    projected = make_opportunity(symbol="ETHUSDT", agent_consensus=consensus)
    gateway = CapitalGateway()
    snapshot = gateway._snapshot(10_000.0, gateway.estimate_opportunity(projected))

    assert snapshot.position_risk_pct["BTCUSDT"] == pytest.approx(1.0)
    assert snapshot.position_risk_pct["pending:entry-2"] == pytest.approx(0.5)
    assert snapshot.position_sides["pending:entry-2"] == "LONG"
    assert snapshot.position_instruments["pending:entry-2"] == "BTCUSDT"
    assert snapshot.total_risk_pct == pytest.approx(1.5)
    assert snapshot.correlated_risk_pct() == pytest.approx(1.5)


def test_opposite_side_pending_order_is_not_mistaken_for_same_side_risk():
    portfolio = make_portfolio(
        positions=(
            PositionExposure(
                symbol="BTCUSDT",
                notional_usd=5_000.0,
                leverage=5.0,
                side="LONG",
                risk_amount_usd=100.0,
            ),
        ),
        pending_orders=(
            PendingOrderExposure(
                order_id="hedge-1",
                symbol="BTCUSDT",
                side="SHORT",
                remaining_notional_usd=2_000.0,
                risk_amount_usd=50.0,
            ),
        ),
    )
    consensus = _portfolio_consensus(portfolio, make_opportunity(symbol="ETHUSDT"))
    estimate = CapitalGateway().estimate_opportunity(
        make_opportunity(symbol="ETHUSDT", agent_consensus=consensus)
    )
    snapshot = CapitalGateway._snapshot(10_000.0, estimate)

    assert snapshot.total_risk_pct == pytest.approx(1.5)
    assert snapshot.correlated_risk_pct() == pytest.approx(0.5)


def test_portfolio_state_rejects_duplicate_pending_order_identity():
    pending = PendingOrderExposure(
        order_id="duplicate",
        symbol="BTCUSDT",
        side="LONG",
        remaining_notional_usd=1_000.0,
        risk_amount_usd=10.0,
    )
    with pytest.raises(ValueError, match="pending order IDs must be unique"):
        make_portfolio(pending_orders=(pending, pending))


def test_pending_order_exposure_rejects_invalid_risk_and_side():
    with pytest.raises(ValueError, match="side must be LONG or SHORT"):
        PendingOrderExposure("entry", "BTCUSDT", "BOTH", 100.0, 10.0)
    with pytest.raises(ValueError, match="risk_amount_usd"):
        PendingOrderExposure("entry", "BTCUSDT", "LONG", 100.0, float("nan"))


def test_portfolio_consensus_fails_closed_for_unknown_open_position_risk():
    portfolio = make_portfolio(
        positions=(PositionExposure("BTCUSDT", 5_000.0, 5.0, side="LONG"),)
    )
    with pytest.raises(ValueError, match="risk is unknown"):
        _portfolio_consensus(portfolio, make_opportunity())


def test_portfolio_consensus_fails_closed_for_zero_risk_pending_order():
    portfolio = make_portfolio(
        pending_orders=(
            PendingOrderExposure(
                order_id="pending-1",
                symbol="BTCUSDT",
                side="LONG",
                remaining_notional_usd=500.0,
                risk_amount_usd=0.0,
            ),
        )
    )
    with pytest.raises(ValueError, match="unpriced"):
        _portfolio_consensus(portfolio, make_opportunity())


def test_portfolio_consensus_aggregates_same_symbol_hedge_sides_without_overwrite():
    portfolio = make_portfolio(
        positions=(
            PositionExposure(
                "BTCUSDT", 2_000.0, 2.0, side="LONG", risk_amount_usd=100.0
            ),
            PositionExposure(
                "BTCUSDT", 1_000.0, 2.0, side="SHORT", risk_amount_usd=50.0
            ),
            PositionExposure("BTCUSDT", 500.0, 1.0, side="LONG", risk_amount_usd=25.0),
        )
    )
    result = _portfolio_consensus(portfolio, make_opportunity(symbol="ETHUSDT"))
    assert result["position_risk_pct"] == {
        "BTCUSDT:LONG": pytest.approx(1.25),
        "BTCUSDT:SHORT": pytest.approx(0.5),
    }
    assert result["position_sides"] == {
        "BTCUSDT:LONG": "LONG",
        "BTCUSDT:SHORT": "SHORT",
    }
    assert result["position_instruments"] == {
        "BTCUSDT:LONG": "BTCUSDT",
        "BTCUSDT:SHORT": "BTCUSDT",
    }
    snapshot = CapitalGateway()._snapshot(
        10_000.0,
        CapitalGateway().estimate_opportunity(
            make_opportunity(
                symbol="ETHUSDT",
                agent_consensus=result,
            )
        ),
    )
    assert snapshot.total_risk_pct == pytest.approx(1.75)
    assert snapshot.position_instruments["BTCUSDT:LONG"] == "BTCUSDT"


def test_gateway_rejects_zero_risk_pending_projection():
    gateway = CapitalGateway()
    estimate = gateway.estimate_opportunity(
        make_opportunity(
            agent_consensus={
                "pending_order_risk_pct": {"pending:zero": 0.0},
                "pending_order_symbols": {"pending:zero": "BTCUSDT"},
                "pending_order_sides": {"pending:zero": "LONG"},
            }
        )
    )
    with pytest.raises(ValueError, match="finite and positive"):
        gateway._snapshot(10_000.0, estimate)


@pytest.mark.asyncio
async def test_runtime_guard_returns_rejection_for_unknown_open_position_risk(
    event_bus, risk_engine
):
    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    portfolio = make_portfolio(
        positions=(PositionExposure("BTCUSDT", 5_000.0, 5.0, side="LONG"),)
    )
    trade = await lifecycle.submit_opportunity(make_opportunity(), portfolio)
    assert trade.state == TradeLifecycleState.REJECTED
    assert "portfolio exposure unavailable" in trade.rejection_reason
    assert lifecycle.get_open_trades() == []
    await lifecycle.shutdown()


def test_portfolio_consensus_fails_closed_for_non_finite_equity():
    portfolio = make_portfolio(equity_usd=float("nan"))
    with pytest.raises(ValueError, match="equity must be finite and positive"):
        _portfolio_consensus(portfolio, make_opportunity())


def test_gateway_snapshot_rejects_non_finite_equity_and_peak():
    gateway = CapitalGateway()
    estimate = gateway.estimate_opportunity(make_opportunity())
    with pytest.raises(ValueError, match="equity must be finite and positive"):
        gateway._snapshot(float("nan"), estimate)
    bad_peak = gateway.estimate_opportunity(
        make_opportunity(agent_consensus={"equity_peak_usd": float("inf")})
    )
    with pytest.raises(ValueError, match="peak equity must be finite and positive"):
        gateway._snapshot(10_000.0, bad_peak)


def test_gateway_snapshot_rejects_unknown_or_non_positive_position_risk():
    gateway = CapitalGateway()
    for risk in (0.0, -1.0, float("nan"), float("inf")):
        estimate = gateway.estimate_opportunity(
            make_opportunity(agent_consensus={"position_risk_pct": {"BTCUSDT": risk}})
        )
        with pytest.raises(ValueError, match="open position risk projection"):
            gateway._snapshot(10_000.0, estimate)


@pytest.mark.asyncio
async def test_capital_gate_records_full_economic_diagnostics(event_bus, risk_engine):
    """Every capital decision exposes probability provenance and economic inputs."""
    import json

    from aitos.intelligence.capital_runtime import install_capital_guard

    install_capital_guard()
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})
    try:
        await lifecycle.submit_opportunity(make_opportunity(), make_portfolio())
        events = lifecycle._aitos_directional_funnel._conn.execute(
            "SELECT accepted, details_json FROM directional_funnel_events "
            "WHERE stage='capital_gate' ORDER BY event_id DESC LIMIT 1"
        ).fetchone()
        assert events is not None
        accepted, details_json = events
        assert accepted == 1
        details = json.loads(details_json)
        for key in (
            "predicted_loss_probability",
            "expected_gross_return_pct",
            "expected_loss_pct",
            "loss_probability_source",
            "calibration_samples",
            "fee_bps",
            "slippage_bps",
            "funding_bps",
            "composite_score",
            "expected_net_edge_pct",
            "total_cost_pct",
            "candidate_id",
        ):
            assert key in details
    finally:
        await lifecycle.shutdown()


def test_gateway_preserves_protection_rejection_reason(tmp_path):
    class RejectingProtection:
        def evaluate(self, *, requested_risk_pct, **_kwargs):
            return ProtectionDecision(
                False,
                0.0,
                requested_risk_pct,
                0.0,
                0.0,
                0.0,
                "portfolio_correlation_or_risk_limit",
            )

    gateway = CapitalGateway(
        protection=RejectingProtection(),
        reservation=CapitalReservation(
            path=tmp_path / "protection-reservations.sqlite3"
        ),
    )
    decision, allocation = gateway.authorize_opportunity(10_000.0, make_opportunity())

    assert allocation is None
    assert not decision.eligible
    assert "portfolio_correlation_or_risk_limit" in decision.rejection_reasons


def test_gateway_preserves_reservation_conflict_reason(tmp_path):
    class AllowProtection:
        def evaluate(self, *, requested_risk_pct, **_kwargs):
            return ProtectionDecision(
                True,
                1.0,
                requested_risk_pct,
                requested_risk_pct,
                0.0,
                0.0,
                "approved",
            )

    reservation = CapitalReservation(path=tmp_path / "conflict-reservations.sqlite3")
    assert reservation.reserve(
        Reservation("BTCUSDT", 100.0, 1.0),
        available_capital_usd=10_000.0,
        available_risk_usd=1_000.0,
        capital_limit_usd=10_000.0,
        risk_limit_usd=1_000.0,
    )
    gateway = CapitalGateway(
        protection=AllowProtection(),
        reservation=reservation,
    )
    decision, allocation = gateway.authorize_opportunity(10_000.0, make_opportunity())

    assert allocation is None
    assert not decision.eligible
    assert "existing_reservation_conflict" in decision.rejection_reasons
    assert "opportunity_not_allocated" not in decision.rejection_reasons
