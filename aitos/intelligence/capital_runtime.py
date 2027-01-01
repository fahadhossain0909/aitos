"""Runtime enforcement for the capital-growth objective.

The guard is installed by aitos/trading/__init__.py once TradeLifecycle is
fully defined -- see the note below install_capital_guard() for why this
module doesn't self-install on import anymore.
It protects the TradeLifecycle boundary itself so a caller cannot bypass the
capital gate by skipping the scanner/application helper.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import replace
from datetime import datetime, timezone
from functools import wraps
from math import isfinite
from threading import RLock
from typing import TYPE_CHECKING, Any

from aitos.config.paths import get_model_data_dir
from aitos.intelligence.capital_controls import ProbabilityCalibrator
from aitos.intelligence.capital_gateway import CapitalGateway
from aitos.intelligence.capital_protection import CapitalReservation, Reservation
from aitos.intelligence.opportunity_outcomes import DirectionalFunnelStore
from aitos.logging_setup import get_logger
from aitos.models.trade import Opportunity, Trade, TradeLifecycleState

logger = get_logger("aitos.intelligence.capital_runtime")

if TYPE_CHECKING:
    # Deferred to a function-local import in install_capital_guard() below:
    # aitos.trading.lifecycle -> aitos.kernel.ai_kernel ->
    # aitos.intelligence.contextual_decision -> aitos.intelligence
    # (this module's own package) -> aitos.intelligence.capital_runtime, so
    # importing TradeLifecycle at module level here closes a real import
    # cycle. It only actually failed for a few entry points (`import
    # aitos.trading`, `import aitos.kernel`, `import
    # aitos.trading.lifecycle` directly) because aitos.app / aitos.intelligence
    # happened to establish a safe order first -- but that made it fragile to
    # any future reordering, not fixed. `from __future__ import annotations`
    # above means the `self: TradeLifecycle` hint below never needed the
    # runtime binding anyway.
    from aitos.trading.lifecycle import TradeLifecycle

_ORIGINAL_ATTR = "_aitos_capital_original_submit_opportunity"
_GATEWAY_ATTR = "_aitos_capital_gateway"
_FUNNEL_ATTR = "_aitos_directional_funnel"
_FUNNEL_LOCK = RLock()


def _funnel_store(self: TradeLifecycle) -> DirectionalFunnelStore:
    with _FUNNEL_LOCK:
        store = getattr(self, _FUNNEL_ATTR, None)
        if store is None:
            store = DirectionalFunnelStore(
                get_model_data_dir() / "directional_funnel.sqlite3"
            )
            setattr(self, _FUNNEL_ATTR, store)
        return store


def _record_funnel_sync(
    self: TradeLifecycle,
    *,
    symbol: str,
    side: str,
    stage: str,
    accepted: bool,
    reason: str,
    details: dict[str, Any] | None = None,
) -> None:
    _funnel_store(self).record(
        symbol=symbol,
        side=side,
        stage=stage,
        accepted=accepted,
        reason=reason,
        details=details,
    )


async def _record_funnel(
    self: TradeLifecycle,
    *,
    symbol: str,
    side: str,
    stage: str,
    accepted: bool,
    reason: str,
    details: dict[str, Any] | None = None,
) -> None:
    try:
        await asyncio.to_thread(
            _record_funnel_sync,
            self,
            symbol=symbol,
            side=side,
            stage=stage,
            accepted=accepted,
            reason=reason,
            details=details,
        )
    except Exception:
        # The ledger is diagnostic only; it must never veto or delay a trade.
        return


def _rejected_trade(opportunity: Opportunity, reason: str) -> Trade:
    now = datetime.now(timezone.utc).isoformat()
    return Trade(
        trade_id=f"capital-reject-{opportunity.opportunity_id}",
        symbol=opportunity.symbol,
        side=opportunity.side,
        entry_price=opportunity.entry_price,
        quantity=0.0,
        leverage=1.0,
        position_size_usd=0.0,
        risk_amount_usd=0.0,
        strategy_id=opportunity.strategy_id,
        agent_consensus=dict(opportunity.agent_consensus),
        explanation=opportunity.rationale,
        sl_price=opportunity.stop_loss_price,
        tp_price=(
            opportunity.take_profit_levels[0]
            if opportunity.take_profit_levels
            else opportunity.entry_price
        ),
        state=TradeLifecycleState.REJECTED,
        entry_time=now,
        take_profit_levels=list(opportunity.take_profit_levels),
        regime=opportunity.regime,
        rejection_reason=reason,
    )


def _capital_reason(decision: Any) -> str:
    reasons = getattr(decision, "rejection_reasons", None)
    if reasons:
        return "capital_objective: " + "; ".join(str(item) for item in reasons)
    return "capital_objective: opportunity not allocated"


def _capital_gate_diagnostics(
    *,
    gateway: CapitalGateway,
    opportunity: Opportunity,
    decision: Any,
    fee_bps: float,
    slippage_bps: float,
    funding_bps: float,
) -> dict[str, Any]:
    """Expose the full economic inputs behind each capital decision.

    Without predicted loss probability, gross return, expected loss and the
    probability provenance, a `loss_probability_above_limit` rejection cannot
    be distinguished from a calibration or configuration defect. These fields
    are observational only; they never alter gate behavior.
    """
    consensus = opportunity.agent_consensus
    try:
        estimate = gateway.estimate_opportunity(
            opportunity,
            fee_bps=fee_bps,
            slippage_bps=slippage_bps,
            funding_bps=funding_bps,
        )
    except (TypeError, ValueError, ArithmeticError):
        estimate = None
    diagnostics = {
        "expected_net_edge_pct": decision.expected_net_edge_pct,
        "total_cost_pct": decision.total_cost_pct,
        "composite_score": decision.composite_score,
        "growth_score": decision.growth_score,
        "protection_score": decision.protection_score,
        "rejection_reasons": list(decision.rejection_reasons),
        "decision_eligible": bool(decision.eligible),
        "decision_rationale": list(decision.rationale),
        "predicted_loss_probability": (
            estimate.loss_probability if estimate is not None else None
        ),
        "expected_gross_return_pct": (
            estimate.expected_gross_return_pct if estimate is not None else None
        ),
        "expected_loss_pct": (
            estimate.expected_loss_pct if estimate is not None else None
        ),
        "fee_bps": fee_bps,
        "slippage_bps": estimate.slippage_bps if estimate is not None else None,
        "funding_bps": funding_bps,
        "loss_probability_source": (
            "consensus"
            if consensus.get("loss_probability") is not None
            else "1_minus_confidence"
        ),
        "calibration_samples": getattr(gateway.calibrator, "samples", 0),
        "candidate_id": consensus.get("candidate_id"),
        "opportunity_id": opportunity.opportunity_id,
    }
    # The decision uses the age-decayed estimate. Preserve those exact inputs
    # beside the un-decayed opportunity estimate so a rejection can be
    # attributed to freshness/decay rather than misread as an allocation bug.
    for item in getattr(decision, "rationale", ()) or ():
        if item.startswith("opportunity_age_seconds="):
            try:
                diagnostics["opportunity_age_seconds"] = float(item.split("=", 1)[1])
            except (TypeError, ValueError):
                pass
        elif item.startswith("opportunity_decay_factor="):
            try:
                diagnostics["opportunity_decay_factor"] = float(item.split("=", 1)[1])
            except (TypeError, ValueError):
                pass
        elif item.startswith("gross_return="):
            try:
                diagnostics["decayed_expected_gross_return_pct"] = float(
                    item.split("=", 1)[1].removesuffix("%")
                )
            except (TypeError, ValueError):
                pass
    return diagnostics


def _portfolio_consensus(portfolio: Any, opportunity: Opportunity) -> dict[str, Any]:
    """Normalize portfolio state for the final capital boundary."""
    consensus = dict(opportunity.agent_consensus)
    if hasattr(portfolio, "peak_equity_usd"):
        consensus["equity_peak_usd"] = float(portfolio.peak_equity_usd)
    if hasattr(portfolio, "regime"):
        consensus["runtime_regime"] = str(portfolio.regime)
    if hasattr(portfolio, "volatility_percentile"):
        consensus["volatility_score"] = max(
            0.0, min(1.0, float(portfolio.volatility_percentile) / 100.0)
        )
    if hasattr(portfolio, "daily_pnl_pct"):
        consensus["daily_pnl_pct"] = float(portfolio.daily_pnl_pct)
    if hasattr(portfolio, "consecutive_losses"):
        consensus["consecutive_losses"] = int(portfolio.consecutive_losses)
    for field_name in (
        "leverage",
        "liquidation_buffer_pct",
        "return_observations",
        "decision_at",
    ):
        value = getattr(portfolio, field_name, None)
        if value is not None:
            if field_name == "return_observations":
                consensus[field_name] = tuple(value)[-1_000:]
            else:
                consensus[field_name] = value
    positions = getattr(portfolio, "positions", ()) or ()
    equity = float(getattr(portfolio, "equity_usd", 0.0) or 0.0)
    if not isfinite(equity) or equity <= 0:
        raise ValueError("portfolio equity must be finite and positive")
    # The live portfolio is authoritative; scanner-supplied exposure snapshots
    # may be stale by the time the final lifecycle gate is reached.
    # Preserve all same-symbol exposures. A single exposure keeps the
    # historical symbol key; hedge/multi-position symbols use side-qualified
    # keys and same-side rows are conservatively aggregated.
    grouped_positions: dict[str, dict[str, float | str | None]] = {}
    for position in positions:
        symbol = str(getattr(position, "symbol", "") or "").strip().upper()
        if not symbol:
            raise ValueError("open position is missing its instrument identity")
        risk_amount_raw = getattr(position, "risk_amount_usd", None)
        if risk_amount_raw is None or equity <= 0:
            raise ValueError(f"open position risk is unknown: {symbol}")
        risk_amount = float(risk_amount_raw)
        if not isfinite(risk_amount) or risk_amount <= 0:
            raise ValueError(
                f"open position risk must be finite and positive: {symbol}"
            )
        side_raw = getattr(position, "side", None)
        side = str(side_raw).upper() if side_raw is not None else None
        if side not in {None, "LONG", "SHORT"}:
            raise ValueError(f"open position side is invalid: {symbol}")
        group = f"{symbol}:{side or 'UNKNOWN'}"
        current = grouped_positions.setdefault(
            group, {"symbol": symbol, "side": side, "risk_amount_usd": 0.0}
        )
        current["risk_amount_usd"] = float(current["risk_amount_usd"]) + risk_amount

    by_symbol: dict[str, list[tuple[str, dict[str, float | str | None]]]] = {}
    for group, exposure in grouped_positions.items():
        by_symbol.setdefault(str(exposure["symbol"]), []).append((group, exposure))
    consensus["position_risk_pct"] = {}
    consensus["position_sides"] = {}
    consensus["position_instruments"] = {}
    for symbol, exposures in by_symbol.items():
        for group, exposure in exposures:
            key = symbol if len(exposures) == 1 else group
            risk_pct = float(exposure["risk_amount_usd"]) / equity * 100.0
            consensus["position_risk_pct"][key] = risk_pct
            consensus["position_instruments"][key] = symbol
            if exposure["side"] is not None:
                consensus["position_sides"][key] = str(exposure["side"])
    pending_orders = tuple(getattr(portfolio, "pending_orders", ()) or ())
    pending_ids: set[str] = set()
    consensus["pending_order_risk_pct"] = {}
    consensus["pending_order_symbols"] = {}
    consensus["pending_order_sides"] = {}
    for pending in pending_orders:
        order_id = str(getattr(pending, "order_id", "") or "")
        symbol = str(getattr(pending, "symbol", "") or "").strip().upper()
        side = str(getattr(pending, "side", "") or "").upper()
        risk_amount = float(getattr(pending, "risk_amount_usd", -1.0))
        if (
            not order_id
            or order_id in pending_ids
            or not symbol
            or side not in {"LONG", "SHORT"}
            or not isfinite(risk_amount)
            or equity <= 0
            or (
                float(getattr(pending, "remaining_notional_usd", 0.0) or 0.0) > 0
                and risk_amount <= 0
            )
            or risk_amount < 0
        ):
            raise ValueError("invalid, unpriced, or duplicate pending order exposure")
        pending_ids.add(order_id)
        consensus["pending_order_risk_pct"][f"pending:{order_id}"] = (
            risk_amount / equity * 100.0
        )
        consensus["pending_order_symbols"][f"pending:{order_id}"] = symbol
        consensus["pending_order_sides"][f"pending:{order_id}"] = side
    if (
        "correlations" not in consensus
        and not consensus.get("return_observations")
        and positions
    ):
        pairwise = getattr(portfolio, "max_pairwise_correlation", None)
        if pairwise is not None and float(pairwise) > 0.0:
            consensus["correlations"] = {
                f"{getattr(position, 'symbol', '')}:{opportunity.symbol}": float(
                    pairwise
                )
                for position in positions
                if getattr(position, "symbol", "")
            }
    return consensus


async def _hard_limit_reason(
    self: TradeLifecycle, portfolio: Any, opportunity: Opportunity
) -> str | None:
    """Return a hard-cap reason while preserving RiskEngine emergency effects."""
    risk_engine = getattr(self, "_risk_engine", None)
    if risk_engine is None:
        return None
    try:
        breaches = risk_engine.check_limits(portfolio)
    except Exception as exc:
        await _record_funnel(
            self,
            symbol=opportunity.symbol,
            side=opportunity.side.value,
            stage="risk_engine_gate",
            accepted=False,
            reason="risk_engine_check_failed",
            details={"error": str(exc)[:500]},
        )
        return f"risk engine unavailable: {type(exc).__name__}"
    breach = next(
        (item for item in breaches if getattr(item, "is_hard_cap", False)), None
    )
    if breach is None:
        return None
    try:
        await risk_engine.assess(portfolio)
    except Exception:
        pass
    return f"hard limit breach: {breach.message}"


def _reconcile_open_position_reservations(
    lifecycle: Any, gateway: CapitalGateway
) -> None:
    """Restore durable capital coverage for every already-open position.

    Paper reservations must survive process restarts just like live exposure.
    Expired leases can be reclaimed by the new owner; unexpired leases owned by
    another runtime remain fenced and fail closed.
    """
    for trade in lifecycle.get_open_trades():
        symbol = str(getattr(trade, "symbol", "") or "").strip().upper()
        position_size = float(getattr(trade, "position_size_usd", 0.0) or 0.0)
        leverage = float(getattr(trade, "leverage", 0.0) or 0.0)
        risk_budget = float(getattr(trade, "risk_amount_usd", 0.0) or 0.0)
        if (
            not symbol
            or not all(
                isfinite(value) for value in (position_size, leverage, risk_budget)
            )
            or position_size <= 0
            or leverage <= 0
            or risk_budget <= 0
        ):
            trade_id = str(getattr(trade, "trade_id", "unknown"))
            raise ValueError(
                f"open trade {trade_id} has invalid capital reservation exposure"
            )
        gateway.reservation.restore_confirmed_exposure(
            Reservation(
                symbol,
                position_size / leverage,
                risk_budget,
            )
        )


def install_capital_guard() -> None:
    """Install the capital gate exactly once on TradeLifecycle."""
    from aitos.trading.lifecycle import TradeLifecycle

    if hasattr(TradeLifecycle, _ORIGINAL_ATTR):
        return

    original = TradeLifecycle.submit_opportunity
    setattr(TradeLifecycle, _ORIGINAL_ATTR, original)

    @wraps(original)
    async def guarded_submit(
        self: TradeLifecycle,
        opportunity: Opportunity,
        portfolio: Any,
        *args: Any,
        **kwargs: Any,
    ) -> Trade:
        trace_id = str(opportunity.agent_consensus.get("trace_id") or "")

        async def record_gate(**event: Any) -> None:
            details = dict(event.get("details") or {})
            if trace_id:
                details.setdefault("trace_id", trace_id)
            event["details"] = details
            await _record_funnel(self, **event)

        # Validate the financial snapshot before choosing a user-facing rejection
        # reason. Still run the RiskEngine gate below even when the snapshot is
        # malformed so its emergency assessment side effects are not skipped.
        portfolio_error: str | None = None
        portfolio_consensus: dict[str, Any] | None = None
        try:
            portfolio_consensus = _portfolio_consensus(portfolio, opportunity)
        except (TypeError, ValueError, ArithmeticError) as exc:
            portfolio_error = (
                f"capital_objective: portfolio exposure unavailable: {exc}"
            )

        hard_limit_reason = await _hard_limit_reason(self, portfolio, opportunity)
        if portfolio_error is not None:
            await record_gate(
                symbol=opportunity.symbol,
                side=opportunity.side.value,
                stage="capital_gate",
                accepted=False,
                reason=portfolio_error,
            )
            return _rejected_trade(opportunity, portfolio_error)
        if hard_limit_reason is not None:
            await record_gate(
                symbol=opportunity.symbol,
                side=opportunity.side.value,
                stage="risk_gate",
                accepted=False,
                reason=hard_limit_reason,
            )
            return _rejected_trade(opportunity, hard_limit_reason)
        await record_gate(
            symbol=opportunity.symbol,
            side=opportunity.side.value,
            stage="risk_gate",
            accepted=True,
            reason="hard_limits_clear",
        )

        equity = float(getattr(portfolio, "equity_usd", 0.0) or 0.0)
        if not isfinite(equity) or equity <= 0:
            reason = "capital_objective: invalid or unavailable equity"
            await record_gate(
                symbol=opportunity.symbol,
                side=opportunity.side.value,
                stage="capital_gate",
                accepted=False,
                reason=reason,
            )
            return _rejected_trade(opportunity, reason)

        assert portfolio_consensus is not None
        protected_opportunity = replace(
            opportunity,
            agent_consensus=portfolio_consensus,
        )
        gateway = getattr(self, _GATEWAY_ATTR, None)
        if gateway is None:
            owner_id = (
                os.getenv("AITOS_PAPER_CAPITAL_OWNER_ID", "aitos-paper").strip()
                or "aitos-paper"
            )
            gateway = CapitalGateway(
                reservation=CapitalReservation(
                    path=get_model_data_dir() / "capital_reservations.sqlite3",
                    owner_id=owner_id,
                ),
                calibrator=ProbabilityCalibrator(
                    path=get_model_data_dir()
                    / "capital_probability_calibration.sqlite3"
                ),
            )
            setattr(self, _GATEWAY_ATTR, gateway)

        if not getattr(self, "_aitos_capital_reservations_reconciled", False):
            try:
                _reconcile_open_position_reservations(self, gateway)
                setattr(self, "_aitos_capital_reservations_reconciled", True)
            except (TypeError, ValueError, ArithmeticError) as exc:
                logger.critical(
                    "open-position capital reservation reconciliation failed (%s)",
                    type(exc).__name__,
                    extra={"error": str(exc)},
                )
                reason = (
                    "capital_objective: open_position_reservation_reconciliation_failed"
                )
                await record_gate(
                    symbol=opportunity.symbol,
                    side=opportunity.side.value,
                    stage="capital_gate",
                    accepted=False,
                    reason=reason,
                )
                return _rejected_trade(protected_opportunity, reason)

        reservation_held = False
        try:
            execution_costs = dict(
                protected_opportunity.agent_consensus.get("execution_costs") or {}
            )
            fee_bps = float(execution_costs.get("fee_bps", 10.0))
            slippage_bps = float(execution_costs.get("slippage_bps", 5.0))
            funding_bps = float(execution_costs.get("funding_bps", 0.0))
            decision, allocation = gateway.authorize_opportunity(
                equity,
                protected_opportunity,
                fee_bps=fee_bps,
                slippage_bps=slippage_bps,
                funding_bps=funding_bps,
            )
        except (TypeError, ValueError, ArithmeticError) as exc:
            reason = f"capital_objective: {exc}"
            await record_gate(
                symbol=opportunity.symbol,
                side=opportunity.side.value,
                stage="capital_gate",
                accepted=False,
                reason=reason,
            )
            return _rejected_trade(protected_opportunity, reason)

        gate_diagnostics = _capital_gate_diagnostics(
            gateway=gateway,
            opportunity=protected_opportunity,
            decision=decision,
            fee_bps=fee_bps,
            slippage_bps=slippage_bps,
            funding_bps=funding_bps,
        )
        if not decision.eligible or allocation is None:
            reason = _capital_reason(decision)
            await record_gate(
                symbol=opportunity.symbol,
                side=opportunity.side.value,
                stage="capital_gate",
                accepted=False,
                reason=reason,
                details=gate_diagnostics,
            )
            return _rejected_trade(protected_opportunity, reason)
        await record_gate(
            symbol=opportunity.symbol,
            side=opportunity.side.value,
            stage="capital_gate",
            accepted=True,
            reason="capital_authorized",
            details={**gate_diagnostics, "risk_budget_usd": allocation.risk_budget_usd},
        )

        consensus = dict(protected_opportunity.agent_consensus)
        # Historical returns are an input to this one decision, not trade
        # metadata; keeping them on every position would inflate the ledger.
        consensus.pop("return_observations", None)
        consecutive_losses = max(
            0, int(protected_opportunity.agent_consensus.get("consecutive_losses", 0))
        )
        risk_reduction_multiplier = (
            gateway.controls.risk_reduction_multiplier
            if consecutive_losses >= gateway.controls.risk_reduction_after_losses
            else 1.0
        )
        raw_loss_probability = protected_opportunity.agent_consensus.get(
            "loss_probability"
        )
        if raw_loss_probability is None:
            raw_loss_probability = 1.0 - float(protected_opportunity.confidence)
        predicted_loss_probability = gateway.calibrator.calibrate(
            float(raw_loss_probability)
        )
        consensus["capital_objective"] = {
            "eligible": True,
            "composite_score": decision.composite_score,
            "expected_net_edge_pct": decision.expected_net_edge_pct,
            "predicted_loss_probability": predicted_loss_probability,
            "risk_budget_usd": allocation.risk_budget_usd,
            "capital_usd": allocation.capital_usd,
            "risk_budget_pct": (allocation.risk_budget_usd / equity) * 100.0,
            "risk_reduction_multiplier": risk_reduction_multiplier,
        }
        authorized = replace(protected_opportunity, agent_consensus=consensus)
        try:
            if not gateway.pin(opportunity.symbol):
                raise RuntimeError("capital reservation lost before submission")
            trade = await original(self, authorized, portfolio, *args, **kwargs)
        except BaseException as exc:
            from aitos.execution.intent_store import ExecutionUncertainError

            # Cancellation or failure does not prove that a venue side effect
            # failed. Keep ownership when evidence is uncertain or a position
            # was already installed before a later publish/protection failure.
            reservation_held = isinstance(exc, ExecutionUncertainError)
            if reservation_held and self._order_executor.requires_exchange_execution:
                self._execution_recovery_required = True
            try:
                reservation_held = (
                    reservation_held
                    or self._order_executor.has_unresolved_orders(opportunity.symbol)
                    or any(
                        t.symbol == opportunity.symbol for t in self.get_open_trades()
                    )
                )
            except Exception:
                reservation_held = True
            if reservation_held:
                try:
                    gateway.pin(opportunity.symbol)
                except Exception as pin_error:
                    logger.error(
                        "capital retention reaffirmation failed (%s)",
                        type(pin_error).__name__,
                    )
            if not isinstance(exc, Exception):
                raise
            await record_gate(
                symbol=opportunity.symbol,
                side=opportunity.side.value,
                stage="lifecycle_open",
                accepted=False,
                reason="lifecycle_exception",
            )
            raise
        else:
            accepted = trade.state == TradeLifecycleState.POSITION_OPENED
            if accepted:
                gateway.reservation.restore_confirmed_exposure(
                    Reservation(
                        trade.symbol,
                        trade.position_size_usd / trade.leverage,
                        trade.risk_amount_usd,
                    )
                )
            rejection_reason = str(trade.rejection_reason or trade.state.value)
            stage = (
                "risk_engine_gate"
                if "risk veto" in rejection_reason
                or "hard limit breach" in rejection_reason
                else (
                    "governance_gate"
                    if "governance denied" in rejection_reason
                    else "lifecycle_open"
                )
            )
            await record_gate(
                symbol=opportunity.symbol,
                side=opportunity.side.value,
                stage=stage,
                accepted=accepted,
                reason="position_opened" if accepted else rejection_reason,
                details={"trade_id": trade.trade_id},
            )
            reservation_held = accepted
            return trade
        finally:
            # An open position retains its capital lease until close. Failed
            # authorization/submission releases the temporary reservation.
            if not reservation_held and not any(
                t.symbol == opportunity.symbol for t in self.get_open_trades()
            ):
                gateway.release(opportunity.symbol)

    @wraps(guarded_submit)
    async def owned_submit(self, opportunity, portfolio, *args, **kwargs):
        if not self._order_executor.requires_exchange_execution:
            return await guarded_submit(self, opportunity, portfolio, *args, **kwargs)
        if not getattr(self, "_accepting_live_submissions", True):
            raise RuntimeError(
                "live lifecycle is draining; new submissions are blocked"
            )
        # The entire capital -> execution -> protection -> durable application
        # transition owns its lifetime, not the HTTP/event caller's wait.
        task = asyncio.create_task(
            guarded_submit(self, opportunity, portfolio, *args, **kwargs)
        )
        tasks = getattr(self, "_live_submission_tasks", None)
        if tasks is None:
            tasks = self._live_submission_tasks = set()
        tasks.add(task)

        def settle(finished):
            tasks.discard(finished)
            if not finished.cancelled():
                finished.exception()

        task.add_done_callback(settle)
        return await asyncio.shield(task)

    TradeLifecycle.submit_opportunity = owned_submit  # type: ignore[method-assign]


# NOT called eagerly here anymore -- see aitos/trading/__init__.py, which
# calls this once TradeLifecycle is fully defined. Calling it at this
# module's own import time was the other half of a real circular import
# (aitos.trading -> aitos.kernel -> aitos.intelligence ->
# aitos.intelligence.capital_runtime -> aitos.trading.lifecycle, closing the
# loop before TradeLifecycle existed yet). It only "worked" for entry points
# that happened to import aitos.app or aitos.intelligence first; importing
# aitos.trading, aitos.kernel, or aitos.trading.lifecycle directly, as the
# first import in a process, raised ImportError.
