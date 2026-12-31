"""Bridge strategy opportunities into the capital objective and protection gate."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
import json
from math import isfinite
from typing import Any

from aitos.intelligence.capital_controls import (
    CapitalCircuitBreaker,
    CapitalControlConfig,
    ProbabilityCalibrator,
    execution_cost_bps,
    opportunity_age_seconds,
)
from aitos.intelligence.capital_objective import (
    CapitalAllocation,
    CapitalAllocator,
    CapitalDecision,
    CapitalObjective,
    OpportunityEstimate,
)
from aitos.intelligence.capital_protection import (
    CapitalReservation,
    PortfolioProtection,
    PortfolioRiskSnapshot,
    Reservation,
)
from aitos.intelligence.point_in_time_risk import PointInTimeCorrelationEstimator
from aitos.models.trade import Opportunity, TradeSide


@dataclass(frozen=True)
class CapitalGatewayResult:
    decisions: tuple[CapitalDecision, ...]
    allocations: tuple[CapitalAllocation, ...]

    def allocation_for(self, symbol: str) -> CapitalAllocation | None:
        return next((a for a in self.allocations if a.symbol == symbol), None)


class CapitalGateway:
    """Single decision boundary between strategy evidence and capital use."""

    def __init__(
        self,
        objective: CapitalObjective | None = None,
        allocator: CapitalAllocator | None = None,
        protection: PortfolioProtection | None = None,
        reservation: CapitalReservation | None = None,
        controls: CapitalControlConfig | None = None,
        calibrator: ProbabilityCalibrator | None = None,
    ) -> None:
        self.objective = objective or CapitalObjective()
        self.allocator = allocator or CapitalAllocator(self.objective)
        self.protection = protection or PortfolioProtection()
        self.reservation = reservation or CapitalReservation()
        self.controls = controls or CapitalControlConfig()
        self.circuit_breaker = CapitalCircuitBreaker(self.controls)
        self.calibrator = calibrator or ProbabilityCalibrator(self.controls)

    def estimate_opportunity(
        self,
        opportunity: Opportunity,
        *,
        fee_bps: float = 10.0,
        slippage_bps: float = 5.0,
        funding_bps: float = 0.0,
    ) -> OpportunityEstimate:
        """Build a conservative economic estimate using current execution conditions."""
        entry = float(opportunity.entry_price)
        if not isfinite(entry) or entry <= 0:
            raise ValueError("opportunity entry_price must be finite and positive")
        if not opportunity.take_profit_levels:
            raise ValueError("opportunity requires at least one take-profit level")
        tp = float(opportunity.take_profit_levels[0])
        stop = float(opportunity.stop_loss_price)
        if not isfinite(tp) or not isfinite(stop) or tp <= 0 or stop <= 0:
            raise ValueError("opportunity TP/SL prices must be finite and positive")

        if opportunity.side == TradeSide.LONG:
            gross = (tp - entry) / entry * 100.0
        else:
            gross = (entry - tp) / entry * 100.0
        expected_loss = abs(entry - stop) / entry * 100.0
        consensus: dict[str, Any] = opportunity.agent_consensus
        raw_probability = consensus.get("loss_probability")
        if raw_probability is None:
            raw_probability = 1.0 - float(opportunity.confidence)
        probability = self.calibrator.calibrate(float(raw_probability))
        liquidity = max(0.0, min(10.0, float(consensus.get("liquidity_score", 5.0))))
        volatility = consensus.get("volatility_score")
        effective_slippage = execution_cost_bps(
            base_fee_bps=fee_bps,
            base_slippage_bps=slippage_bps,
            liquidity_score=liquidity,
            volatility_score=volatility,
            config=self.controls,
        ) - max(0.0, float(fee_bps))
        return OpportunityEstimate(
            symbol=opportunity.symbol,
            expected_gross_return_pct=max(0.0, gross),
            expected_loss_pct=max(0.0, expected_loss),
            loss_probability=max(0.0, min(1.0, probability)),
            fee_bps=max(0.0, float(fee_bps)),
            slippage_bps=max(0.0, effective_slippage),
            funding_bps=float(funding_bps),
            liquidity_score=liquidity,
            confidence=max(0.0, min(1.0, float(opportunity.confidence))),
            regime_fit=max(
                0.0, min(10.0, float(consensus.get("regime_fit_score", 5.0)))
            ),
            metadata={
                "opportunity_id": opportunity.opportunity_id,
                "detected_at": opportunity.detected_at,
                "side": opportunity.side.value,
                "regime": opportunity.regime or consensus.get("runtime_regime"),
                "volatility_score": volatility,
                "equity_peak_usd": consensus.get("equity_peak_usd"),
                "position_risk_pct": consensus.get("position_risk_pct", {}),
                "position_sides": consensus.get("position_sides", {}),
                "position_instruments": consensus.get("position_instruments", {}),
                "pending_order_risk_pct": consensus.get("pending_order_risk_pct", {}),
                "pending_order_symbols": consensus.get("pending_order_symbols", {}),
                "pending_order_sides": consensus.get("pending_order_sides", {}),
                "correlations": consensus.get("correlations", {}),
                "daily_pnl_pct": consensus.get("daily_pnl_pct", 0.0),
                "consecutive_losses": consensus.get("consecutive_losses", 0),
                "leverage": consensus.get("leverage", 1.0),
                "liquidation_buffer_pct": consensus.get("liquidation_buffer_pct"),
                "return_observations": consensus.get("return_observations", ()),
                "decision_at": consensus.get("decision_at") or opportunity.detected_at,
                "funding_bps": float(funding_bps),
            },
        )

    @staticmethod
    def _snapshot(
        equity_usd: float, estimate: OpportunityEstimate
    ) -> PortfolioRiskSnapshot:
        metadata = estimate.metadata
        if not isfinite(float(equity_usd)) or float(equity_usd) <= 0:
            raise ValueError("portfolio equity must be finite and positive")
        peak = float(metadata.get("equity_peak_usd") or equity_usd)
        if not isfinite(peak) or peak <= 0:
            raise ValueError("portfolio peak equity must be finite and positive")
        positions: dict[str, float] = {}
        for key, value in dict(metadata.get("position_risk_pct") or {}).items():
            identity = str(key).strip()
            risk_pct = float(value)
            if not identity or not isfinite(risk_pct) or risk_pct <= 0:
                raise ValueError(
                    "open position risk projection must be finite and positive"
                )
            positions[identity] = risk_pct
        correlations: dict[tuple[str, str], float] = {}
        for key, value in dict(metadata.get("correlations") or {}).items():
            if isinstance(key, (tuple, list)) and len(key) == 2:
                correlations[(str(key[0]), str(key[1]))] = float(value)
            elif isinstance(key, str) and ":" in key:
                a, b = key.split(":", 1)
                correlations[(a, b)] = float(value)
        position_sides = {
            str(k): str(v).upper()
            for k, v in dict(metadata.get("position_sides") or {}).items()
        }
        position_instruments = {
            str(key): str(value)
            for key, value in dict(metadata.get("position_instruments") or {}).items()
        }
        for key in positions:
            position_instruments.setdefault(key, key)
        pending_risk = dict(metadata.get("pending_order_risk_pct") or {})
        pending_symbols = dict(metadata.get("pending_order_symbols") or {})
        pending_sides = dict(metadata.get("pending_order_sides") or {})
        if not (set(pending_risk) == set(pending_symbols) == set(pending_sides)):
            raise ValueError("pending order risk projection identity mismatch")
        for order_key, risk_value in pending_risk.items():
            risk_pct = float(risk_value)
            instrument = str(pending_symbols[order_key])
            side = str(pending_sides[order_key]).upper()
            if (
                not instrument
                or side not in {"LONG", "SHORT"}
                or not isfinite(risk_pct)
                or risk_pct <= 0
            ):
                raise ValueError(
                    "pending order risk projection must be finite and positive"
                )
            positions[str(order_key)] = risk_pct
            position_sides[str(order_key)] = side
            position_instruments[str(order_key)] = instrument
        if not correlations and metadata.get("return_observations"):
            decision_at = metadata.get("decision_at")
            if decision_at is not None:
                cutoff = (
                    decision_at
                    if isinstance(decision_at, datetime)
                    else datetime.fromisoformat(str(decision_at).replace("Z", "+00:00"))
                )
                if cutoff.tzinfo is None:
                    raise ValueError("decision_at must be timezone-aware")
                correlations = PointInTimeCorrelationEstimator().estimate(
                    metadata["return_observations"], as_of=cutoff
                )
        return PortfolioRiskSnapshot(
            equity_usd,
            peak,
            positions,
            correlations,
            position_sides,
            position_instruments,
        )

    def _include_in_flight_reservations(
        self,
        snapshot: PortfolioRiskSnapshot,
        *,
        equity_usd: float,
        reservations: tuple[Reservation, ...] | None = None,
    ) -> PortfolioRiskSnapshot:
        """Project reserved-but-not-yet-open candidates into correlation risk.

        A reservation for a symbol already represented by the live position
        snapshot is not counted twice. Other reservations are included with
        unknown side metadata, which deliberately receives no hedge credit.
        """
        if not isfinite(equity_usd) or equity_usd <= 0:
            return snapshot
        positions = dict(snapshot.position_risk_pct)
        instruments = dict(snapshot.position_instruments or {})
        active_reservations = (
            self.reservation.snapshot() if reservations is None else reservations
        )
        known_symbols = {instruments.get(key, key).upper() for key in positions}
        for reservation in active_reservations:
            symbol = str(reservation.symbol)
            if symbol.upper() in known_symbols:
                continue
            risk_pct = max(0.0, float(reservation.risk_budget_usd)) / equity_usd * 100.0
            if risk_pct > 0:
                positions[symbol] = risk_pct
                instruments[symbol] = symbol
                known_symbols.add(symbol.upper())
        if positions == snapshot.position_risk_pct and instruments == (
            snapshot.position_instruments or {}
        ):
            return snapshot
        return replace(
            snapshot,
            position_risk_pct=positions,
            position_instruments=instruments,
        )

    def assert_reservations_cover(
        self, required: tuple[Reservation, ...] | list[Reservation]
    ) -> dict[str, Reservation]:
        """Verify every confirmed open exposure has an owned durable reservation.

        Larger reservations are accepted as conservative. Missing or
        under-sized reservations fail closed; this method never creates,
        releases, renews or mutates a reservation.
        """
        if not isinstance(required, (tuple, list)):
            raise TypeError("required reservation sequence is required")
        normalized: list[tuple[str, Reservation]] = []
        seen_symbols: set[str] = set()
        for item in required:
            if not isinstance(item, Reservation):
                raise TypeError("required exposure must use Reservation")
            symbol = str(item.symbol).strip().upper()
            if not symbol or symbol in seen_symbols:
                raise ValueError("required reservation symbols must be unique")
            seen_symbols.add(symbol)
            values = (item.capital_usd, item.risk_budget_usd)
            if any(not isfinite(float(value)) or float(value) < 0 for value in values):
                raise ValueError(
                    "required reservation values must be finite and non-negative"
                )
            normalized.append((symbol, item))

        verified: dict[str, Reservation] = {}
        for symbol, item in normalized:
            actual = self.reservation.get(symbol)
            if actual is None:
                raise RuntimeError(
                    f"confirmed exposure has no owned reservation: {symbol}"
                )
            actual_values = (actual.capital_usd, actual.risk_budget_usd)
            if any(
                not isfinite(float(value)) or float(value) < 0
                for value in actual_values
            ):
                raise RuntimeError(f"owned reservation is corrupt: {symbol}")
            if (
                actual.capital_usd + 1e-8 < item.capital_usd
                or actual.risk_budget_usd + 1e-8 < item.risk_budget_usd
            ):
                raise RuntimeError(
                    f"owned reservation under-covers confirmed exposure: {symbol}"
                )
            verified[symbol] = actual
        return verified

    def evaluate(
        self,
        equity_usd: float,
        estimates: list[OpportunityEstimate],
        *,
        max_positions: int = 3,
    ) -> CapitalGatewayResult:
        decisions: list[CapitalDecision] = []
        eligible_estimates: list[OpportunityEstimate] = []
        decay_diagnostics: dict[str, tuple[float, float]] = {}
        for estimate in estimates:
            metadata = estimate.metadata
            age = opportunity_age_seconds(str(metadata.get("detected_at", "")))
            if age > self.controls.opportunity_max_age_seconds:
                decisions.append(
                    CapitalDecision(
                        estimate.symbol,
                        False,
                        0.0,
                        0.0,
                        0.0,
                        round(estimate.expected_net_edge_pct, 6),
                        round(estimate.total_cost_pct, 6),
                        ("opportunity_expired",),
                        (f"age_seconds={age:.3f}",),
                    )
                )
                continue
            decay_factor = 0.5 ** (
                age / self.controls.opportunity_decay_half_life_seconds
            )
            decay_diagnostics[estimate.symbol] = (age, decay_factor)
            decayed_metadata = {
                **metadata,
                "opportunity_age_seconds": age,
                "opportunity_decay_factor": decay_factor,
            }
            estimate = replace(
                estimate,
                expected_gross_return_pct=(
                    estimate.expected_gross_return_pct * decay_factor
                ),
                confidence=estimate.confidence * decay_factor,
                metadata=decayed_metadata,
            )
            allowed, breaker_reason = self.circuit_breaker.check(
                daily_pnl_pct=float(metadata.get("daily_pnl_pct", 0.0)),
                consecutive_losses=int(metadata.get("consecutive_losses", 0)),
            )
            if not allowed:
                decisions.append(
                    CapitalDecision(
                        estimate.symbol,
                        False,
                        0.0,
                        0.0,
                        0.0,
                        round(estimate.expected_net_edge_pct, 6),
                        round(estimate.total_cost_pct, 6),
                        (breaker_reason,),
                        (),
                    )
                )
                continue
            eligible_estimates.append(estimate)
        # Keep every post-decay objective decision for diagnostics.  The
        # rank() helper intentionally returns only eligible decisions, which
        # used to erase the actual rejection reason here.  authorize_opportunity()
        # then fell back to evaluating the *un-decayed* estimate and reported
        # the misleading generic "opportunity not allocated" reason.
        ranked = [self.objective.evaluate(estimate) for estimate in eligible_estimates]
        ranked = [
            replace(
                decision,
                rationale=decision.rationale
                + (
                    f"opportunity_age_seconds={decay_diagnostics[decision.symbol][0]:.3f}",
                    f"opportunity_decay_factor={decay_diagnostics[decision.symbol][1]:.6f}",
                ),
            )
            for decision in ranked
        ]
        ranked.sort(key=lambda decision: decision.composite_score, reverse=True)
        decisions.extend(ranked)
        decision_index = {
            decision.symbol: index for index, decision in enumerate(decisions)
        }

        def reject_allocation(
            symbol: str, reason: str, details: dict[str, Any] | None = None
        ) -> None:
            index = decision_index.get(symbol)
            if index is None:
                return
            current = decisions[index]
            if not current.eligible:
                return
            rejection_reasons = tuple(
                dict.fromkeys((*current.rejection_reasons, str(reason)))
            )
            rationale = current.rationale + (f"allocation_rejection={reason}",)
            if details:
                rationale += (
                    "allocation_rejection_details="
                    + json.dumps(details, sort_keys=True, default=str),
                )
            decisions[index] = replace(
                current,
                eligible=False,
                rejection_reasons=rejection_reasons,
                rationale=rationale,
            )

        allocations = self.allocator.allocate(
            equity_usd, ranked, max_positions=max_positions
        )
        if not allocations:
            reason = (
                "max_positions_unavailable"
                if max_positions <= 0
                else "capital_allocator_no_allocation"
            )
            for decision in ranked:
                if decision.eligible:
                    reject_allocation(
                        decision.symbol,
                        reason,
                        {
                            "max_positions": max_positions,
                            "eligible_decision_count": len(ranked),
                        },
                    )
        protected: list[CapitalAllocation] = []
        by_symbol = {item.symbol: item for item in eligible_estimates}
        for allocation in allocations:
            estimate = by_symbol[allocation.symbol]
            base_snapshot = self._snapshot(equity_usd, estimate)
            snapshot = self._include_in_flight_reservations(
                base_snapshot, equity_usd=equity_usd
            )
            metadata = estimate.metadata
            loss_streak = max(0, int(metadata.get("consecutive_losses", 0)))
            streak_multiplier = (
                self.controls.risk_reduction_multiplier
                if loss_streak >= self.controls.risk_reduction_after_losses
                else 1.0
            )
            requested_pct = (
                allocation.risk_budget_usd * streak_multiplier / equity_usd * 100.0
            )
            protection_args = {
                "symbol": allocation.symbol,
                "requested_risk_pct": requested_pct,
                "side": str(metadata.get("side") or "LONG"),
                "regime": str(metadata.get("regime") or ""),
                "volatility_score": metadata.get("volatility_score"),
                "adverse_funding_pct": max(
                    0.0, float(metadata.get("funding_bps", 0.0)) / 100.0
                ),
                "liquidation_buffer_pct": metadata.get("liquidation_buffer_pct"),
                "leverage": float(metadata.get("leverage", 1.0)),
            }
            protection = self.protection.evaluate(snapshot=snapshot, **protection_args)
            if not protection.allowed:
                reject_allocation(
                    allocation.symbol,
                    protection.reason or "capital_protection_rejected",
                    {
                        "requested_risk_pct": requested_pct,
                        "allowed_risk_pct": protection.allowed_risk_pct,
                        "correlated_risk_pct": protection.correlated_risk_pct,
                        "drawdown_pct": protection.drawdown_pct,
                    },
                )
                continue
            risk_budget = equity_usd * protection.allowed_risk_pct / 100.0
            capital = risk_budget / max(
                self.objective.config.max_trade_risk_pct / 100.0, 1e-9
            )
            candidate = CapitalAllocation(
                allocation.symbol,
                round(capital, 8),
                round(risk_budget, 8),
                allocation.score,
            )
            available_capital = max(
                0.0, equity_usd - self.reservation.reserved_capital_usd
            )
            available_risk = max(
                0.0,
                equity_usd * self.objective.config.max_portfolio_risk_pct / 100.0
                - self.reservation.reserved_risk_usd,
            )
            candidate_risk_pct = candidate.risk_budget_usd / equity_usd * 100.0

            policy_diagnostics: dict[str, Any] = {}

            def risk_policy(active_reservations: tuple[Reservation, ...]) -> bool:
                projected = self._include_in_flight_reservations(
                    base_snapshot,
                    equity_usd=equity_usd,
                    reservations=active_reservations,
                )
                current = self.protection.evaluate(
                    snapshot=projected, **protection_args
                )
                allowed = (
                    current.allowed
                    and current.allowed_risk_pct + 1e-9 >= candidate_risk_pct
                )
                policy_diagnostics.update(
                    {
                        "allowed": current.allowed,
                        "reason": (
                            current.reason
                            if not current.allowed
                            else (
                                "risk_budget_exceeds_protection_allowance"
                                if not allowed
                                else "approved"
                            )
                        ),
                        "allowed_risk_pct": current.allowed_risk_pct,
                        "correlated_risk_pct": current.correlated_risk_pct,
                        "drawdown_pct": current.drawdown_pct,
                        "candidate_risk_pct": candidate_risk_pct,
                    }
                )
                return allowed

            reservation_diagnostics: dict[str, object] = {
                "available_capital_usd": available_capital,
                "available_risk_usd": available_risk,
                "requested_capital_usd": candidate.capital_usd,
                "requested_risk_budget_usd": candidate.risk_budget_usd,
            }
            reserved = self.reservation.reserve(
                Reservation(
                    candidate.symbol,
                    candidate.capital_usd,
                    candidate.risk_budget_usd,
                ),
                available_capital_usd=available_capital,
                available_risk_usd=available_risk,
                capital_limit_usd=equity_usd,
                risk_limit_usd=(
                    equity_usd * self.objective.config.max_portfolio_risk_pct / 100.0
                ),
                risk_policy=risk_policy,
                diagnostics=reservation_diagnostics,
            )
            if reserved:
                protected.append(candidate)
            else:
                reason = (
                    policy_diagnostics.get("reason")
                    if policy_diagnostics.get("allowed") is False
                    or policy_diagnostics.get("reason")
                    == "risk_budget_exceeds_protection_allowance"
                    else reservation_diagnostics.get("reason")
                ) or "capital_reservation_rejected"
                reject_allocation(
                    allocation.symbol,
                    str(reason),
                    {
                        "reservation": reservation_diagnostics,
                        "risk_policy": policy_diagnostics,
                    },
                )
        return CapitalGatewayResult(tuple(decisions), tuple(protected))

    def authorize_opportunity(
        self,
        equity_usd: float,
        opportunity: Opportunity,
        *,
        fee_bps: float = 10.0,
        slippage_bps: float = 5.0,
        funding_bps: float = 0.0,
    ) -> tuple[CapitalDecision, CapitalAllocation | None]:
        estimate = self.estimate_opportunity(
            opportunity,
            fee_bps=fee_bps,
            slippage_bps=slippage_bps,
            funding_bps=funding_bps,
        )
        result = self.evaluate(equity_usd, [estimate], max_positions=1)
        decision = next(
            (d for d in result.decisions if d.symbol == opportunity.symbol), None
        )
        if decision is None:
            decision = self.objective.evaluate(estimate)
        return decision, result.allocation_for(opportunity.symbol)

    def renew(self, symbol: str) -> bool:
        """Renew an open-position capital reservation lease."""
        return self.reservation.renew(symbol)

    def release(self, symbol: str) -> Reservation | None:
        """Release a reservation after cancellation/close."""
        return self.reservation.release(symbol)

    def pin(self, symbol: str) -> bool:
        """Submission/open exposure needs explicit release, never lease expiry."""
        return self.reservation.pin(symbol)
