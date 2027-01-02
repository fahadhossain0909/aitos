"""OpportunityScanner — multi-source market intelligence."""

from __future__ import annotations

import asyncio
import threading
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from math import isfinite, log
from typing import Any

from aitos.config.paths import get_model_data_dir
from aitos.config.tuning import TuningSettings, load_tuning_settings
from aitos.core.contracts import (
    AITOSModule,
    Event,
    EventResponse,
    HealthStatus,
    ModuleStatus,
)
from aitos.core.exceptions import ModuleNotInitializedError
from aitos.eventbus.redis_bus import EventBus
from aitos.exchange.base import ExchangeAdapter
from aitos.intelligence import indicators
from aitos.intelligence.a_stat_bridge import AStatBridge
from aitos.intelligence.amt.engine import AMTContext, AMTEngine
from aitos.intelligence.async_ttl_cache import AsyncTTLCache
from aitos.intelligence.auction import auction_context_score
from aitos.intelligence.candidate_rotation import CandidateRotationManager
from aitos.intelligence.entry_quality import (
    breakout_acceptance_score,
    relative_strength_score,
)
from aitos.intelligence.footprint_signals import FootprintSignalEngine
from aitos.intelligence.funding import funding_rate_score
from aitos.intelligence.htf_cache import HigherTimeframeCandleCache
from aitos.intelligence.liquidity_tracker import LiquidityTracker
from aitos.intelligence.live_auction import live_auction_score
from aitos.intelligence.live_scanner import LiveMarketSnapshot, LiveScannerCache
from aitos.intelligence.open_interest import oi_trend_score
from aitos.intelligence.opportunity_outcomes import (
    CandidateOutcomeStore,
    DirectionalFunnelStore,
    RankingHysteresis,
)
from aitos.intelligence.orderflow_liquidity_interaction import (
    FlowLiquidityInteractionEngine,
)
from aitos.intelligence.rest_fallback import RestFallbackCooldown
from aitos.intelligence.rest_recovery import get_shared_rest_recovery_coordinator
from aitos.intelligence.rl_policy import NeutralRLScorer, RLPolicyScorer
from aitos.intelligence.scanner_cpu import (
    compute_scanner_feature_bundle,
    compute_scanner_liquidity_bundle,
    cpu_allocation_snapshot,
    run_scanner_cpu,
    scanner_cpu_execution_snapshot,
    warm_scanner_cpu_modules,
)
from aitos.logging_setup import get_logger
from aitos.market_data.bus import MarketDataBus
from aitos.market_data.contracts import MarketEventType, MarketSource
from aitos.models.market import TradeTick
from aitos.models.trade import Opportunity, TradeSide
from aitos.statistics.decision_ledger import DecisionOutcomeLedger
from aitos.statistics.financial_ml_pipeline import FinancialMLPipeline

logger = get_logger("aitos.intelligence.scanner")
FINANCIAL_ML_CONSUMER_GROUP = "scanner-financial-ml-v1"
# Bound research fan-out so the durable trade stream can keep up with the
# selected 50-symbol universe without allowing unbounded background work.
FINANCIAL_ML_MAX_IN_FLIGHT = 64


async def _measure_event_loop_lag(
    task: asyncio.Task, *, interval_seconds: float = 0.01
) -> float:
    """Measure worst scheduling delay while a scanner task is running."""
    loop = asyncio.get_running_loop()
    interval = max(0.001, interval_seconds)
    deadline = loop.time() + interval
    maximum_lag = 0.0
    while True:
        await asyncio.sleep(max(0.0, deadline - loop.time()))
        now = loop.time()
        maximum_lag = max(maximum_lag, now - deadline)
        if task.done():
            return maximum_lag * 1000.0
        deadline = now + interval


_ACTIVE_SCAN_STAGE_CONTEXT: ContextVar[dict[str, Any] | None] = ContextVar(
    "aitos_scan_stage_context", default=None
)


def _set_active_scan_stage(stage: str) -> None:
    context = _ACTIVE_SCAN_STAGE_CONTEXT.get()
    if context is not None:
        now = time.perf_counter()
        previous_stage = context.get("stage")
        previous_started_at = context.get("stage_started_at")
        if previous_stage and previous_started_at is not None:
            durations = context.setdefault("stage_durations_ms", {})
            durations[previous_stage] = durations.get(previous_stage, 0.0) + max(
                0.0, (now - float(previous_started_at)) * 1000.0
            )
            thread_started = context.get("stage_thread_started_at")
            if thread_started is not None:
                thread_durations = context.setdefault("stage_thread_cpu_ms", {})
                thread_durations[previous_stage] = thread_durations.get(
                    previous_stage, 0.0
                ) + max(0.0, (time.thread_time() - float(thread_started)) * 1000.0)
        context["stage"] = stage
        context["stage_started_at"] = now
        context["stage_thread_started_at"] = time.thread_time()


_ACTIVE_SCAN_TRACE_ID: ContextVar[str] = ContextVar("aitos_scan_trace_id", default="")
_ACTIVE_SCAN_EVENT_ID: ContextVar[str] = ContextVar("aitos_scan_event_id", default="")


def _record_scanner_stage(
    stage: str,
    symbol: str,
    latency_ms: float,
    *,
    failed: bool = False,
    extra: dict[str, Any] | None = None,
) -> None:
    """Record bounded scanner-stage timings; diagnostics never affect results."""
    try:
        from aitos.forensics.data_flow_hooks import (
            note_trace,
            record_error,
            record_input,
            record_output,
        )

        record_input(stage, symbol=symbol)
        record_output(stage, symbol=symbol, latency_ms=max(0.0, latency_ms))
        if failed:
            record_error(stage, symbol=symbol, issue="processing_error")
        trace_extra = {"phase": "failed" if failed else "completed"}
        if extra:
            trace_extra.update(extra)
        note_trace(
            trace_id=_ACTIVE_SCAN_TRACE_ID.get() or None,
            stage=stage,
            symbol=symbol,
            latency_ms=max(0.0, latency_ms),
            event_id=_ACTIVE_SCAN_EVENT_ID.get() or None,
            extra=trace_extra,
        )
    except Exception:
        pass


async def _timed_scanner_await(
    stage: str,
    symbol: str,
    awaitable: Any,
    *,
    extra: dict[str, Any] | None = None,
) -> Any:
    """Time one exchange I/O call while preserving original exceptions."""
    started = time.perf_counter()
    _set_active_scan_stage(stage)
    try:
        result = await awaitable
    except asyncio.CancelledError:
        _record_scanner_stage(
            stage,
            symbol,
            (time.perf_counter() - started) * 1000.0,
            failed=True,
            extra={**(extra or {}), "cancelled": True},
        )
        raise
    except Exception:
        _record_scanner_stage(
            stage,
            symbol,
            (time.perf_counter() - started) * 1000.0,
            failed=True,
            extra=extra,
        )
        raise
    _record_scanner_stage(
        stage,
        symbol,
        (time.perf_counter() - started) * 1000.0,
        extra=extra,
    )
    context = _ACTIVE_SCAN_STAGE_CONTEXT.get()
    if context is not None:
        context["last_completed_stage"] = stage
        _set_active_scan_stage("scanner_between_stages")
    return result


async def _timed_scanner_context(
    stage: str,
    symbol: str,
    cache: AsyncTTLCache[str, Any],
    fetch: Any,
    *,
    timeout_seconds: float | None = None,
) -> Any:
    """Measure cache wait/fetch and retain cache-hit provenance in trace data."""
    started = time.perf_counter()
    _set_active_scan_stage(stage)
    try:
        pending = cache.get_or_fetch_with_status(symbol, fetch)
        if timeout_seconds is not None:
            value, cache_status = await asyncio.wait_for(
                pending, timeout=timeout_seconds
            )
        else:
            value, cache_status = await pending
    except asyncio.CancelledError:
        _record_scanner_stage(
            stage,
            symbol,
            (time.perf_counter() - started) * 1000.0,
            failed=True,
            extra={"cancelled": True},
        )
        raise
    except Exception:
        _record_scanner_stage(
            stage,
            symbol,
            (time.perf_counter() - started) * 1000.0,
            failed=True,
        )
        raise
    _record_scanner_stage(
        stage,
        symbol,
        (time.perf_counter() - started) * 1000.0,
        extra={"cache_status": cache_status},
    )
    context = _ACTIVE_SCAN_STAGE_CONTEXT.get()
    if context is not None:
        context["last_completed_stage"] = stage
        _set_active_scan_stage("scanner_between_stages")
    return value


TOPIC_SCAN_COMPLETE = "market.opportunity_scanned"
DEFAULT_WEIGHTS: dict[str, float] = {
    "trend_strength": 0.10,
    "liquidity_quality": 0.10,
    "order_flow_bias": 0.15,
    "auction_context": 0.10,
    "volatility": 0.05,
    "market_regime": 0.10,
    "lead_lag": 0.10,
    "funding_rate": 0.08,
    "open_interest_trend": 0.08,
    "rl_confidence": 0.04,
    "footprint_interaction": 0.10,
    "a_stat": 0.08,
    "order_book_flow_imbalance": 0.08,
    "entry_timing": 0.07,
    "breakout_acceptance": 0.07,
    "relative_strength": 0.08,
    "htf_trend_alignment": 0.10,
}
REGIME_FIT_SCORE = {
    "trending": 9.0,
    "ranging": 4.0,
    "volatile": 3.0,
    "compression": 5.5,
    "expansion": 6.5,
    "unknown": 5.0,
}

# The HTF is deliberately slower than the entry timeframe. Explicit overrides
# remain available through ScannerTuning for instruments with different cadence.
HTF_TIMEFRAME_MAP = {
    "1m": "5m",
    "3m": "15m",
    "5m": "15m",
    "15m": "1h",
    "30m": "2h",
    "1h": "4h",
    "2h": "1d",
    "4h": "1d",
    "6h": "1d",
    "8h": "1d",
    "12h": "1d",
    "1d": "1w",
    "1w": "1M",
}


def resolve_higher_timeframe(entry_timeframe: str, configured: str = "auto") -> str:
    """Resolve an explicitly configured HTF or the conservative default mapping."""
    if configured != "auto":
        return configured
    try:
        return HTF_TIMEFRAME_MAP[entry_timeframe]
    except KeyError as exc:
        raise ValueError(
            f"No automatic higher timeframe mapping for {entry_timeframe!r}; "
            "configure scanner.htf_timeframe explicitly"
        ) from exc


def higher_timeframe_alignment(
    klines: list,
    direction: TradeSide,
    *,
    min_adx: float = 25.0,
    min_di_gap: float = 5.0,
) -> tuple[bool, dict[str, Any]]:
    """Require a directional, non-choppy HTF trend aligned with the LTF entry.

    Uses only completed HTF bars. ADX measures trend strength while +DI/-DI
    supplies direction; market structure is an additional conflict veto.
    Insufficient/neutral data fails closed rather than treating missing data
    as confirmation.
    """
    diagnostics: dict[str, Any] = {
        "trend": "unknown",
        "adx": 0.0,
        "plus_di": 0.0,
        "minus_di": 0.0,
        "di_gap": 0.0,
        "structure_bias": "neutral",
        "reason": "insufficient_htf_history",
    }
    if len(klines) < 30:
        return False, diagnostics

    trend_adx = indicators.adx(klines)
    plus_di, minus_di = indicators.di_plus_minus(klines)
    di_gap = abs(plus_di - minus_di)
    structure = indicators.analyze_market_structure(klines)
    trend = "neutral"
    if trend_adx >= min_adx and di_gap >= min_di_gap:
        trend = "bullish" if plus_di > minus_di else "bearish"

    diagnostics.update(
        {
            "trend": trend,
            "adx": trend_adx,
            "plus_di": plus_di,
            "minus_di": minus_di,
            "di_gap": di_gap,
            "structure_bias": structure.bias,
            "reason": "htf_trend_aligned",
        }
    )
    if trend == "neutral":
        diagnostics["reason"] = "htf_trend_weak_or_choppy"
        return False, diagnostics
    if structure.bias in {"bullish", "bearish"} and structure.bias != trend:
        diagnostics["reason"] = "htf_structure_conflicts_with_directional_movement"
        return False, diagnostics

    aligned = (trend == "bullish" and direction == TradeSide.LONG) or (
        trend == "bearish" and direction == TradeSide.SHORT
    )
    if not aligned:
        diagnostics["reason"] = "ltf_signal_opposes_htf_trend"
    return aligned, diagnostics


def entry_liquidity_depth_rejection(
    *,
    direction: TradeSide,
    liquidity_quality: float,
    depth_analysis: dict[str, Any],
    min_liquidity_quality: float = 5.0,
    max_directional_cancel_pressure: float = 0.6,
) -> tuple[str, dict[str, Any]] | None:
    """Return a hard entry veto for weak execution quality or fresh side pressure.

    Missing/stale depth evidence is not interpreted as spoofing. The liquidity
    floor is independent and always enforced; cancellation pressure is only
    applied when the depth-event analyzer marks the sample fresh and reliable.
    """
    try:
        quality = float(liquidity_quality)
    except (TypeError, ValueError):
        quality = float("nan")
    if not isfinite(quality) or quality < min_liquidity_quality:
        return (
            "liquidity_quality_below_floor",
            {
                "liquidity_quality": quality if isfinite(quality) else None,
                "min_liquidity_quality": min_liquidity_quality,
            },
        )

    if not bool(depth_analysis.get("ofi_available")):
        return None

    pressure_key = (
        "bid_inferred_cancel_pressure"
        if direction == TradeSide.LONG
        else "ask_inferred_cancel_pressure"
    )
    try:
        pressure = float(depth_analysis.get(pressure_key))
    except (TypeError, ValueError):
        pressure = float("nan")
    if not isfinite(pressure):
        return (
            "directional_cancel_pressure_unavailable",
            {
                "direction": direction.value,
                "required_depth_metric": pressure_key,
                "ofi_confidence": depth_analysis.get("ofi_confidence", 0.0),
                "depth_freshness_ms": depth_analysis.get("freshness_ms", -1.0),
            },
        )
    if pressure > max_directional_cancel_pressure:
        return (
            "directional_cancel_pressure_too_high",
            {
                "direction": direction.value,
                "cancel_pressure_side": "bid" if direction == TradeSide.LONG else "ask",
                "directional_cancel_pressure": pressure,
                "max_directional_cancel_pressure": max_directional_cancel_pressure,
                "ofi_confidence": depth_analysis.get("ofi_confidence", 0.0),
                "depth_freshness_ms": depth_analysis.get("freshness_ms", -1.0),
            },
        )
    return None


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _timestamp_iso(value: Any, fallback: str) -> str:
    """Normalize exchange candle timestamps to timezone-aware ISO-8601."""
    try:
        if isinstance(value, datetime):
            parsed = value
        elif isinstance(value, (int, float)) and isfinite(float(value)):
            timestamp = float(value)
            if abs(timestamp) > 100_000_000_000:
                timestamp /= 1000.0
            parsed = datetime.fromtimestamp(timestamp, timezone.utc)
        elif isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        else:
            return fallback
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat()
    except (OverflowError, OSError, TypeError, ValueError):
        return fallback


def _source_time_alignment(
    latest_kline: Any, snapshot: LiveMarketSnapshot | None
) -> dict[str, Any]:
    """Report source-clock skew without conflating context freshness domains."""
    kline_time = getattr(latest_kline, "close_time", None)
    if not isinstance(kline_time, datetime):
        return {
            "kline_source_at": None,
            "kline_trade_source_skew_ms": None,
            "kline_book_source_skew_ms": None,
            "alignment_status": "missing_kline_source_time",
        }
    if kline_time.tzinfo is None:
        kline_time = kline_time.replace(tzinfo=timezone.utc)
    kline_time = kline_time.astimezone(timezone.utc)

    def skew_ms(other: datetime | None) -> float | None:
        if other is None:
            return None
        if other.tzinfo is None:
            other = other.replace(tzinfo=timezone.utc)
        return round(
            abs((kline_time - other.astimezone(timezone.utc)).total_seconds()) * 1000, 3
        )

    trade_time = snapshot.last_trade_source_at if snapshot is not None else None
    book_time = snapshot.last_book_source_at if snapshot is not None else None
    return {
        "kline_source_at": kline_time.isoformat(),
        "trade_source_at": trade_time.isoformat() if trade_time else None,
        "book_source_at": book_time.isoformat() if book_time else None,
        "kline_trade_source_skew_ms": skew_ms(trade_time),
        "kline_book_source_skew_ms": skew_ms(book_time),
        "alignment_status": (
            "source_times_available"
            if trade_time is not None and book_time is not None
            else "partial_live_source_timestamps"
        ),
    }


@dataclass(frozen=True)
class ScanCandidate:
    symbol: str
    direction: TradeSide
    composite_score: float
    component_scores: dict[str, float]
    component_availability: dict[str, bool]
    rationale: list[str]
    entry_price: float
    atr: float
    regime: str
    scanned_at: str = field(default_factory=_utc_now_iso)
    htf_adx: float = 0.0
    trace_id: str | None = None
    statistical_forecast: dict[str, Any] | None = None
    candidate_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    financial_ml_features: dict[str, float] = field(default_factory=dict)
    meta_raw_probability: float | None = None
    meta_probability: float | None = None
    meta_accepted: bool | None = None
    meta_reason: str | None = None
    world_intelligence_shadow: dict[str, Any] = field(default_factory=dict)
    market_snapshot_version: int | None = None


def _volatility_fitness(
    atr_percentile: float, sweet_spot: float = 60.0, tolerance: float = 6.0
) -> float:
    return round(
        max(0.0, min(10.0, 10.0 - abs(atr_percentile - sweet_spot) / tolerance)), 2
    )


def determine_direction(
    structure_direction: str,
    cvd_score: float,
    *,
    structure_bias: str | None = None,
    structure_event: str | None = None,
) -> TradeSide | None:
    """Map structure + CVD into a trade side.

    Optional ``structure_bias`` / ``structure_event`` refine the decision:
    - CVD-only (structure_direction=="none") is blocked when it fights bias.
    - CHOCH may flip with confirming flow even against prior bias.
    """
    bias = (structure_bias or "").lower() or None
    event = (structure_event or "").lower() or None

    # CHOCH: allow structural flip when flow confirms
    if event == "choch":
        if structure_direction == "bullish_bos" and cvd_score >= 6.5:
            return TradeSide.LONG
        if structure_direction == "bearish_bos" and cvd_score <= 3.5:
            return TradeSide.SHORT
        return None

    if structure_direction == "bullish_bos" and cvd_score >= 6.5:
        return TradeSide.LONG
    if structure_direction == "bearish_bos" and cvd_score <= 3.5:
        return TradeSide.SHORT
    if structure_direction == "none":
        if cvd_score >= 6.5:
            if bias == "bearish":
                return None
            return TradeSide.LONG
        if cvd_score <= 3.5:
            if bias == "bullish":
                return None
            return TradeSide.SHORT
    return None


class OpportunityScanner(AITOSModule):
    def __init__(
        self,
        event_bus: EventBus,
        exchange: ExchangeAdapter,
        symbols: list[str],
        timeframe: str = "15m",
        reference_symbol: str = "BTCUSDT",
        rl_scorer: RLPolicyScorer | None = None,
        weights: dict[str, float] | None = None,
        min_score_threshold: float = 60.0,
        top_n: int | None = None,
        kline_lookback: int = 100,
        trade_lookback: int = 500,
        footprint_tick_sizes: dict[str, float] | None = None,
        live_state_stale_seconds: float = 5.0,
        amt_value_area_pct: float = 0.70,
        amt_ib_minutes: int = 60,
        tuning: TuningSettings | None = None,
        world_intelligence_provider: Any | None = None,
        world_intelligence_timeout_seconds: float = 0.05,
        adl_runtime: Any | None = None,
        adl_spec: Any | None = None,
    ) -> None:
        if not 0.005 <= world_intelligence_timeout_seconds <= 1.0:
            raise ValueError("world intelligence timeout must be between 5ms and 1s")
        self._world_intelligence_provider = world_intelligence_provider
        if (adl_runtime is None) != (adl_spec is None):
            raise ValueError("adl_runtime and adl_spec must be configured together")
        self._adl_runtime = adl_runtime
        self._adl_spec = adl_spec
        self._world_intelligence_timeout_seconds = float(
            world_intelligence_timeout_seconds
        )
        self._event_bus = event_bus
        self._exchange = exchange
        self._tuning = tuning or load_tuning_settings()
        scanner_tuning = self._tuning.scanner
        configured_symbols = list(symbols)
        if scanner_tuning.universe_mode == "allowlist":
            allowed = set(scanner_tuning.symbol_allowlist)
            configured_symbols = [
                symbol for symbol in configured_symbols if symbol.upper() in allowed
            ]
        # Discovery covers all eligible contracts; only _symbols is subscribed.
        self._aitos_discovery_symbols = configured_symbols[
            : scanner_tuning.discovery_universe_limit
        ]
        self._symbols = configured_symbols[: scanner_tuning.universe_limit]
        self._symbol_set = {symbol.upper() for symbol in self._symbols}
        self._timeframe = timeframe
        self._reference_symbol = reference_symbol
        self._rl_scorer = rl_scorer or NeutralRLScorer()
        self._weights = weights or DEFAULT_WEIGHTS
        self._min_score_threshold = min_score_threshold
        self._top_n = top_n if top_n is not None else scanner_tuning.top_n
        self._scan_semaphore = asyncio.Semaphore(
            min(
                self._tuning.analysis.expensive_analysis_concurrency,
                self._tuning.hardware.cpu_worker_budget,
            )
        )
        self._scan_symbol_latency_samples_ms: deque[float] = deque(maxlen=1024)
        self._scan_semaphore_wait_samples_ms: deque[float] = deque(maxlen=1024)
        self._scan_batch_latency_samples_ms: deque[float] = deque(maxlen=512)
        self._scan_timeout_count = 0
        self._scan_timeout_stage_counts: dict[str, int] = {}
        self._scan_exception_count = 0
        self._scan_completed_count = 0
        self._scan_batch_count = 0
        # Bounded per-symbol diagnostics for timeout recovery and attribution.
        self._scan_symbol_diagnostics: deque[dict[str, Any]] = deque(maxlen=64)
        self._scan_stage_latency_samples_ms: dict[str, deque[float]] = {}
        self._scan_stage_thread_cpu_samples_ms: dict[str, deque[float]] = {}
        self._kline_lookback, self._trade_lookback = kline_lookback, trade_lookback
        self._footprint_tick_sizes = footprint_tick_sizes or {}
        self._live_state_stale_seconds = max(0.5, live_state_stale_seconds)
        self._amt_value_area_pct = amt_value_area_pct
        self._amt_ib_minutes = amt_ib_minutes
        self._initialized = False
        self._last_oi = {}
        # Slow-changing context is cached outside the live market-data path.
        self._funding_cache = AsyncTTLCache[str, Any](ttl_seconds=30.0)
        self._open_interest_cache = AsyncTTLCache[str, Any](ttl_seconds=15.0)
        # Completed candles change slowly relative to scanner cadence. Keep
        # this TTL short so a newly closed bar reaches decisions within 1s.
        self._klines_cache = AsyncTTLCache[str, tuple[Any, ...]](ttl_seconds=1.0)
        # Never reuse REST trades/book snapshots as market state. If fallback
        # was just attempted, suppress the repeat scan instead of re-fetching or
        # making a stale REST result look current.
        self._rest_fallback_cooldown = RestFallbackCooldown(cooldown_seconds=1.0)
        self._rest_recovery = None
        self._htf_cache = HigherTimeframeCandleCache(
            max_requests=self._tuning.scanner.htf_request_budget_per_minute,
            window_seconds=60.0,
            max_concurrent_fetches=self._tuning.scanner.htf_fetch_concurrency,
        )
        self._last_order_books = {}
        self._last_order_book_sources = {}
        self._last_amt_profile = {}
        self._last_amt_context = {}
        # Cache only candle-derived features: trades and books change on
        # nearly every scan, while the candle snapshot is stable between closes.
        # Dynamic order-flow, AMT and footprint features are always recomputed.
        self._feature_bundle_cache: dict[
            str, tuple[tuple[Any, ...], tuple[Any, ...]]
        ] = {}
        self._feature_bundle_locks: dict[str, asyncio.Lock] = {}
        self._feature_bundle_cache_hits = 0
        self._feature_bundle_cache_misses = 0
        self._liquidity_trackers = {}
        self._footprint_engines = {}
        self._amt_engines = {}
        self._footprint_signal_engine = FootprintSignalEngine()
        self._interaction_engine = FlowLiquidityInteractionEngine()
        self._a_stat_bridge = AStatBridge()
        self._live_cache = LiveScannerCache(
            event_bus,
            self._symbols,
            max_trades=max(5000, trade_lookback),
            order_flow_max_trades=max(1, trade_lookback),
            hawkes_engine=self._a_stat_bridge.engine,
        )
        self._last_scan_at = None
        self._last_candidate_count = 0
        self._last_candidate_symbols: tuple[str, ...] = ()
        self._candidate_rotation = CandidateRotationManager(
            default_cooldown_seconds=self._tuning.analysis.rejection_cooldown_seconds,
            kernel_cooldown_seconds=self._tuning.analysis.kernel_rejection_cooldown_seconds,
            market_change_recheck_pct=self._tuning.analysis.market_change_recheck_pct,
        )
        self._lightweight_fingerprints: dict[str, str] = {}
        self._candidate_outcomes = CandidateOutcomeStore(
            get_model_data_dir() / "candidate_outcomes.sqlite3"
        )
        self._directional_funnel = DirectionalFunnelStore(
            get_model_data_dir() / "directional_funnel.sqlite3"
        )
        self._decision_outcome_ledger = DecisionOutcomeLedger(
            get_model_data_dir() / "decision_outcomes.sqlite3"
        )
        self._financial_ml = FinancialMLPipeline(
            get_model_data_dir() / "financial_ml.sqlite3"
        )
        self._ranking_hysteresis = RankingHysteresis(
            margin_points=self._tuning.analysis.ranking_hysteresis_points
        )
        # Research ingestion consumes the durable market.trade stream in its
        # own consumer group; it never blocks the local trading fast path.
        self._financial_ml_bus = (
            MarketDataBus(event_bus) if event_bus is not None else None
        )
        self._financial_ml_subscription = None
        # Redis may deliver a small batch concurrently. Preserve strict
        # per-symbol event order while allowing independent symbols to use
        # separate worker threads and avoid serialising the entire market.
        self._financial_ml_symbol_locks: dict[str, asyncio.Lock] = {}
        self._financial_ml_queue: asyncio.Queue[
            tuple[tuple[Any, ...], asyncio.Future[None], float]
        ] = asyncio.Queue(maxsize=4096)
        self._financial_ml_worker_task: asyncio.Task | None = None
        self._financial_ml_batch_max_size = 64
        self._financial_ml_batch_wait_seconds = 0.025
        self._financial_ml_batch_count = 0
        self._financial_ml_batch_sizes: deque[int] = deque(maxlen=2048)
        self._financial_ml_batch_processing_ms: deque[float] = deque(maxlen=2048)
        self._financial_ml_batch_queue_wait_ms: deque[float] = deque(maxlen=2048)
        self._financial_ml_events_processed = 0
        self._financial_ml_event_errors = 0
        # Batch SQLite decision attribution and secondary funnel projection
        # while preserving durable completion before a scanner gate returns.
        self._funnel_queue: asyncio.Queue[
            tuple[dict[str, Any], float, asyncio.Future[None]]
        ] = asyncio.Queue(maxsize=4096)
        self._funnel_worker_task: asyncio.Task | None = None
        self._funnel_batch_size = 32
        # A slightly wider window groups short bursts from one symbol scan,
        # reducing SQLite transaction frequency without meaningful gate delay.
        self._funnel_batch_window_seconds = 0.025
        self._funnel_enqueued = 0
        self._funnel_persisted = 0
        self._funnel_errors = 0
        self._decision_attribution_errors = 0
        self._funnel_batch_count = 0
        self._funnel_queue_wait_ms: deque[float] = deque(maxlen=2048)
        self._funnel_processing_ms: deque[float] = deque(maxlen=2048)
        self._decision_attribution_wait_ms: deque[float] = deque(maxlen=2048)
        self._decision_ledger_processing_ms: deque[float] = deque(maxlen=2048)
        self._funnel_store_processing_ms: deque[float] = deque(maxlen=2048)
        self._funnel_batch_sizes: deque[int] = deque(maxlen=2048)
        self._funnel_batch_processing_ms: deque[float] = deque(maxlen=2048)

    def apply_tuning_settings(self, settings: TuningSettings) -> None:
        """Apply runtime-safe scanner budgets; universe changes require restart."""
        previous = self._tuning.scanner
        incoming = settings.scanner
        if (
            previous.universe_mode != incoming.universe_mode
            or previous.universe_limit != incoming.universe_limit
            or previous.symbol_allowlist != incoming.symbol_allowlist
        ):
            raise ValueError(
                "Runtime reload changed scanner universe settings; restart AITOS "
                "to rebuild market-data subscriptions safely"
            )
        self._tuning = settings
        self._top_n = incoming.top_n
        self._ranking_hysteresis.margin_points = (
            settings.analysis.ranking_hysteresis_points
        )
        self._scan_semaphore = asyncio.Semaphore(
            min(
                settings.analysis.expensive_analysis_concurrency,
                settings.hardware.cpu_worker_budget,
            )
        )

    @property
    def module_id(self) -> str:
        return "opportunity-scanner"

    @property
    def version(self) -> str:
        return "1.10.1"

    async def initialize(self, config: dict[str, Any]) -> None:
        if self._initialized:
            return
        # Preload inline kernels off-loop: the first scan must not pay import
        # costs while market-data streams and persistence consumers are live.
        await asyncio.to_thread(warm_scanner_cpu_modules)
        self._rest_recovery = get_shared_rest_recovery_coordinator()
        await self._exchange.connect()
        await self._live_cache.initialize(direct_market_data=True)
        if self._financial_ml_bus is not None:
            self._financial_ml_worker_task = asyncio.create_task(
                self._run_financial_ml_batch_worker(),
                name="scanner-financial-ml-batch-writer",
            )
            self._financial_ml_subscription = await self._financial_ml_bus.subscribe(
                MarketEventType.TRADE,
                self._handle_financial_ml_market_event,
                group=FINANCIAL_ML_CONSUMER_GROUP,
                live_only=True,
                recover_pending=True,
                market_type="futures",
                max_in_flight=FINANCIAL_ML_MAX_IN_FLIGHT,
            )
        self._funnel_worker_task = asyncio.create_task(
            self._run_funnel_persistence(),
            name="scanner-funnel-persistence",
        )
        missing = [s for s in self._symbols if s not in self._footprint_tick_sizes]
        if missing:
            try:
                filters = await self._exchange.fetch_exchange_info(missing)
                for symbol, symbol_filter in filters.items():
                    if symbol_filter.tick_size > 0:
                        self._footprint_tick_sizes[symbol] = symbol_filter.tick_size
                logger.info(
                    "loaded footprint tick sizes",
                    extra={
                        "aitos_extra": {
                            "symbols": list(filters),
                            "missing": [
                                s
                                for s in missing
                                if s not in self._footprint_tick_sizes
                            ],
                        }
                    },
                )
            except Exception as exc:
                logger.warning(
                    "could not auto-load footprint tick sizes",
                    extra={"aitos_extra": {"error": str(exc), "symbols": missing}},
                )
        self._initialized = True

    @staticmethod
    def _scan_latency_summary(
        samples: deque[float],
    ) -> dict[str, float | int | None]:
        ordered = sorted(samples)
        if not ordered:
            return {
                "count": 0,
                "p50_ms": None,
                "p95_ms": None,
                "p99_ms": None,
                "max_ms": None,
            }

        def percentile(fraction: float) -> float:
            index = min(
                len(ordered) - 1,
                int((len(ordered) - 1) * fraction + 0.5),
            )
            return round(ordered[index], 3)

        return {
            "count": len(ordered),
            "p50_ms": percentile(0.50),
            "p95_ms": percentile(0.95),
            "p99_ms": percentile(0.99),
            "max_ms": round(ordered[-1], 3),
        }

    def _scan_runtime_snapshot(self) -> dict[str, Any]:
        return {
            "completed_symbols": self._scan_completed_count,
            "timeouts": self._scan_timeout_count,
            "timeout_by_stage": dict(self._scan_timeout_stage_counts),
            "exceptions": self._scan_exception_count,
            "batches": self._scan_batch_count,
            "configured_timeout_seconds": self._tuning.analysis.timeout_seconds,
            "configured_concurrency": min(
                self._tuning.analysis.expensive_analysis_concurrency,
                self._tuning.hardware.cpu_worker_budget,
            ),
            "semaphore_wait": self._scan_latency_summary(
                self._scan_semaphore_wait_samples_ms
            ),
            "symbol_execution": self._scan_latency_summary(
                self._scan_symbol_latency_samples_ms
            ),
            "batch_execution": self._scan_latency_summary(
                self._scan_batch_latency_samples_ms
            ),
            "stage_latency": {
                stage: self._scan_latency_summary(samples)
                for stage, samples in sorted(
                    self._scan_stage_latency_samples_ms.items()
                )
            },
            "stage_thread_cpu": {
                stage: self._scan_latency_summary(samples)
                for stage, samples in sorted(
                    self._scan_stage_thread_cpu_samples_ms.items()
                )
            },
            "last_symbol_diagnostics": list(self._scan_symbol_diagnostics),
            "feature_bundle_cache": {
                "entries": len(self._feature_bundle_cache),
                "hits": self._feature_bundle_cache_hits,
                "misses": self._feature_bundle_cache_misses,
                "scope": "stable_candle_features_only",
            },
            # Effective CPU capacity, per-pool worker bounds and cgroup
            # throttling, so scale decisions are observable from /health.
            "cpu_allocation": cpu_allocation_snapshot(),
            "cpu_execution": scanner_cpu_execution_snapshot(),
        }

    def _expensive_health_snapshots(self) -> dict[str, Any]:
        """Compute SQLite/aggregation-heavy health fields off the event loop."""
        return {
            "candidate_rotation": self._candidate_rotation.snapshot(),
            # Full world-intelligence markout attribution parses up to 5,000
            # JSON feature blobs. It is an observational report, not a health
            # invariant; do not contend with the live markout reconciler here.
            "candidate_outcomes": self._candidate_outcomes.snapshot(
                include_world_intelligence_attribution=False
            ),
            "decision_outcome_ledger": self._decision_outcome_ledger.snapshot(),
            "financial_ml": self._financial_ml.snapshot(),
            "directional_funnel": self._directional_funnel.snapshot(),
            "ranking_hysteresis": self._ranking_hysteresis.snapshot(),
        }

    async def _refresh_expensive_health_snapshots(self) -> dict[str, Any]:
        """Refresh SQLite/aggregation diagnostics off the event loop (single-flight)."""
        lock = getattr(self, "_expensive_health_cache_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            self._expensive_health_cache_lock = lock
        async with lock:
            value = await asyncio.to_thread(self._expensive_health_snapshots)
            self._expensive_health_cache = (time.monotonic(), value)
            return value

    async def _cached_expensive_health_snapshots(self) -> dict[str, Any]:
        # SQLite reads/aggregations and markout lineage joins can exceed the
        # health server's 2s module-sample timeout once the ledger grows.
        # Never block health_check on them: keep one bounded background refresh
        # task and serve the last good snapshot until it completes. A slow
        # diagnostic query must never falsely mark the scanner UNHEALTHY.
        ttl = 15.0
        now = time.monotonic()
        cached = getattr(self, "_expensive_health_cache", None)
        if cached is not None and now - cached[0] < ttl:
            return cached[1]
        task = getattr(self, "_expensive_health_refresh_task", None)
        if task is None or task.done():
            task = asyncio.create_task(
                self._refresh_expensive_health_snapshots(),
                name="aitos-scanner-health-diagnostics",
            )
            self._expensive_health_refresh_task = task
        if cached is not None:
            return cached[1]
        try:
            return await asyncio.wait_for(asyncio.shield(task), timeout=1.2)
        except Exception:
            return {}

    async def health_check(self) -> HealthStatus:
        now = datetime.now(timezone.utc)
        expensive = await self._cached_expensive_health_snapshots()
        live_states = {
            symbol: state
            for symbol in self._symbols
            if (state := self._live_cache.snapshot(symbol)) is not None
        }
        expected_live_book_symbols = set(
            getattr(self, "_aitos_ranked_top2_symbols", ())
        )
        if self._reference_symbol and self._reference_symbol in self._symbol_set:
            expected_live_book_symbols.add(self._reference_symbol)
        observed_live_book_symbols = {
            symbol
            for symbol, state in live_states.items()
            if state.order_book is not None
        }
        universe_context = getattr(self, "_aitos_universe_market_context", None)
        universe_context_health = (
            universe_context.health_snapshot()
            if universe_context is not None
            and callable(getattr(universe_context, "health_snapshot", None))
            else {}
        )
        return HealthStatus(
            module_id=self.module_id,
            status=(
                ModuleStatus.HEALTHY if self._initialized else ModuleStatus.UNHEALTHY
            ),
            latency_ms=0.0,
            last_event_time=self._last_scan_at,
            details={
                "last_candidate_count": self._last_candidate_count,
                "last_candidate_symbols": list(self._last_candidate_symbols),
                "ranked_top2_symbols": list(
                    getattr(self, "_aitos_ranked_top2_symbols", ())
                ),
                "scan_runtime": self._scan_runtime_snapshot(),
                "background_work": self.background_work_snapshot(),
                "symbols_tracked": len(self._symbols),
                "universe_snapshot_symbols": int(
                    getattr(self, "_last_universe_snapshot_count", 0)
                ),
                "universe_ranked_symbols": int(
                    getattr(self, "_last_universe_ranked_count", 0)
                ),
                "universe_market_context": universe_context_health,
                "ranked_top50_symbols": list(
                    getattr(self, "_last_universe_ranked_top50_symbols", ())
                ),
                "ranked_top25_symbols": list(
                    getattr(self, "_last_universe_ranked_top25_symbols", ())
                ),
                "ranked_top10_symbols": list(
                    getattr(self, "_last_universe_ranked_top10_symbols", ())
                ),
                "ranked_top10_scores": [
                    {"symbol": symbol, "score": score}
                    for symbol, score in getattr(
                        self, "_aitos_last_universe_ranked_scores", ()
                    )[:10]
                ],
                "ranked_top5_symbols": list(
                    getattr(self, "_last_universe_ranked_top5_symbols", ())
                ),
                "market_reference_symbol": self._reference_symbol,
                "deep_rotation": {
                    "cursor": int(getattr(self, "_aitos_deep_rotation_cursor", 0)),
                    "cycles": int(getattr(self, "_aitos_deep_rotation_cycles", 0)),
                    "pool_size": len(
                        getattr(self, "_aitos_deep_rotation_pool_symbols", ())
                    ),
                    "pool_symbols": list(
                        getattr(self, "_aitos_deep_rotation_pool_symbols", ())
                    ),
                    "last_selected_symbols": list(
                        getattr(self, "_aitos_deep_rotation_last_symbols", ())
                    ),
                    "last_selected_symbol": getattr(
                        self, "_aitos_deep_rotation_last_symbol", None
                    ),
                },
                "expected_live_book_symbols": sorted(expected_live_book_symbols),
                "footprint_tick_sizes_loaded": len(self._footprint_tick_sizes),
                # AMT is computed in the CPU worker pool via
                # compute_amt_footprint_features() and cached in
                # _last_amt_context; _amt_engines is an unused legacy dict.
                "amt_symbols": len(self._last_amt_context),
                "live_state_symbols": len(live_states),
                "live_state_symbols_by_symbol": list(live_states),
                "live_trade_events_by_symbol": {
                    symbol: len(state.trades)
                    for symbol, state in live_states.items()
                    if state.trades
                },
                "live_book_symbols": [
                    symbol
                    for symbol, state in live_states.items()
                    if state.order_book is not None
                ],
                "fresh_live_book_symbols": [
                    symbol
                    for symbol, state in live_states.items()
                    if state.order_book is not None
                    and not getattr(state, "awaiting_book_recovery", False)
                    and (
                        now - (state.last_book_source_at or state.last_book_at)
                    ).total_seconds()
                    <= self._live_state_stale_seconds
                ],
                "stale_live_book_symbols": [
                    symbol
                    for symbol, state in live_states.items()
                    if state.order_book is not None
                    and (
                        getattr(state, "awaiting_book_recovery", False)
                        or (
                            now - (state.last_book_source_at or state.last_book_at)
                        ).total_seconds()
                        > self._live_state_stale_seconds
                    )
                ],
                "missing_live_book_symbols_count": len(
                    expected_live_book_symbols - observed_live_book_symbols
                ),
                "book_sequence_gaps_by_symbol": {
                    symbol: int(state.book_sequence_gaps)
                    for symbol, state in live_states.items()
                    if getattr(state, "book_sequence_gaps", 0)
                },
                "live_book_age_ms_by_symbol": {
                    symbol: round(
                        max(
                            0.0,
                            (
                                now - (state.last_book_source_at or state.last_book_at)
                            ).total_seconds()
                            * 1000.0,
                        ),
                        3,
                    )
                    for symbol, state in live_states.items()
                    if state.last_book_source_at is not None
                    or state.last_book_at is not None
                },
                "depth_event_history_by_symbol": {
                    symbol: len(state.depth_event_history)
                    for symbol, state in live_states.items()
                    if state.depth_event_history
                },
                "stale_book_rejections_by_symbol": {
                    symbol: state.stale_book_rejections
                    for symbol, state in live_states.items()
                    if state.stale_book_rejections
                },
                "hawkes_models": self._a_stat_bridge.engine.hawkes_model_status(),
                "live_hawkes": {
                    symbol: {
                        "last_event_timestamp": state.last_hawkes_timestamp,
                        "intensities": state.last_hawkes_intensities,
                        "event_rejections": state.hawkes_event_rejections,
                    }
                    for symbol in self._symbols
                    if (state := self._live_cache.snapshot(symbol)) is not None
                    and state.last_hawkes_timestamp is not None
                },
                "financial_ml_ingestion": {
                    "queue_depth": self._financial_ml_queue.qsize(),
                    "queue_capacity": self._financial_ml_queue.maxsize,
                    "worker_alive": bool(
                        self._financial_ml_worker_task
                        and not self._financial_ml_worker_task.done()
                    ),
                    "batch_count": self._financial_ml_batch_count,
                    "batch_size_recent": list(self._financial_ml_batch_sizes)[-32:],
                    "batch_processing_ms_recent": list(
                        self._financial_ml_batch_processing_ms
                    )[-32:],
                    "batch_queue_wait_ms_recent": list(
                        self._financial_ml_batch_queue_wait_ms
                    )[-32:],
                    "events_processed": self._financial_ml_events_processed,
                    "event_errors": self._financial_ml_event_errors,
                },
                **expensive,
            },
        )

    async def shutdown(self, grace_period_seconds: float = 30.0) -> None:
        refresh_task = getattr(self, "_expensive_health_refresh_task", None)
        if refresh_task is not None and not refresh_task.done():
            refresh_task.cancel()
            await asyncio.gather(refresh_task, return_exceptions=True)
        await self._live_cache.shutdown(grace_period_seconds=grace_period_seconds)
        financial_ml_subscription = self._financial_ml_subscription
        if financial_ml_subscription is not None:
            unsubscribe = getattr(self._event_bus, "unsubscribe", None)
            if callable(unsubscribe):
                try:
                    await unsubscribe(
                        financial_ml_subscription,
                        grace_period_seconds=min(
                            max(0.0, float(grace_period_seconds)), 2.0
                        ),
                    )
                except Exception as exc:
                    logger.warning(
                        "scanner financial-ML subscription unsubscribe failed",
                        extra={
                            "aitos_extra": {
                                "error_type": type(exc).__name__,
                            }
                        },
                    )
            else:
                financial_ml_subscription.cancel()
                consumer_task = getattr(financial_ml_subscription, "_task", None)
                if asyncio.isfuture(consumer_task):
                    _, pending = await asyncio.wait(
                        {consumer_task},
                        timeout=min(max(0.0, float(grace_period_seconds)), 2.0),
                    )
                    if pending:
                        logger.error(
                            "scanner financial-ML subscription remained pending "
                            "after bounded shutdown"
                        )
                    else:
                        await asyncio.gather(consumer_task, return_exceptions=True)
            self._financial_ml_subscription = None

        financial_ml_worker = self._financial_ml_worker_task
        if financial_ml_worker is not None:
            try:
                await asyncio.wait_for(
                    self._financial_ml_queue.join(),
                    timeout=max(0.0, grace_period_seconds),
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "scanner financial-ML batch queue exceeded shutdown grace; "
                    "waiting for accepted market events before closing SQLite",
                    extra={"aitos_extra": self.background_work_snapshot()},
                )
                await self._financial_ml_queue.join()
            financial_ml_worker.cancel()
            await asyncio.gather(financial_ml_worker, return_exceptions=True)
            self._financial_ml_worker_task = None

        funnel_task = self._funnel_worker_task
        if funnel_task is not None:
            try:
                await asyncio.wait_for(
                    self._funnel_queue.join(),
                    timeout=max(0.0, grace_period_seconds),
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "scanner funnel persistence exceeded shutdown grace; "
                    "waiting for accepted diagnostics before closing its store",
                    extra={"aitos_extra": self.background_work_snapshot()},
                )
                await self._funnel_queue.join()
            funnel_task.cancel()
            await asyncio.gather(funnel_task, return_exceptions=True)
            self._funnel_worker_task = None
        while self._reconcile_financial_ml_labels():
            pass
        self._candidate_outcomes.close()
        self._directional_funnel.close()
        self._financial_ml.close()
        await self._exchange.close()

    async def emit_events(self) -> AsyncIterator[Event]:
        return
        yield  # pragma: no cover

    async def handle_event(self, event: Event) -> EventResponse | None:
        return None

    def _process_live_trade_analytics_batch(
        self, work_items: list[tuple[Any, ...]]
    ) -> None:
        """Persist a bounded batch of secondary research and markout updates."""
        ordered = sorted(
            work_items,
            key=lambda item: (
                str(item[0]).upper(),
                getattr(item[1], "timestamp", ""),
            ),
        )
        batch_ingest = getattr(self._financial_ml, "ingest_market_events", None)
        if callable(batch_ingest):
            batch_ingest(
                [
                    (symbol, event, price, timestamp)
                    for symbol, event, price, timestamp in ordered
                ]
            )
        else:
            # Preserve compatibility with lightweight test doubles and older
            # injected implementations; production uses the atomic batch API.
            for symbol, event, price, timestamp in ordered:
                self._financial_ml.ingest_market_event(symbol, event)
                self._financial_ml.observe_price(symbol, price, timestamp)
        for symbol, _event, price, timestamp in ordered:
            self._candidate_outcomes.update_price(symbol, price, timestamp)

        # Reconciliation scans the SQLite decision ledger and is idempotent.
        # Run once per durable batch rather than once per trade tick.
        gate = getattr(self, "_financial_ml_reconcile_gate", None)
        if gate is None:
            gate = threading.Lock()
            self._financial_ml_reconcile_gate = gate
            self._financial_ml_last_reconcile_at = 0.0
        now = time.monotonic()
        with gate:
            if now - self._financial_ml_last_reconcile_at < 5.0:
                return
            self._financial_ml_last_reconcile_at = now
        self._reconcile_financial_ml_labels()
        self._reconcile_candidate_markouts()
        ledger = getattr(self, "_decision_outcome_ledger", None)
        last_expire = getattr(self, "_last_gate_expiration_at", 0.0)
        if ledger is not None and now - last_expire >= 300.0:
            self._last_gate_expiration_at = now
            expire = getattr(ledger, "expire_stale_gate_decisions", None)
            if callable(expire):
                expire()
            expire_rejections = getattr(
                ledger, "expire_stale_rejection_diagnostics", None
            )
            if callable(expire_rejections):
                expire_rejections()

    def _process_live_trade_analytics(self, work_item: tuple[Any, ...]) -> None:
        """Compatibility wrapper for one-event callers and existing tests."""
        self._process_live_trade_analytics_batch([work_item])

    async def _run_financial_ml_batch_worker(self) -> None:
        """Commit several trade observations in one FULL-synchronous SQLite transaction."""
        while True:
            first = await self._financial_ml_queue.get()
            batch = [first]
            loop = asyncio.get_running_loop()
            deadline = loop.time() + self._financial_ml_batch_wait_seconds
            while len(batch) < self._financial_ml_batch_max_size:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                try:
                    item = await asyncio.wait_for(
                        self._financial_ml_queue.get(), timeout=remaining
                    )
                except asyncio.TimeoutError:
                    break
                batch.append(item)

            started = time.perf_counter()
            try:
                worker = asyncio.create_task(
                    asyncio.to_thread(
                        self._process_live_trade_analytics_batch,
                        [item[0] for item in batch],
                    )
                )
                try:
                    await asyncio.shield(worker)
                except asyncio.CancelledError:
                    await worker
                    raise
                for _work_item, future, _enqueued_at in batch:
                    if not future.done():
                        future.set_result(None)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                for _work_item, future, _enqueued_at in batch:
                    if not future.done():
                        future.set_exception(exc)
                logger.exception(
                    "financial-ML trade batch persistence failed",
                    extra={
                        "aitos_extra": {
                            "batch_size": len(batch),
                            "error_type": type(exc).__name__,
                        }
                    },
                )
            finally:
                self._financial_ml_batch_count += 1
                self._financial_ml_batch_sizes.append(len(batch))
                self._financial_ml_batch_processing_ms.append(
                    (time.perf_counter() - started) * 1000.0
                )
                self._financial_ml_batch_queue_wait_ms.append(
                    max(
                        0.0,
                        (time.monotonic() - min(item[2] for item in batch)) * 1000.0,
                    )
                )
                for _work_item, _future, _enqueued_at in batch:
                    self._financial_ml_queue.task_done()

    async def _handle_financial_ml_market_event(self, event: Any) -> None:
        """Persist research features from the durable trade stream before ACK."""
        symbol = event.symbol.upper()
        if (
            event.market_type.lower() == "spot"
            or event.source != MarketSource.WEBSOCKET
            or symbol not in self._symbol_set
        ):
            return
        payload = dict(event.payload)
        payload["symbol"] = event.symbol
        payload["timestamp"] = event.event_time.isoformat()
        trade = TradeTick.from_dict(payload)
        quantity = float(trade.quantity)
        trade_side = str(getattr(trade.side, "value", trade.side)).upper()
        signed_volume = quantity if trade_side == "BUY" else -quantity
        from aitos.statistics.financial_ml import MarketEvent as FinancialMLMarketEvent

        research_event = FinancialMLMarketEvent(
            timestamp=_timestamp_iso(event.event_time, _utc_now_iso()),
            price=float(trade.price),
            volume=quantity,
            signed_volume=signed_volume,
            event_id=str(event.event_id or f"{symbol}:{trade.trade_id}"),
        )
        work_item = (symbol, research_event, float(trade.price), event.event_time)
        worker_task = getattr(self, "_financial_ml_worker_task", None)
        queue = getattr(self, "_financial_ml_queue", None)
        symbol_lock = self._financial_ml_symbol_locks.setdefault(symbol, asyncio.Lock())

        if queue is None or worker_task is None:
            # Compatibility path for pre-initialize callers and isolated tests.
            # The production path starts the batch worker before subscribing.
            try:
                async with symbol_lock:
                    worker = asyncio.create_task(
                        asyncio.to_thread(self._process_live_trade_analytics, work_item)
                    )
                    try:
                        await asyncio.shield(worker)
                    except asyncio.CancelledError:
                        await worker
                        raise
            except Exception:
                self._financial_ml_event_errors += 1
                raise
            self._financial_ml_events_processed += 1
            return
        if worker_task.done():
            raise RuntimeError("financial-ML batch worker is not running")

        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        async with symbol_lock:
            await queue.put((work_item, future, time.monotonic()))
        try:
            # The Redis entry is ACKed only after the batch's durable SQLite
            # transaction and candidate markout updates have completed.
            await asyncio.shield(future)
        except asyncio.CancelledError:
            await future
            raise
        except Exception:
            self._financial_ml_event_errors += 1
            raise
        self._financial_ml_events_processed += 1

    async def accept_live_trade(self, trade):
        state = self._live_cache.snapshot_immutable(trade.symbol)
        previous_trade_id = (
            state.trades[-1].trade_id if state is not None and state.trades else None
        )
        await self._live_cache.accept_live_trade(trade)
        updated = self._live_cache.snapshot_immutable(trade.symbol)
        accepted = (
            updated is not None
            and bool(updated.trades)
            and updated.trades[-1].trade_id == trade.trade_id
            and trade.trade_id != previous_trade_id
        )
        if accepted:
            collector = getattr(self, "_aitos_symbol_telemetry_collector", None)
            if collector is not None:
                try:
                    collector.record_event(trade.symbol)
                except (TypeError, ValueError):
                    logger.debug(
                        "adaptive compute trade telemetry sample rejected",
                        extra={"aitos_extra": {"symbol": trade.symbol}},
                    )

    async def accept_live_order_book(self, book):
        await self._live_cache.accept_live_order_book(book)
        collector = getattr(self, "_aitos_symbol_telemetry_collector", None)
        if collector is not None:
            try:
                depth = len(getattr(book, "bids", ())) + len(getattr(book, "asks", ()))
                collector.record_book_depth(book.symbol, depth)
            except (AttributeError, TypeError, ValueError):
                logger.debug(
                    "adaptive compute book telemetry sample rejected",
                    extra={
                        "aitos_extra": {"symbol": getattr(book, "symbol", "unknown")}
                    },
                )

    def _persist_decision_attribution(self, event: dict[str, Any]) -> None:
        """Write one durable decision ledger record for pre-worker fallback."""
        if not event.get("symbol") or not event.get("stage"):
            return
        details = dict(event.get("details") or {})
        trace_id = str(details.get("trace_id") or "")
        candidate_id = details.get("candidate_id")
        attribution_id = str(
            candidate_id or trace_id or f"scan:{event['symbol']}:{time.time_ns()}"
        )
        self._decision_outcome_ledger.record_decision(
            (
                f"{attribution_id}:{event.get('symbol')}:"
                f"{event.get('side', 'UNKNOWN')}:{event['stage']}:{time.time_ns()}"
            ),
            entity_id=attribution_id,
            symbol=str(event["symbol"]),
            side=str(event.get("side") or "UNKNOWN"),
            decision_type="GATE",
            accepted=bool(event.get("accepted", False)),
            reason=str(event.get("reason") or event["stage"]),
            payload={
                "stage": str(event["stage"]),
                "details": details,
                "candidate_id": candidate_id,
            },
            candidate_id=str(candidate_id) if candidate_id else None,
        )

    def _persist_decision_attributions(self, events: list[dict[str, Any]]) -> None:
        """Append a group of gate decisions in one durable SQLite transaction."""
        decisions = []
        for event in events:
            if not event.get("symbol") or not event.get("stage"):
                continue
            details = dict(event.get("details") or {})
            trace_id = str(details.get("trace_id") or "")
            candidate_id = details.get("candidate_id")
            attribution_id = str(
                candidate_id or trace_id or f"scan:{event['symbol']}:{time.time_ns()}"
            )
            decisions.append(
                {
                    "decision_id": (
                        f"{attribution_id}:{event.get('symbol')}:"
                        f"{event.get('side', 'UNKNOWN')}:{event['stage']}:"
                        f"{time.time_ns()}"
                    ),
                    "entity_id": attribution_id,
                    "symbol": str(event["symbol"]),
                    "side": str(event.get("side") or "UNKNOWN"),
                    "decision_type": "GATE",
                    "accepted": bool(event.get("accepted", False)),
                    "reason": str(event.get("reason") or event["stage"]),
                    "payload": {
                        "stage": str(event["stage"]),
                        "details": details,
                        "candidate_id": candidate_id,
                    },
                    "candidate_id": str(candidate_id) if candidate_id else None,
                }
            )
        if decisions:
            self._decision_outcome_ledger.record_decisions(decisions)

    def _persist_funnel_event(self, event: dict[str, Any]) -> None:
        """Persist one optional directional diagnostic for pre-worker fallback."""
        self._persist_funnel_events([event])

    def _persist_funnel_events(self, events: list[dict[str, Any]]) -> None:
        """Append optional directional diagnostics in one bounded transaction."""
        record_many = getattr(self._directional_funnel, "record_many", None)
        if callable(record_many):
            record_many(events)
            return
        for event in events:
            self._directional_funnel.record(**event)

    async def _run_funnel_persistence(self) -> None:
        """Batch durable decision attribution and secondary funnel SQLite writes."""
        while True:
            first = await self._funnel_queue.get()
            batch = [first]
            try:
                loop = asyncio.get_running_loop()
                deadline = loop.time() + self._funnel_batch_window_seconds
                while len(batch) < self._funnel_batch_size:
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        break
                    try:
                        item = await asyncio.wait_for(
                            self._funnel_queue.get(), timeout=remaining
                        )
                    except asyncio.TimeoutError:
                        break
                    batch.append(item)

                events = [item[0] for item in batch]
                for _, enqueued_at, _ in batch:
                    self._funnel_queue_wait_ms.append(
                        max(0.0, loop.time() - enqueued_at) * 1000.0
                    )

                batch_started = time.perf_counter()
                ledger_started = time.perf_counter()
                funnel_started = time.perf_counter()
                # These stores are independent SQLite databases. Run their
                # blocking writes concurrently, but release scanner callers as
                # soon as the authoritative decision journal has completed.
                ledger_task = asyncio.create_task(
                    asyncio.to_thread(self._persist_decision_attributions, events)
                )
                funnel_task = asyncio.create_task(
                    asyncio.to_thread(self._persist_funnel_events, events)
                )
                try:
                    await ledger_task
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._decision_attribution_errors += len(events)
                    logger.exception(
                        "scanner decision attribution batch persistence failed",
                        extra={
                            "aitos_extra": {
                                "batch_size": len(events),
                                "queue_depth": self._funnel_queue.qsize(),
                                "error_count": self._decision_attribution_errors,
                            }
                        },
                    )
                finally:
                    ledger_ms = max(0.0, time.perf_counter() - ledger_started) * 1000.0
                    self._decision_ledger_processing_ms.append(ledger_ms)

                # The decision journal is the durable audit record. Its
                # completion, not the secondary funnel projection, releases
                # the scanner gate. The projection continues concurrently.
                for _, _, future in batch:
                    if not future.done():
                        future.set_result(None)

                try:
                    await funnel_task
                    self._funnel_persisted += len(events)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._funnel_errors += len(events)
                    logger.exception(
                        "scanner funnel batch persistence failed",
                        extra={
                            "aitos_extra": {
                                "batch_size": len(events),
                                "queue_depth": self._funnel_queue.qsize(),
                                "error_count": self._funnel_errors,
                            }
                        },
                    )
                finally:
                    funnel_ms = max(0.0, time.perf_counter() - funnel_started) * 1000.0
                    self._funnel_store_processing_ms.append(funnel_ms)
                    self._funnel_processing_ms.append(funnel_ms / max(1, len(events)))
                    batch_ms = max(0.0, time.perf_counter() - batch_started) * 1000.0
                    self._funnel_batch_processing_ms.append(batch_ms)
                    self._funnel_batch_sizes.append(len(events))
                    self._funnel_batch_count += 1
            except asyncio.CancelledError:
                    raise
                except Exception:
                    self._decision_attribution_errors += len(events)
                    logger.exception(
                        "scanner decision attribution batch persistence failed",
                        extra={
                            "aitos_extra": {
                                "batch_size": len(events),
                                "queue_depth": self._funnel_queue.qsize(),
                                "error_count": self._decision_attribution_errors,
                            }
                        },
                    )
                finally:
                    ledger_ms = max(0.0, time.perf_counter() - ledger_started) * 1000.0
                    self._decision_ledger_processing_ms.append(ledger_ms)

                # The authoritative decision ledger has completed (or recorded
                # an error) before callers are released. The optional funnel
                # projection remains asynchronous relative to scanner gates.
                for _, _, future in batch:
                    if not future.done():
                        future.set_result(None)

                funnel_started = time.perf_counter()
                try:
                    await asyncio.to_thread(self._persist_funnel_events, events)
                    self._funnel_persisted += len(events)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._funnel_errors += len(events)
                    logger.exception(
                        "scanner funnel batch persistence failed",
                        extra={
                            "aitos_extra": {
                                "batch_size": len(events),
                                "queue_depth": self._funnel_queue.qsize(),
                                "error_count": self._funnel_errors,
                            }
                        },
                    )
                finally:
                    funnel_ms = max(0.0, time.perf_counter() - funnel_started) * 1000.0
                    self._funnel_store_processing_ms.append(funnel_ms)
                    self._funnel_processing_ms.append(funnel_ms / max(1, len(events)))
                    self._funnel_batch_processing_ms.append(ledger_ms + funnel_ms)
                    self._funnel_batch_sizes.append(len(events))
                    self._funnel_batch_count += 1
            except asyncio.CancelledError:
                for _, _, future in batch:
                    if not future.done():
                        future.set_exception(
                            RuntimeError("scanner funnel persistence worker stopped")
                        )
                raise
            finally:
                for _ in batch:
                    self._funnel_queue.task_done()

    async def _record_funnel_many(self, events: list[dict[str, Any]]) -> None:
        """Enqueue related gate decisions together so the durable ledger batches them."""
        if not events:
            return
        await asyncio.gather(*(self._record_funnel(**dict(event)) for event in events))

    async def _record_funnel(self, **event: Any) -> None:
        """Queue batched diagnostics and await durable decision-ledger completion."""
        trace_id = _ACTIVE_SCAN_TRACE_ID.get()
        if trace_id:
            details = dict(event.get("details") or {})
            details.setdefault("trace_id", trace_id)
            event["details"] = details
        worker = getattr(self, "_funnel_worker_task", None)
        queue = getattr(self, "_funnel_queue", None)
        if worker is None or worker.done() or queue is None:
            try:
                await asyncio.to_thread(self._persist_decision_attribution, event)
            except Exception:
                logger.exception(
                    "scanner decision attribution persistence failed",
                    extra={
                        "aitos_extra": {
                            "symbol": event.get("symbol"),
                            "stage": event.get("stage"),
                        }
                    },
                )
            try:
                await asyncio.to_thread(self._persist_funnel_event, event)
            except Exception:
                logger.exception(
                    "directional funnel persistence failed",
                    extra={
                        "aitos_extra": {
                            "symbol": event.get("symbol"),
                            "stage": event.get("stage"),
                        }
                    },
                )
            return

        loop = asyncio.get_running_loop()
        future: asyncio.Future[None] = loop.create_future()
        wait_started = time.perf_counter()
        await queue.put((dict(event), loop.time(), future))
        self._funnel_enqueued += 1
        try:
            await future
        finally:
            self._decision_attribution_wait_ms.append(
                max(0.0, time.perf_counter() - wait_started) * 1000.0
            )

    def background_work_snapshot(self) -> dict[str, Any]:
        """Expose durable research-consumer state and diagnostic queue pressure."""
        consumer_task = getattr(self._financial_ml_subscription, "_task", None)
        return {
            "financial_ml_consumer": {
                "active": bool(consumer_task is not None and not consumer_task.done()),
                "group": FINANCIAL_ML_CONSUMER_GROUP,
                "max_in_flight": FINANCIAL_ML_MAX_IN_FLIGHT,
                "symbol_lock_count": len(self._financial_ml_symbol_locks),
                "active_symbol_locks": sum(
                    lock.locked() for lock in self._financial_ml_symbol_locks.values()
                ),
                "events_processed": self._financial_ml_events_processed,
                "errors": self._financial_ml_event_errors,
                "delivery": "redis_stream_at_least_once_ack_after_sqlite_commit",
            },
            "rest_recovery": (
                self._rest_recovery.snapshot()
                if self._rest_recovery is not None
                else {}
            ),
            "context_caches": {
                "funding": self._funding_cache.snapshot(),
                "open_interest": self._open_interest_cache.snapshot(),
                "klines": self._klines_cache.snapshot(),
            },
            "funnel_persistence": {
                "queue_depth": self._funnel_queue.qsize(),
                "queue_capacity": self._funnel_queue.maxsize,
                "enqueued": self._funnel_enqueued,
                "persisted": self._funnel_persisted,
                "errors": self._funnel_errors,
                "decision_attribution_errors": self._decision_attribution_errors,
                "batch_count": self._funnel_batch_count,
                "batch_size": self._scan_latency_summary(self._funnel_batch_sizes),
                "queue_wait": self._scan_latency_summary(self._funnel_queue_wait_ms),
                "decision_attribution_wait": self._scan_latency_summary(
                    self._decision_attribution_wait_ms
                ),
                "decision_ledger_processing": self._scan_latency_summary(
                    self._decision_ledger_processing_ms
                ),
                "funnel_store_processing": self._scan_latency_summary(
                    self._funnel_store_processing_ms
                ),
                "batch_processing": self._scan_latency_summary(
                    self._funnel_batch_processing_ms
                ),
                "processing": self._scan_latency_summary(self._funnel_processing_ms),
            },
        }

    def _footprint_tick_size(self, symbol: str) -> float | None:
        tick = self._footprint_tick_sizes.get(symbol)
        return tick if tick is not None and tick > 0 else None

    def _live_market_data(
        self, symbol: str, state: LiveMarketSnapshot | None = None
    ) -> tuple[list, Any, bool, bool, Any | None]:
        """Return fresh inputs from one immutable per-symbol snapshot."""
        state = state or self._live_cache.snapshot_immutable(symbol)
        if state is None:
            return [], None, False, False, None
        now = datetime.now(timezone.utc)
        trade_source_at = state.last_trade_source_at or state.last_trade_at
        book_source_at = state.last_book_source_at or state.last_book_at
        trade_fresh = (
            trade_source_at is not None
            and (now - trade_source_at).total_seconds()
            <= self._live_state_stale_seconds
        )
        book_fresh = (
            book_source_at is not None
            and state.order_book is not None
            and not getattr(state, "awaiting_book_recovery", False)
            and (now - book_source_at).total_seconds() <= self._live_state_stale_seconds
        )
        return (
            list(state.trades) if trade_fresh else [],
            state.order_book if book_fresh else None,
            trade_fresh,
            book_fresh,
            state.order_flow if trade_fresh else None,
        )

    def _analyze_amt(
        self, symbol: str, trades: list, klines: list, order_book: Any
    ) -> AMTContext | None:
        tick_size = self._footprint_tick_size(symbol)
        if tick_size is None or not trades:
            return None
        engine = self._amt_engines.setdefault(
            symbol, AMTEngine(tick_size, self._amt_value_area_pct, self._amt_ib_minutes)
        )
        context = engine.analyze(
            trades,
            klines=klines,
            book=order_book,
            previous_profile=self._last_amt_profile.get(symbol),
        )
        self._last_amt_profile[symbol] = context.profile
        self._last_amt_context[symbol] = context
        return context

    async def scan_symbol(
        self, symbol: str, reference_klines: list | None = None
    ) -> ScanCandidate | None:
        """Measure scanner stage execution without changing signal decisions."""
        import time

        started = time.perf_counter()
        collector = getattr(self, "_aitos_symbol_telemetry_collector", None)
        if collector is not None:
            try:
                collector.record_analysis(symbol)
            except (TypeError, ValueError):
                logger.debug(
                    "adaptive compute analysis telemetry sample rejected",
                    extra={"aitos_extra": {"symbol": symbol}},
                )
        trace_token = None
        try:
            from aitos.forensics.data_flow_hooks import (
                note_trace,
                record_error,
                record_input,
                record_output,
            )
            from aitos.forensics.data_flow_schema import PipelineStage

            record_input(PipelineStage.SCANNER.value, symbol=symbol)
            state = self._live_cache.snapshot(symbol)
            trace_id = (
                (state.last_trade_trace_id or state.last_book_trace_id)
                if state is not None
                else None
            )
            trace_event_id = (
                (state.last_trade_event_id or state.last_book_event_id)
                if state is not None
                else None
            )
            if not trace_id:
                trace_id = f"scan:{symbol.upper()}:{time.time_ns()}"
            trace_token = _ACTIVE_SCAN_TRACE_ID.set(trace_id)
            event_token = _ACTIVE_SCAN_EVENT_ID.set(trace_event_id or "")
            note_trace(
                trace_id=trace_id,
                stage=PipelineStage.SCANNER.value,
                symbol=symbol,
                event_id=trace_event_id,
                extra={"phase": "scan_started"},
            )
        except Exception:
            pass
        try:
            scan_task = asyncio.create_task(
                self._scan_symbol_impl(symbol, reference_klines),
                name=f"scanner-analysis-{symbol}",
            )
            lag_task = asyncio.create_task(
                _measure_event_loop_lag(scan_task),
                name=f"scanner-loop-lag-{symbol}",
            )
            try:
                result = await scan_task
            finally:
                # Let an already-due probe observe a synchronous stall, but
                # cancel an idle 10ms timer instead of adding it to every scan.
                await asyncio.sleep(0)
                if not lag_task.done():
                    lag_task.cancel()
                lag_result = await asyncio.gather(lag_task, return_exceptions=True)
                loop_lag_ms = lag_result[0]
                if isinstance(loop_lag_ms, (int, float)) and loop_lag_ms >= 50.0:
                    logger.warning(
                        "scanner analysis delayed the event loop",
                        extra={
                            "aitos_extra": {
                                "symbol": symbol,
                                "event_loop_lag_ms": round(loop_lag_ms, 3),
                                "scan_stage": "symbol_analysis",
                            }
                        },
                    )
        except Exception as exc:
            try:
                record_error(
                    PipelineStage.SCANNER.value,
                    symbol=symbol,
                    issue="processing_error",
                )
            except Exception:
                pass
            try:
                await self._record_funnel(
                    symbol=symbol,
                    side="UNKNOWN",
                    stage="scanner_error",
                    accepted=False,
                    reason=type(exc).__name__,
                    details={"error": str(exc)[:500]},
                )
            except Exception:
                pass
            raise
        finally:
            if trace_token is not None:
                _ACTIVE_SCAN_TRACE_ID.reset(trace_token)
            if "event_token" in locals():
                _ACTIVE_SCAN_EVENT_ID.reset(event_token)
        try:
            latency_ms = (time.perf_counter() - started) * 1000.0
            record_output(
                PipelineStage.SCANNER.value,
                symbol=symbol,
                latency_ms=latency_ms,
            )
            note_trace(
                trace_id=trace_id,
                stage=PipelineStage.SCANNER.value,
                symbol=symbol,
                latency_ms=latency_ms,
                event_id=trace_event_id,
                extra={
                    "phase": "scan_completed",
                    "candidate_found": result is not None,
                },
            )
        except Exception:
            pass
        return result

    async def _compute_feature_bundle(
        self,
        symbol: str,
        klines: list,
        trades: list,
        order_book: Any,
        tick_size: float | None,
        flow_features_override: Any | None,
        market_source: str,
    ) -> tuple[Any, ...]:
        """Reuse stable candle features without caching live order-flow state."""
        args = (
            klines,
            trades,
            max(100, self._trade_lookback),
            order_book,
            self._last_amt_profile.get(symbol),
            tick_size,
            self._amt_value_area_pct,
            self._amt_ib_minutes,
            self._footprint_signal_engine.imbalance_threshold,
            self._footprint_signal_engine.min_level_volume,
            flow_features_override,
        )
        if market_source != "websocket_live_state":
            return await run_scanner_cpu(compute_scanner_feature_bundle, *args)

        # Kline-derived indicators are unchanged while the candle snapshot is
        # unchanged. Avoid rebuilding signatures for every live trade and book
        # update: those inputs feed the dynamic calculations below, not this cache.
        candle_signature = tuple(
            (
                candle.open_time,
                candle.close_time,
                candle.open,
                candle.high,
                candle.low,
                candle.close,
                candle.volume,
            )
            for candle in klines
        )
        lock = self._feature_bundle_locks.setdefault(symbol, asyncio.Lock())
        async with lock:
            previous_profile = self._last_amt_profile.get(symbol)
            cached = self._feature_bundle_cache.get(symbol)
            candle_override = (
                cached[1]
                if cached is not None and cached[0] == candle_signature
                else None
            )
            result = await run_scanner_cpu(
                compute_scanner_feature_bundle,
                *args[:4],
                previous_profile,
                *args[5:],
                None,
                candle_override,
            )
            if candle_override is None:
                # Bundle layout: ATR, volatility, regime, structure, flow,
                # candle-CVD, AMT, footprint. Cache only the five candle values.
                candle_features = (
                    result[0],
                    result[1],
                    result[2],
                    result[3],
                    result[5],
                )
                self._feature_bundle_cache[symbol] = (
                    candle_signature,
                    candle_features,
                )
                self._feature_bundle_cache_misses += 1
            else:
                self._feature_bundle_cache_hits += 1
            return result

    async def _scan_symbol_impl(
        self, symbol: str, reference_klines: list | None = None
    ) -> ScanCandidate | None:
        self._require_initialized()

        async def fetch_completed_candle_context() -> tuple[Any, ...]:
            candles = await _timed_scanner_await(
                "scanner_rest_klines",
                symbol,
                self._exchange.fetch_klines(
                    symbol, self._timeframe, limit=self._kline_lookback
                ),
                extra={"timeframe": self._timeframe},
            )
            return tuple(candles)

        # Completed candles, funding and open interest are independent REST
        # context. Fetch them concurrently instead of serializing ~250ms of
        # network latency per call; per-symbol TTL caches still coalesce misses
        # and keep each snapshot deterministic for this symbol.
        context_timeout = min(
            2.5, max(0.5, float(self._tuning.analysis.timeout_seconds) * 0.5)
        )
        klines_raw, funding, oi_current = await asyncio.gather(
            _timed_scanner_context(
                "scanner_kline_context",
                symbol,
                self._klines_cache,
                fetch_completed_candle_context,
                timeout_seconds=context_timeout,
            ),
            _timed_scanner_context(
                "scanner_funding_context",
                symbol,
                self._funding_cache,
                lambda: self._exchange.fetch_funding_rate(symbol),
                timeout_seconds=context_timeout,
            ),
            _timed_scanner_context(
                "scanner_open_interest_context",
                symbol,
                self._open_interest_cache,
                lambda: self._exchange.fetch_open_interest(symbol),
                timeout_seconds=context_timeout,
            ),
        )
        klines = list(klines_raw)
        # REST may return the currently-forming candle. Structural signals
        # must be evaluated only on completed bars, irrespective of source.
        klines = [k for k in klines if getattr(k, "is_closed", True)]
        if len(klines) < 20:
            await self._record_funnel(
                symbol=symbol,
                side="LONG",
                stage="market_data_gate",
                accepted=False,
                reason="insufficient_klines",
                details={"kline_count": len(klines), "minimum": 20},
            )
            await self._record_funnel(
                symbol=symbol,
                side="SHORT",
                stage="market_data_gate",
                accepted=False,
                reason="insufficient_klines",
                details={"kline_count": len(klines), "minimum": 20},
            )
            logger.info(
                "paper signal diagnostics",
                extra={
                    "aitos_extra": {
                        "symbol": symbol,
                        "reason": "insufficient_klines",
                        "kline_count": len(klines),
                    }
                },
            )
            return None
        live_snapshot = self._live_cache.snapshot_immutable(symbol)
        _record_scanner_stage(
            "scanner_source_time_alignment",
            symbol,
            0.0,
            extra=_source_time_alignment(klines[-1], live_snapshot),
        )
        live_snapshot_version = (
            live_snapshot.version if live_snapshot is not None else None
        )
        (
            live_trades,
            live_book,
            live_trade_fresh,
            live_book_fresh,
            live_order_flow_features,
        ) = self._live_market_data(symbol, live_snapshot)
        live_inputs_fresh = (
            live_trade_fresh
            and live_book_fresh
            and bool(live_trades)
            and live_book is not None
        )
        live_fresh = live_inputs_fresh
        if self._tuning.mode == "live" and not live_inputs_fresh:
            for rejected_side in ("LONG", "SHORT"):
                await self._record_funnel(
                    symbol=symbol,
                    side=rejected_side,
                    stage="market_data_gate",
                    accepted=False,
                    reason="live_market_data_stale_or_unavailable",
                )
            logger.warning(
                "entry blocked: live market data is stale or unavailable",
                extra={
                    "aitos_extra": {"symbol": symbol, "market_source": "rest_fallback"}
                },
            )
            return None

        needs_rest_fallback = (
            not live_trade_fresh
            or not live_trades
            or not live_book_fresh
            or live_book is None
        )
        if (
            needs_rest_fallback
            and not self._rest_fallback_cooldown.allow(symbol)
            and not self._rest_recovery.has_inflight(symbol)
        ):
            _record_scanner_stage(
                "scanner_rest_fallback_suppressed",
                symbol,
                0.0,
                extra={
                    "cooldown_seconds": self._rest_fallback_cooldown.cooldown_seconds
                },
            )
            return None

        if live_trade_fresh and live_trades:
            trades = live_trades[-self._trade_lookback :]
            if live_book_fresh and live_book is not None:
                order_book = live_book
                market_source = "websocket_live_state"
            else:
                order_book, recovery_status = await self._rest_recovery.fetch(
                    symbol,
                    "order_book",
                    lambda: _timed_scanner_await(
                        "scanner_rest_order_book",
                        symbol,
                        self._exchange.fetch_order_book(symbol, limit=20),
                        extra={"market_source": "websocket_trades_rest_book"},
                    ),
                )
                if order_book is None:
                    _record_scanner_stage(
                        "scanner_rest_recovery_suppressed",
                        symbol,
                        0.0,
                        extra={"resource": "order_book"},
                    )
                    return None
                if recovery_status == "coalesced":
                    _record_scanner_stage(
                        "scanner_rest_recovery_coalesced",
                        symbol,
                        0.0,
                        extra={"resource": "order_book"},
                    )
                market_source = "websocket_trades_rest_book"
        else:
            if live_book_fresh and live_book is not None:
                trades, recovery_status = await self._rest_recovery.fetch(
                    symbol,
                    "trades",
                    lambda: _timed_scanner_await(
                        "scanner_rest_trades",
                        symbol,
                        self._exchange.fetch_recent_trades(
                            symbol, limit=self._trade_lookback
                        ),
                    ),
                )
                if trades is None:
                    _record_scanner_stage(
                        "scanner_rest_recovery_suppressed",
                        symbol,
                        0.0,
                        extra={"resource": "trades"},
                    )
                    return None
                if recovery_status == "coalesced":
                    _record_scanner_stage(
                        "scanner_rest_recovery_coalesced",
                        symbol,
                        0.0,
                        extra={"resource": "trades"},
                    )
                order_book = live_book
                market_source = "rest_trades_websocket_book"
            else:
                # The two REST fallbacks are independent. Fetch them together
                # rather than serializing their network latency on the scan path.
                (trades, trade_status), (order_book, book_status) = (
                    await asyncio.gather(
                        self._rest_recovery.fetch(
                            symbol,
                            "trades",
                            lambda: _timed_scanner_await(
                                "scanner_rest_trades",
                                symbol,
                                self._exchange.fetch_recent_trades(
                                    symbol, limit=self._trade_lookback
                                ),
                            ),
                        ),
                        self._rest_recovery.fetch(
                            symbol,
                            "order_book",
                            lambda: _timed_scanner_await(
                                "scanner_rest_order_book",
                                symbol,
                                self._exchange.fetch_order_book(symbol, limit=20),
                                extra={"market_source": "rest_fallback"},
                            ),
                        ),
                    )
                )
                if trades is None or order_book is None:
                    _record_scanner_stage(
                        "scanner_rest_recovery_suppressed",
                        symbol,
                        0.0,
                        extra={
                            "trades_status": trade_status,
                            "book_status": book_status,
                        },
                    )
                    return None
                if "coalesced" in {trade_status, book_status}:
                    _record_scanner_stage(
                        "scanner_rest_recovery_coalesced",
                        symbol,
                        0.0,
                        extra={
                            "trades_status": trade_status,
                            "book_status": book_status,
                        },
                    )
                market_source = "rest_fallback"
        market_snapshot_version = (
            live_snapshot_version if market_source == "websocket_live_state" else None
        )
        oi_previous = self._last_oi.get(symbol)
        tick_size = self._footprint_tick_size(symbol)
        feature_started = time.perf_counter()
        (
            atr,
            vol_percentile,
            regime,
            market_structure,
            flow_features,
            candle_cvd,
            amt_context,
            footprint_signals,
        ) = await _timed_scanner_await(
            "scanner_cpu_feature_bundle",
            symbol,
            self._compute_feature_bundle(
                symbol,
                klines,
                trades,
                order_book,
                tick_size,
                (
                    live_order_flow_features
                    if live_trade_fresh and live_trades
                    else None
                ),
                market_source,
            ),
        )
        if amt_context is not None:
            self._last_amt_profile[symbol] = amt_context.profile
            self._last_amt_context[symbol] = amt_context
        logger.debug(
            "scanner feature bundle computed using adaptive CPU execution",
            extra={
                "aitos_extra": {
                    "symbol": symbol,
                    "stage": "scanner_feature_bundle",
                    "latency_ms": round(
                        (time.perf_counter() - feature_started) * 1000.0, 3
                    ),
                    "worker": "adaptive_inline_or_process_pool",
                    "amt_footprint_included": amt_context is not None,
                }
            },
        )
        _set_active_scan_stage("scanner_directional_and_liquidity_scoring")
        structure_direction, structure_strength = (
            market_structure.bos_direction,
            market_structure.bos_strength,
        )
        try:
            from aitos.forensics.data_flow_hooks import (
                note_trace,
                record_input,
                record_output,
            )
            from aitos.forensics.data_flow_schema import PipelineStage

            # Keep provenance aligned with the exact immutable snapshot
            # used for this scan; a fresh mutable cache read could belong to a
            # later market-data version.
            trace_id = (
                _ACTIVE_SCAN_TRACE_ID.get()
                or (
                    (
                        live_snapshot.last_trade_trace_id
                        or live_snapshot.last_book_trace_id
                    )
                    if live_snapshot is not None
                    else None
                )
                or f"feature:{symbol.upper()}:{time.time_ns()}"
            )
            trace_event_id = _ACTIVE_SCAN_EVENT_ID.get() or (
                (live_snapshot.last_trade_event_id or live_snapshot.last_book_event_id)
                if live_snapshot is not None
                else None
            )
            record_input(PipelineStage.FEATURE.value, symbol=symbol)
            record_output(PipelineStage.FEATURE.value, symbol=symbol)
            note_trace(
                trace_id=trace_id,
                stage=PipelineStage.FEATURE.value,
                symbol=symbol,
                event_id=trace_event_id,
                extra={
                    "phase": "features_ready",
                    "market_source": market_source,
                },
            )
        except Exception:
            pass
        flow_score = flow_features.bias_score if flow_features else candle_cvd
        direction = determine_direction(
            structure_direction,
            flow_score,
            structure_bias=market_structure.bias,
            structure_event=market_structure.event,
        )
        from aitos.intelligence.adaptive_mtf import directional_diagnostics

        directional_funnel = directional_diagnostics(
            structure_direction,
            flow_score,
            structure_bias=market_structure.bias,
            structure_event=market_structure.event,
        )
        selected_side = (
            directional_funnel["long"]
            if direction == TradeSide.LONG
            else directional_funnel["short"] if direction == TradeSide.SHORT else None
        )
        candidate_rejection_reasons = (
            list(selected_side["rejection_reasons"])
            if selected_side is not None
            else sorted(
                set(
                    directional_funnel["long"]["rejection_reasons"]
                    + directional_funnel["short"]["rejection_reasons"]
                )
            )
        )
        try:
            funnel_events = []
            for side_key in ("long", "short"):
                side_diagnostic = directional_funnel[side_key]
                funnel_events.append(
                    {
                        "symbol": symbol,
                        "side": side_key,
                        "stage": "directional_gate",
                        "accepted": side_diagnostic["accepted_by_diagnostic"],
                        "reason": (
                            "accepted"
                            if side_diagnostic["accepted_by_diagnostic"]
                            else ",".join(side_diagnostic["rejection_reasons"])
                        ),
                        "details": {
                            "structure_direction": structure_direction,
                            "structure_bias": market_structure.bias,
                            "structure_event": market_structure.event,
                            "cvd_score": round(flow_score, 4),
                        },
                    }
                )
            funnel_events.append(
                {
                    "symbol": symbol,
                    "side": direction.value if direction else "UNKNOWN",
                    "stage": "direction_selection",
                    "accepted": direction is not None,
                    "reason": (
                        "selected" if direction is not None else "no_directional_setup"
                    ),
                    "details": {"cvd_score": round(flow_score, 4)},
                }
            )
            await self._record_funnel_many(funnel_events)
        except Exception:
            logger.exception(
                "could not persist directional funnel event",
                extra={"aitos_extra": {"symbol": symbol}},
            )
        logger.info(
            "directional signal funnel",
            extra={
                "aitos_extra": {
                    "symbol": symbol,
                    "structure_direction": structure_direction,
                    "structure_bias": market_structure.bias,
                    "structure_event": market_structure.event,
                    "cvd_score": round(flow_score, 4),
                    "selected_direction": direction.value if direction else "none",
                    "selected_rejection_reasons": candidate_rejection_reasons,
                    "long": directional_funnel["long"],
                    "short": directional_funnel["short"],
                }
            },
        )
        # Keep the OI baseline fresh even when the HTF gate rejects this entry.
        self._last_oi[symbol] = oi_current
        htf_alignment_score = 5.0
        htf_available = False
        amd_mtf_candles: dict[str, tuple[Any, ...]] = {}
        htf_diagnostics: dict[str, Any] = {
            "trend": "disabled",
            "reason": "htf_filter_disabled",
        }
        if direction is not None and self._tuning.scanner.htf_filter_enabled:
            _set_active_scan_stage("scanner_multi_timeframe_analysis")
            try:
                from aitos.intelligence.multi_timeframe import MultiTimeframeAnalyzer

                mtf = MultiTimeframeAnalyzer(
                    self._htf_cache,
                    lookback=self._tuning.scanner.htf_lookback,
                    freshness_grace_seconds=self._tuning.scanner.htf_freshness_grace_seconds,
                )
                mtf_result = await _timed_scanner_await(
                    "scanner_multi_timeframe_analysis",
                    symbol,
                    mtf.analyze(
                        self._exchange,
                        symbol,
                        direction,
                        klines,
                        flow_score=flow_score,
                        structure_bias=market_structure.bias,
                        allow_neutral=self._tuning.scanner.htf_allow_neutral,
                        neutral_min_score=self._tuning.scanner.htf_neutral_min_ltf_score,
                        countertrend_min_score=self._tuning.scanner.htf_countertrend_min_ltf_score,
                        alignment_balance_threshold=self._tuning.scanner.htf_alignment_balance_threshold,
                    ),
                )
                amd_mtf_candles = {
                    snapshot.timeframe: tuple(snapshot.candles)
                    for snapshot in mtf_result.snapshots
                    if snapshot.context.available and snapshot.candles
                }
                htf_diagnostics = dict(mtf_result.diagnostics)
                htf_available = bool(mtf_result.diagnostics["available_timeframes"])
                await self._record_funnel(
                    symbol=symbol,
                    side=direction.value,
                    stage="mtf_gate",
                    accepted=mtf_result.accepted,
                    reason=mtf_result.decision.reason,
                    details=htf_diagnostics,
                )
                if not mtf_result.accepted:
                    await self._record_funnel(
                        symbol=symbol,
                        side=direction.value,
                        stage="scanner_terminal",
                        accepted=False,
                        reason="mtf_rejected",
                        details={"mtf_reason": mtf_result.decision.reason},
                    )
                    await self._record_terminal_scan_rejection(
                        symbol=symbol,
                        direction=direction,
                        entry_price=float(klines[-1].close),
                        atr=float(atr),
                        regime=str(regime),
                        score=float(
                            htf_diagnostics.get("ltf_score", structure_strength or 0.0)
                        ),
                        reason=f"mtf_rejected:{mtf_result.decision.reason}",
                        market_snapshot_version=market_snapshot_version,
                    )
                    logger.info(
                        "entry rejected by six-timeframe adaptive policy",
                        extra={
                            "aitos_extra": {
                                "symbol": symbol,
                                "direction": direction.value,
                                "entry_timeframe": self._timeframe,
                                "mtf": htf_diagnostics,
                            }
                        },
                    )
                    return None
                mode = mtf_result.decision.mode
                htf_alignment_score = (
                    10.0
                    if mode == "aligned"
                    else 7.0 if mode == "neutral_or_mixed" else 6.0
                )
            except Exception as exc:
                await self._record_funnel(
                    symbol=symbol,
                    side=direction.value,
                    stage="mtf_gate",
                    accepted=False,
                    reason="mtf_analysis_error",
                    details={"error": str(exc)[:500]},
                )
                await self._record_funnel(
                    symbol=symbol,
                    side=direction.value,
                    stage="scanner_terminal",
                    accepted=False,
                    reason="mtf_analysis_error",
                )
                await self._record_terminal_scan_rejection(
                    symbol=symbol,
                    direction=direction,
                    entry_price=float(klines[-1].close),
                    atr=float(atr),
                    regime=str(regime),
                    score=float(structure_strength or 0.0),
                    reason=f"mtf_analysis_error:{type(exc).__name__}",
                    market_snapshot_version=market_snapshot_version,
                )
                logger.warning(
                    "entry blocked: multi-timeframe confirmation unavailable: %s",
                    str(exc),
                    extra={
                        "aitos_extra": {
                            "symbol": symbol,
                            "entry_timeframe": self._timeframe,
                            "error": str(exc),
                        }
                    },
                )
                return None

        live_state = live_snapshot
        _set_active_scan_stage("scanner_depth_and_liquidity_analysis")
        depth_events = (
            list(live_state.depth_event_history)
            if live_state is not None and market_source == "websocket_live_state"
            else []
        )
        liquidity_bundle = await _timed_scanner_await(
            "scanner_depth_and_liquidity_analysis",
            symbol,
            run_scanner_cpu(
                compute_scanner_liquidity_bundle,
                depth_events,
                order_book,
                trades,
                direction.value if direction is not None else None,
                int(time.time() * 1000),
            ),
        )
        depth_analysis = liquidity_bundle["depth_analysis"]
        ofi_score = (
            depth_analysis["ofi_score"] if depth_analysis["ofi_available"] else 5.0
        )
        ofi_directional_score = (
            ofi_score
            if direction == TradeSide.LONG
            else 10.0 - ofi_score if direction == TradeSide.SHORT else 5.0
        )
        if direction is not None and liquidity_bundle["adverse_flow_without_progress"]:
            await self._record_funnel(
                symbol=symbol,
                side=direction.value,
                stage="execution_quality_gate",
                accepted=False,
                reason="adverse_flow_without_price_progress",
                details={"market_source": market_source},
            )
            logger.info(
                "entry rejected: aggressive flow failed to produce price progress",
                extra={
                    "aitos_extra": {
                        "symbol": symbol,
                        "direction": direction.value,
                        "market_source": market_source,
                    }
                },
            )
            await self._record_funnel(
                symbol=symbol,
                side=direction.value,
                stage="scanner_terminal",
                accepted=False,
                reason="adverse_flow_without_price_progress",
                details={"market_source": market_source},
            )
            return None
        if direction is not None:
            await self._record_funnel(
                symbol=symbol,
                side=direction.value,
                stage="execution_quality_gate",
                accepted=True,
                reason="flow_progress_confirmed",
                details={"market_source": market_source},
            )

        liquidity_quality = liquidity_bundle["liquidity_quality"]
        depth_imbalance = liquidity_bundle["depth_imbalance"]
        liquidity_wall = liquidity_bundle["liquidity_wall"]
        sweep_potential = liquidity_bundle["sweep_potential"]
        absorption = liquidity_bundle["absorption"]
        liquidity_score = liquidity_bundle["liquidity_score"]
        orderflow_delta = flow_features.delta if flow_features else 0.0
        orderflow_cvd = flow_features.cvd if flow_features else 0.0
        orderflow_buy_ratio = flow_features.buy_ratio if flow_features else 0.5
        orderflow_aggression = flow_features.aggression if flow_features else 0.0
        orderflow_vwap = flow_features.vwap if flow_features else 0.0
        # Avoid chasing an already-extended impulse: compare the close with
        # the recent structural boundary in ATR units, not a fixed percentage.
        recent = klines[-7:-1]
        if recent and atr > 0:
            boundary = (
                max(float(k.high) for k in recent)
                if direction == TradeSide.LONG
                else min(float(k.low) for k in recent)
            )
            extension_atr = (
                ((float(klines[-1].close) - boundary) / atr)
                if direction == TradeSide.LONG
                else ((boundary - float(klines[-1].close)) / atr)
            )
            entry_timing_score = round(
                max(0.0, min(10.0, 8.0 - max(0.0, extension_atr) * 4.0)), 2
            )
        else:
            extension_atr = 0.0
            entry_timing_score = 5.0

        logger.info(
            "paper signal diagnostics",
            extra={
                "aitos_extra": {
                    "symbol": symbol,
                    "market_source": market_source,
                    "live_fresh": live_fresh,
                    "executed_trades": len(trades),
                    "structure": structure_direction,
                    "structure_strength": round(structure_strength, 2),
                    "structure_bias": market_structure.bias,
                    "structure_event": market_structure.event,
                    "candle_cvd": round(candle_cvd, 3),
                    "orderflow_bias": round(flow_score, 3),
                    "orderflow_delta": round(orderflow_delta, 6),
                    "orderflow_cvd": round(orderflow_cvd, 6),
                    "orderflow_buy_ratio": round(orderflow_buy_ratio, 4),
                    "orderflow_aggression": round(orderflow_aggression, 4),
                    "orderflow_vwap": round(orderflow_vwap, 6),
                    "liquidity_quality": liquidity_quality,
                    "depth_imbalance": depth_imbalance,
                    "liquidity_wall": liquidity_wall,
                    "sweep_potential": sweep_potential,
                    "absorption_proxy": absorption,
                    "liquidity_score": liquidity_score,
                    "order_book_flow_imbalance": ofi_directional_score,
                    "depth_event_count": depth_analysis["event_count"],
                    "depth_ofi_confidence": depth_analysis["ofi_confidence"],
                    "depth_ofi_available": depth_analysis["ofi_available"],
                    "depth_freshness_ms": depth_analysis["freshness_ms"],
                    "depth_fresh_event_count": depth_analysis["fresh_event_count"],
                    "depth_stale_event_count": depth_analysis["stale_event_count"],
                    "depth_inferred_cancel_qty": depth_analysis["inferred_cancel_qty"],
                    "depth_matched_execution_qty": depth_analysis[
                        "matched_execution_qty"
                    ],
                    "depth_attribution_pending_qty": depth_analysis[
                        "attribution_pending_qty"
                    ],
                    "depth_execution_attributed_ratio": depth_analysis[
                        "execution_attributed_ratio"
                    ],
                    "depth_cancellation_proxy_qty": depth_analysis[
                        "cancellation_proxy_qty"
                    ],
                    "depth_replenishment_qty": depth_analysis["replenishment_qty"],
                    "depth_bid_replenishment_qty": depth_analysis[
                        "bid_replenishment_qty"
                    ],
                    "depth_ask_replenishment_qty": depth_analysis[
                        "ask_replenishment_qty"
                    ],
                    "depth_bid_replenishment_ratio": depth_analysis[
                        "bid_replenishment_ratio"
                    ],
                    "depth_ask_replenishment_ratio": depth_analysis[
                        "ask_replenishment_ratio"
                    ],
                    "depth_replenishment_ratio": depth_analysis["replenishment_ratio"],
                    "depth_inferred_cancel_pressure": depth_analysis[
                        "inferred_cancel_pressure"
                    ],
                    "depth_bid_inferred_cancel_pressure": depth_analysis[
                        "bid_inferred_cancel_pressure"
                    ],
                    "depth_ask_inferred_cancel_pressure": depth_analysis[
                        "ask_inferred_cancel_pressure"
                    ],
                    "entry_extension_atr": round(extension_atr, 3),
                    "entry_timing_score": entry_timing_score,
                    "direction": direction.value if direction else "none",
                    "scanner_threshold": self._min_score_threshold,
                }
            },
        )
        if direction is None:
            await self._record_funnel(
                symbol=symbol,
                side="UNKNOWN",
                stage="scanner_terminal",
                accepted=False,
                reason="no_direction_selected",
                details={
                    "structure_direction": structure_direction,
                    "structure_bias": market_structure.bias,
                    "cvd_score": round(flow_score, 4),
                },
            )
            return None
        liquidity_gate = entry_liquidity_depth_rejection(
            direction=direction,
            liquidity_quality=liquidity_quality,
            depth_analysis=depth_analysis,
            min_liquidity_quality=self._tuning.scanner.min_liquidity_quality,
            max_directional_cancel_pressure=(
                self._tuning.scanner.max_directional_cancel_pressure
            ),
        )
        if liquidity_gate is not None:
            gate_reason, gate_details = liquidity_gate
            details = {
                "symbol": symbol,
                "market_source": market_source,
                "direction": direction.value,
                **gate_details,
            }
            await self._record_funnel(
                symbol=symbol,
                side=direction.value,
                stage="liquidity_depth_gate",
                accepted=False,
                reason=gate_reason,
                details=details,
            )
            await self._record_funnel(
                symbol=symbol,
                side=direction.value,
                stage="scanner_terminal",
                accepted=False,
                reason=gate_reason,
                details=details,
            )
            logger.info(
                "entry rejected by hard liquidity/depth guard",
                extra={"aitos_extra": details},
            )
            return None
        await self._record_funnel(
            symbol=symbol,
            side=direction.value,
            stage="liquidity_depth_gate",
            accepted=True,
            reason="liquidity_and_directional_depth_accepted",
            details={
                "liquidity_quality": liquidity_quality,
                "min_liquidity_quality": self._tuning.scanner.min_liquidity_quality,
                "ofi_available": depth_analysis["ofi_available"],
                "bid_inferred_cancel_pressure": depth_analysis[
                    "bid_inferred_cancel_pressure"
                ],
                "ask_inferred_cancel_pressure": depth_analysis[
                    "ask_inferred_cancel_pressure"
                ],
            },
        )
        adx_score = min(10.0, indicators.adx(klines) / 10.0)
        structure_boost = min(2.0, structure_strength * 0.2)
        if (
            market_structure.bias == "bullish"
            and direction == TradeSide.LONG
            or market_structure.bias == "bearish"
            and direction == TradeSide.SHORT
        ):
            trend_score = min(10.0, adx_score + structure_boost)
        elif market_structure.event == "choch":
            trend_score = max(0.0, adx_score - 0.5)
        else:
            trend_score = adx_score
        momentum = indicators.momentum_score(klines)
        trend_score = round(min(10.0, 0.85 * trend_score + 0.15 * momentum), 2)
        volatility_score = _volatility_fitness(vol_percentile)
        regime_score = REGIME_FIT_SCORE.get(regime, 5.0)
        lead_lag_available = bool(reference_klines) and symbol != self._reference_symbol
        lead_lag = (
            indicators.lead_lag_score(klines, reference_klines)
            if lead_lag_available
            else 5.0
        )
        relative_strength = (
            relative_strength_score(klines, reference_klines, direction.value)
            if lead_lag_available
            else 5.0
        )
        breakout_acceptance = (
            breakout_acceptance_score(klines, direction.value, atr=atr)
            if structure_direction in {"bullish_bos", "bearish_bos"}
            else 5.0
        )
        funding_score = funding_rate_score(funding, direction)
        price_moved_up = klines[-1].close > klines[0].close
        oi_score = oi_trend_score(oi_current, oi_previous, direction, price_moved_up)
        candle_auction = auction_context_score(klines, direction.value)
        live_auction = (
            live_auction_score(trades, order_book, direction.value)
            if live_fresh
            else 5.0
        )
        if amt_context is not None:
            location_score = (
                5.0 + (amt_context.price_location - 0.5) * 4.0
                if direction == TradeSide.LONG
                else 5.0 - (amt_context.price_location - 0.5) * 4.0
            )
            state_bias = {
                "trend": 1.0,
                "discovery_up": 0.8,
                "discovery_down": -0.8,
                "acceptance": 0.5,
                "rejection": -0.5,
                "balance": 0.0,
                "rotation": 0.0,
                "unknown": 0.0,
            }.get(amt_context.state.value, 0.0)
            state_bias = -state_bias if direction == TradeSide.SHORT else state_bias
            amt_score = round(
                max(
                    0.0,
                    min(
                        10.0,
                        location_score
                        + state_bias
                        + (amt_context.acceptance - amt_context.rejection),
                    ),
                ),
                2,
            )
        else:
            amt_score = live_auction if live_fresh else candle_auction
        tracker = self._liquidity_trackers.setdefault(symbol, LiquidityTracker())
        liquidity_events = tracker.update(order_book, trades)
        footprint_available = False
        if tick_size is not None and trades and footprint_signals is not None:
            interaction = self._interaction_engine.evaluate(
                footprint_signals, liquidity_events
            )
            footprint_available = True
            if interaction.direction != "neutral" and interaction.score > 0:
                interaction_score = (
                    5.0 + interaction.score * 0.5
                    if interaction.direction == direction.value
                    else max(0.0, 5.0 - interaction.score * 0.5)
                )
            elif footprint_signals.bias == "bullish":
                interaction_score = (
                    footprint_signals.delta_score + footprint_signals.imbalance_score
                ) / 2.0
                if direction == TradeSide.SHORT:
                    interaction_score = 10.0 - interaction_score
            elif footprint_signals.bias == "bearish":
                interaction_score = (
                    footprint_signals.delta_score + footprint_signals.imbalance_score
                ) / 2.0
                if direction == TradeSide.LONG:
                    interaction_score = 10.0 - interaction_score
            else:
                interaction_score = 5.0
                footprint_available = False
            interaction_score = round(min(10.0, max(0.0, interaction_score)), 2)
            interaction_rationale = (
                f"footprint={footprint_signals.bias}, interaction={interaction.kind}, "
                f"interaction_dir={interaction.direction}, "
                f"interaction_score={interaction_score:.1f}, tick_size={tick_size:g}, "
                f"available={footprint_available}"
            )
        else:
            interaction_score, interaction_rationale = (
                5.0,
                "footprint=not_configured; interaction=unavailable",
            )
            footprint_available = False
        rl_context = {
            "regime": regime,
            "direction": direction.value,
            "htf_trend_alignment": htf_alignment_score,
            "htf_trend": htf_diagnostics.get("trend", "disabled"),
            "trend_strength": trend_score,
            "liquidity_quality": liquidity_score,
            "order_flow_bias": flow_score,
            "auction_context": amt_score,
            "volatility": volatility_score,
            "market_regime": regime_score,
            "lead_lag": lead_lag,
            "funding_rate": funding_score,
            "open_interest_trend": oi_score,
            "footprint_interaction": interaction_score,
            "order_book_flow_imbalance": ofi_directional_score,
            "order_book_flow_imbalance_confidence": depth_analysis["ofi_confidence"],
            "depth_freshness_ms": depth_analysis["freshness_ms"],
            "depth_inferred_cancel_pressure": depth_analysis[
                "inferred_cancel_pressure"
            ],
            "depth_bid_inferred_cancel_pressure": depth_analysis[
                "bid_inferred_cancel_pressure"
            ],
            "depth_ask_inferred_cancel_pressure": depth_analysis[
                "ask_inferred_cancel_pressure"
            ],
            "depth_matched_execution_qty": depth_analysis["matched_execution_qty"],
            "depth_attribution_pending_qty": depth_analysis["attribution_pending_qty"],
            "depth_execution_attributed_ratio": depth_analysis[
                "execution_attributed_ratio"
            ],
            "depth_matched_bid_execution_qty": depth_analysis[
                "matched_bid_execution_qty"
            ],
            "depth_matched_ask_execution_qty": depth_analysis[
                "matched_ask_execution_qty"
            ],
            "depth_bid_cancellation_proxy_qty": depth_analysis[
                "bid_cancellation_proxy_qty"
            ],
            "depth_ask_cancellation_proxy_qty": depth_analysis[
                "ask_cancellation_proxy_qty"
            ],
            "depth_matched_trade_count": depth_analysis["matched_trade_count"],
            "depth_cancellation_proxy_qty": depth_analysis["cancellation_proxy_qty"],
            "depth_replenishment_ratio": depth_analysis["replenishment_ratio"],
            "depth_bid_replenishment_qty": depth_analysis["bid_replenishment_qty"],
            "depth_ask_replenishment_qty": depth_analysis["ask_replenishment_qty"],
            "depth_bid_replenishment_ratio": depth_analysis["bid_replenishment_ratio"],
            "depth_ask_replenishment_ratio": depth_analysis["ask_replenishment_ratio"],
            "entry_timing": entry_timing_score,
            "breakout_acceptance": breakout_acceptance,
            "relative_strength": relative_strength,
        }
        if amt_context is not None:
            rl_context.update(
                {
                    "amt_acceptance": amt_context.acceptance,
                    "amt_rejection": amt_context.rejection,
                    "amt_price_location": amt_context.price_location,
                    "amt_confidence": amt_context.confidence,
                }
            )
        rl_score = await self._rl_scorer.score(symbol, rl_context)
        rl_available = abs(float(rl_score) - 5.0) > 1e-9 or not isinstance(
            self._rl_scorer, NeutralRLScorer
        )
        if rl_available and abs(float(rl_score) - 5.0) < 1e-9:
            sample_count = getattr(self._rl_scorer, "sample_count", None)
            if callable(sample_count):
                try:
                    if sample_count(symbol, regime, direction.value) == 0:
                        rl_available = False
                except Exception:
                    pass
        a_stat_score, a_stat_result = await asyncio.to_thread(
            self._a_stat_bridge.evaluate,
            symbol=symbol,
            direction=direction,
            klines=klines,
            flow_score=flow_score,
            candle_cvd=candle_cvd,
            orderflow_vwap=orderflow_vwap,
            depth_imbalance=depth_imbalance,
            funding_score=funding_score,
            oi_score=oi_score,
            lead_lag=lead_lag,
            last_close=float(klines[-1].close),
        )
        a_stat_component = a_stat_score if a_stat_score is not None else 5.0
        component_scores = {
            "trend_strength": round(trend_score, 2),
            "liquidity_quality": liquidity_score,
            "order_flow_bias": flow_score,
            "auction_context": amt_score,
            "volatility": volatility_score,
            "market_regime": regime_score,
            "lead_lag": lead_lag,
            "funding_rate": funding_score,
            "open_interest_trend": oi_score,
            "rl_confidence": round(rl_score, 2),
            "footprint_interaction": interaction_score,
            "a_stat": a_stat_component,
            "order_book_flow_imbalance": ofi_directional_score,
            "entry_timing": entry_timing_score,
            "breakout_acceptance": breakout_acceptance,
            "relative_strength": relative_strength,
            "htf_trend_alignment": htf_alignment_score,
        }
        component_availability = {
            "trend_strength": True,
            "liquidity_quality": True,
            "order_flow_bias": True,
            "auction_context": True,
            "volatility": True,
            "market_regime": regime != "unknown",
            "lead_lag": lead_lag_available,
            "funding_rate": True,
            "open_interest_trend": oi_previous is not None,
            "rl_confidence": rl_available,
            "footprint_interaction": footprint_available,
            "a_stat": a_stat_score is not None,
            "order_book_flow_imbalance": depth_analysis["ofi_available"],
            "entry_timing": atr > 0,
            "breakout_acceptance": structure_direction
            in {"bullish_bos", "bearish_bos"},
            "relative_strength": lead_lag_available,
            "htf_trend_alignment": htf_available,
        }
        weight_total = sum(
            self._weights.get(k, 0.0)
            for k, available in component_availability.items()
            if available and k in component_scores
        )
        composite = (
            sum(
                component_scores[k] * self._weights.get(k, 0.0)
                for k, available in component_availability.items()
                if available and k in component_scores
            )
            / weight_total
            * 10
            if weight_total
            else 0.0
        )
        rationale = [
            f"{k.replace('_',' ')}={v:.1f}/10" for k, v in component_scores.items()
        ]
        rationale.append(
            f"executed_trades={len(trades)}, candle_cvd={candle_cvd:.1f}, live_auction={live_auction:.1f}, candle_auction={candle_auction:.1f}, amt_score={amt_score:.1f}, regime={regime}, structure={structure_direction}, direction={direction.value}, market_source={market_source}, ofi={ofi_score:.2f}, ofi_confidence={depth_analysis['ofi_confidence']:.3f}, ofi_freshness_ms={depth_analysis['freshness_ms']:.1f}, inferred_cancel_pressure={depth_analysis['inferred_cancel_pressure']:.3f}, replenishment_ratio={depth_analysis['replenishment_ratio']:.3f}, entry_extension_atr={extension_atr:.3f}"
        )
        if amt_context is not None:
            rationale.extend(
                [
                    f"amt_state={amt_context.state.value}, day_type={amt_context.day_type.value}, confidence={amt_context.confidence:.3f}",
                    f"amt_poc={amt_context.poc:g}, vah={amt_context.vah:g}, val={amt_context.val:g}, ib={amt_context.ib_low:g}-{amt_context.ib_high:g}",
                    f"amt_migration={amt_context.value_migration.value}, acceptance={amt_context.acceptance:.3f}, rejection={amt_context.rejection:.3f}",
                ]
            )
        if flow_features:
            rationale.append(
                f"orderflow delta={flow_features.delta:.4f}, cvd={flow_features.cvd:.4f}, buy_ratio={flow_features.buy_ratio:.3f}, aggression={flow_features.aggression:.3f}, vwap={flow_features.vwap:.4f}"
            )
        rationale.extend(
            [
                interaction_rationale,
                f"liquidity=orderbook+tradeflow, structure_strength={structure_strength:.1f}",
                f"structure_bias={market_structure.bias}, structure_event={market_structure.event}, last_swing={market_structure.last_swing_type}",
                f"regime={regime}",
                f"htf={htf_diagnostics.get('timeframe', 'disabled')}:{htf_diagnostics.get('trend', 'disabled')} "
                f"adx={float(htf_diagnostics.get('adx', 0.0)):.1f} "
                f"di_gap={float(htf_diagnostics.get('di_gap', 0.0)):.1f} "
                f"reason={htf_diagnostics.get('reason', 'not_evaluated')}",
                f"breakout_acceptance={breakout_acceptance:.1f}, relative_strength={relative_strength:.1f}",
                f"unavailable_features={[k for k, ok in component_availability.items() if not ok]}",
            ]
        )
        if a_stat_result is not None:
            rationale.append(
                f"a_stat p_up={a_stat_result.direction.up:.3f}, "
                f"p_down={a_stat_result.direction.down:.3f}, "
                f"ev={a_stat_result.expected_value:.6f}, "
                f"vol={a_stat_result.expected_volatility:.6f}, "
                f"tail={a_stat_result.tail_loss_probability:.3f}, "
                f"confidence={a_stat_result.probability_confidence:.3f}, "
                f"advanced_stack={a_stat_result.advanced is not None}"
            )
        scanned_at = _utc_now_iso()
        statistical_forecast = None
        if a_stat_result is not None and a_stat_result.advanced is not None:
            advanced = a_stat_result.advanced
            is_long = direction == TradeSide.LONG
            loss_tail = advanced.evt if is_long else advanced.upside_evt
            reference_variance = float(advanced.garch.long_run_variance)
            forecast_volatility = float(a_stat_result.expected_volatility)
            if (
                loss_tail is not None
                and isfinite(reference_variance)
                and reference_variance > 0.0
                and isfinite(forecast_volatility)
                and forecast_volatility >= 0.0
            ):
                statistical_forecast = {
                    "symbol": symbol,
                    "side": direction.value,
                    "horizon": self._timeframe,
                    "model_id": "aitos-contract-statistical-stack",
                    "model_version": "1",
                    "as_of": scanned_at,
                    "window_start": _timestamp_iso(
                        getattr(klines[0], "open_time", None), scanned_at
                    ),
                    "feature_snapshot_id": (f"{symbol}:{self._timeframe}:{scanned_at}"),
                    "sample_size": int(a_stat_result.sample_size),
                    "predicted_up": float(
                        a_stat_result.direction.up
                        if is_long
                        else a_stat_result.direction.down
                    ),
                    "downside_probability": float(
                        a_stat_result.downside_probability
                        if is_long
                        else a_stat_result.direction.up
                    ),
                    "forecast_volatility": forecast_volatility,
                    "reference_volatility": reference_variance**0.5,
                    "tail_probability": float(loss_tail.tail_probability),
                    "expected_shortfall": float(loss_tail.expected_shortfall),
                    "expected_return": float(
                        a_stat_result.expected_return * (1.0 if is_long else -1.0)
                    ),
                    "probability_confidence": float(
                        a_stat_result.probability_confidence
                    ),
                }
        world_intelligence_shadow = {}
        if self._world_intelligence_provider is not None:
            try:
                from aitos.world_intelligence.context import snapshot_to_dict

                snapshot = await asyncio.wait_for(
                    self._world_intelligence_provider.snapshot_for_asset(
                        symbol,
                        as_of=datetime.fromisoformat(scanned_at),
                    ),
                    timeout=self._world_intelligence_timeout_seconds,
                )
                if snapshot is not None:
                    world_intelligence_shadow = snapshot_to_dict(snapshot)
            except Exception as exc:
                logger.warning(
                    "world-intelligence shadow context unavailable: %s",
                    type(exc).__name__,
                    extra={"aitos_extra": {"symbol": symbol}},
                )
        candidate = ScanCandidate(
            symbol=symbol,
            direction=direction,
            composite_score=round(composite, 2),
            component_scores=component_scores,
            component_availability=component_availability,
            rationale=rationale,
            entry_price=klines[-1].close,
            atr=atr,
            regime=regime,
            scanned_at=scanned_at,
            htf_adx=float(htf_diagnostics.get("adx", 0.0)),
            trace_id=_ACTIVE_SCAN_TRACE_ID.get() or None,
            statistical_forecast=statistical_forecast,
            world_intelligence_shadow=world_intelligence_shadow,
            market_snapshot_version=market_snapshot_version,
        )
        if amd_mtf_candles:
            object.__setattr__(candidate, "_aitos_mtf_candles", amd_mtf_candles)
        event_features = self._financial_ml.event_features(symbol)
        from aitos.statistics.financial_volatility import (
            financial_volatility_features,
        )

        closes = [float(kline.close) for kline in klines]
        historical_returns = [
            log(closes[index] / closes[index - 1])
            for index in range(1, len(closes))
            if closes[index - 1] > 0 and closes[index] > 0
        ]
        volatility_features = financial_volatility_features(historical_returns)
        financial_ml_features = {
            "composite_score": candidate.composite_score,
            "trend_strength": component_scores["trend_strength"],
            "liquidity_quality": component_scores["liquidity_quality"],
            "order_flow_bias": component_scores["order_flow_bias"],
            "auction_context": component_scores["auction_context"],
            "volatility_score": component_scores["volatility"],
            "market_regime": component_scores["market_regime"],
            "lead_lag": component_scores["lead_lag"],
            "funding_rate": component_scores["funding_rate"],
            "open_interest_trend": component_scores["open_interest_trend"],
            "rl_confidence": component_scores["rl_confidence"],
            "footprint_interaction": component_scores["footprint_interaction"],
            "a_stat": component_scores["a_stat"],
            "order_book_flow_imbalance": component_scores["order_book_flow_imbalance"],
            "entry_timing": component_scores["entry_timing"],
            "breakout_acceptance": component_scores["breakout_acceptance"],
            "relative_strength": component_scores["relative_strength"],
            "atr_pct": (
                float(atr) / float(candidate.entry_price)
                if candidate.entry_price > 0
                else 0.0
            ),
            "side_sign": (1.0 if candidate.direction.value == "LONG" else -1.0),
            **event_features,
            **volatility_features,
        }
        from dataclasses import replace as replace_candidate

        candidate = replace_candidate(
            candidate, financial_ml_features=financial_ml_features
        )
        try:
            await asyncio.to_thread(
                self._financial_ml.register_candidate,
                candidate_id=candidate.candidate_id,
                symbol=symbol,
                side=direction.value,
                entry_price=float(candidate.entry_price),
                volatility=max(1e-6, financial_ml_features["atr_pct"]),
                features=financial_ml_features,
                created_at=scanned_at,
                trace_id=candidate.trace_id,
            )
        except Exception:
            logger.exception(
                "financial ML candidate registration failed",
                extra={
                    "aitos_extra": {
                        "symbol": symbol,
                        "candidate_id": candidate.candidate_id,
                    }
                },
            )
        await self._record_funnel(
            symbol=symbol,
            side=direction.value,
            stage="scanner_candidate",
            accepted=True,
            reason="candidate_scored",
            details={
                "composite_score": candidate.composite_score,
                "component_availability": candidate.component_availability,
                "regime": candidate.regime,
                "candidate_id": candidate.candidate_id,
                "market_snapshot_version": candidate.market_snapshot_version,
            },
        )
        await self._evaluate_adl_shadow(candidate)
        return candidate

    async def _evaluate_adl_shadow(self, candidate: ScanCandidate) -> None:
        """Attach ADL as an observational sidecar; never mutate scanner decisions."""
        if self._adl_runtime is None or self._adl_spec is None:
            return
        try:
            from aitos.decision.types import MarketSnapshot

            timestamp = datetime.fromisoformat(
                candidate.scanned_at.replace("Z", "+00:00")
            )
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            features = {
                "composite_score": float(candidate.composite_score),
                "trend": float(candidate.component_scores.get("trend_strength", 0.0))
                / 10.0,
                "order_flow": float(
                    candidate.component_scores.get("order_flow_bias", 0.0)
                )
                / 10.0,
                "liquidity": float(
                    candidate.component_scores.get("liquidity_quality", 0.0)
                )
                / 10.0,
                "volatility": float(candidate.component_scores.get("volatility", 0.0))
                / 10.0,
                "market_regime": float(
                    candidate.component_scores.get("market_regime", 0.0)
                )
                / 10.0,
                "component_scores": dict(candidate.component_scores),
                "component_availability": dict(candidate.component_availability),
                "regime": str(candidate.regime),
                "entry_price": float(candidate.entry_price),
                "atr": float(candidate.atr),
                "direction": candidate.direction.value,
                "htf_adx": float(candidate.htf_adx),
                "financial_ml_features": dict(candidate.financial_ml_features),
                "statistical_forecast": dict(candidate.statistical_forecast or {}),
                "world_intelligence_shadow": dict(candidate.world_intelligence_shadow),
                "risk_veto": False,
                "execution_veto": False,
                "data_integrity_veto": False,
            }
            snapshot = MarketSnapshot(
                symbol=candidate.symbol,
                timestamp=timestamp,
                features=features,
                source_versions={
                    "scanner": self.version,
                    "market_state": (
                        str(candidate.market_snapshot_version)
                        if candidate.market_snapshot_version is not None
                        else "unknown"
                    ),
                },
                snapshot_id=candidate.candidate_id,
            )
            result = await asyncio.to_thread(
                self._adl_runtime.evaluate, snapshot, self._adl_spec
            )
            await self._event_bus.publish(
                Event(
                    topic="decision.adl_shadow_evaluated",
                    payload={
                        "decision_id": result.decision_id,
                        "candidate_id": candidate.candidate_id,
                        "symbol": candidate.symbol,
                        "scanner_direction": candidate.direction.value,
                        "adl_action": result.action.value,
                        "adl_proposed_action": result.proposed_action.value,
                        "probabilities": dict(result.probabilities),
                        "raw_probabilities": dict(result.raw_probabilities),
                        "calibrated": result.calibrated,
                        "expected_value": result.expected_value,
                        "evidence_disagreement": result.evidence_disagreement,
                        "reasons": list(result.reasons),
                        "model_id": result.model_id,
                        "model_version": result.model_version,
                        "snapshot_id": candidate.candidate_id,
                        "trace_id": candidate.trace_id,
                        "market_snapshot_version": candidate.market_snapshot_version,
                        "shadow_mode": True,
                        "execution_eligible": False,
                    },
                    source_module=self.module_id,
                )
            )
        except Exception as exc:
            logger.warning(
                "ADL shadow evaluation failed; scanner candidate remains unchanged",
                extra={
                    "aitos_extra": {
                        "symbol": candidate.symbol,
                        "candidate_id": candidate.candidate_id,
                        "error": type(exc).__name__,
                    }
                },
            )

    async def _lightweight_rank_symbols(self, limit: int | None = None) -> list[str]:
        """Rank the configured universe cheaply before invoking full intelligence.

        This stage only requests a short candle window. It intentionally does not
        fetch order books, recent trades, funding, or open interest. Failed
        lightweight requests retain a deterministic fallback rank so temporary
        data-source issues do not crash the scan cycle.
        """
        limit = (
            self._tuning.analysis.expensive_analysis_limit if limit is None else limit
        )

        semaphore = asyncio.Semaphore(self._tuning.analysis.lightweight_concurrency)

        async def _score(symbol: str, index: int) -> tuple[str, float, int]:
            async with semaphore:
                try:
                    candles = await asyncio.wait_for(
                        self._exchange.fetch_klines(symbol, self._timeframe, limit=20),
                        timeout=self._tuning.analysis.timeout_seconds,
                    )
                    candles = [c for c in candles if getattr(c, "is_closed", True)]
                    if len(candles) < 5:
                        return symbol, -1.0, index
                    first_close = float(candles[0].close)
                    last_close = float(candles[-1].close)
                    if first_close <= 0 or last_close <= 0:
                        return symbol, -1.0, index
                    # Rank by executable activity rather than chasing the
                    # largest recent price move. Quote-volume proxy is close *
                    # base volume; median volume dampens one-candle spikes.
                    volumes = sorted(
                        float(c.volume) * float(c.close)
                        for c in candles
                        if float(c.volume) > 0 and float(c.close) > 0
                    )
                    if not volumes:
                        return symbol, -1.0, index
                    median_quote_activity = volumes[len(volumes) // 2]
                    closes = [float(c.close) for c in candles[-6:]]
                    previous_close = closes[-2] if len(closes) >= 2 else closes[-1]
                    short_return = (
                        closes[-1] / previous_close - 1.0 if previous_close > 0 else 0.0
                    )
                    self._lightweight_fingerprints[symbol] = (
                        f"{round(closes[-1], 10)}:{round(short_return, 5)}:"
                        f"{round(median_quote_activity, 2)}"
                    )
                    spread_range = (
                        max(float(c.high) - float(c.low) for c in candles) / last_close
                    )
                    stability = 1.0 / (1.0 + max(0.0, spread_range) * 100.0)
                    return symbol, median_quote_activity * stability, index
                except Exception as exc:
                    logger.debug(
                        "lightweight scanner screen failed; preserving fallback rank",
                        extra={
                            "aitos_extra": {
                                "symbol": symbol,
                                "error": str(exc),
                            }
                        },
                    )
                    return symbol, -1.0, index

        scores = await asyncio.gather(
            *(_score(symbol, index) for index, symbol in enumerate(self._symbols))
        )
        ranked = sorted(scores, key=lambda item: (-item[1], item[2]))
        selected = []
        cooldown_skipped = 0
        eligible = []
        for symbol, score, _ in ranked:
            fingerprint = self._lightweight_fingerprints.get(symbol, "unavailable")
            protected = symbol in getattr(self, "_aitos_protected_symbols", set())
            if (
                not protected
                and symbol != self._reference_symbol
                and self._candidate_rotation.should_skip(symbol, fingerprint)
            ):
                cooldown_skipped += 1
                continue
            eligible.append((symbol, score))
        selected = [symbol for symbol, _score in eligible[:limit]]

        adaptive_runtime = getattr(self, "_aitos_adaptive_compute_runtime", None)
        telemetry_collector = getattr(self, "_aitos_symbol_telemetry_collector", None)
        if adaptive_runtime is not None and telemetry_collector is not None:
            try:
                from aitos.compute.resource_governor import plan_symbol_capacity
                from aitos.compute.workload_estimator import estimate_symbol_workload

                protected_symbols = set(
                    getattr(self, "_aitos_protected_symbols", set())
                )
                position_protected_symbols = protected_symbols - {
                    self._reference_symbol
                }
                if self._reference_symbol in self._symbols:
                    protected_symbols.add(self._reference_symbol)
                ranked_scores = {symbol: score for symbol, score in eligible}
                for symbol in protected_symbols:
                    if symbol in self._symbols and symbol not in ranked_scores:
                        ranked_scores[symbol] = 0.0
                count = max(1, len(ranked_scores))
                workloads = []
                for rank_index, (symbol, _score) in enumerate(
                    sorted(
                        ranked_scores.items(),
                        key=lambda item: (-item[1], item[0]),
                    )
                ):
                    telemetry = telemetry_collector.snapshot(symbol)
                    estimated = estimate_symbol_workload(
                        telemetry,
                        symbol=symbol,
                        opportunity_score=10.0 * (count - rank_index) / count,
                        liquidity_score=10.0 * (count - rank_index) / count,
                        mandatory=(
                            symbol == self._reference_symbol
                            or symbol in protected_symbols
                        ),
                    )
                    workloads.append(estimated.workload)
                optional_budget = (
                    adaptive_runtime.budget_for_optional_work()
                    if callable(
                        getattr(adaptive_runtime, "budget_for_optional_work", None)
                    )
                    else adaptive_runtime.budget
                )
                capacity_plan = plan_symbol_capacity(
                    workloads,
                    optional_budget,
                    max_symbols=limit,
                )
                self._aitos_last_capacity_plan = capacity_plan
                # Open/pending symbols reserve their protected budget but are
                # not redundantly re-scanned as fresh trade candidates. Their
                # market-data and position services remain independently active.
                selected = [
                    symbol
                    for symbol in capacity_plan.selected_symbols
                    if (
                        symbol == self._reference_symbol
                        or symbol not in position_protected_symbols
                    )
                ]
                logger.info(
                    "adaptive scanner capacity applied",
                    extra={
                        "aitos_extra": {
                            "selected": len(selected),
                            "deferred": len(capacity_plan.deferred_symbols),
                            "protected": len(capacity_plan.protected_symbols),
                            "deep_analysis_limit": capacity_plan.deep_analysis_limit,
                            "protected_overcommit": (
                                capacity_plan.overcommitted_by_protected_work
                            ),
                            "cpu_capacity_units": (optional_budget.cpu_capacity_units),
                            "memory_budget_mb": (optional_budget.memory_budget_mb),
                            "pressure_level": int(
                                getattr(
                                    getattr(
                                        adaptive_runtime, "pressure_controller", None
                                    ),
                                    "level",
                                    0,
                                )
                            ),
                        }
                    },
                )
            except Exception as exc:
                logger.exception(
                    "adaptive scanner admission failed; retaining fixed safe cap",
                    extra={"aitos_extra": {"error": type(exc).__name__}},
                )
                selected = [symbol for symbol, _score in eligible[:limit]]
        logger.info(
            "lightweight scanner screening complete",
            extra={
                "aitos_extra": {
                    "universe_size": len(self._symbols),
                    "deep_analysis_budget": limit,
                    "selected_symbols": selected,
                    "screened_symbols": len(scores),
                    "cooldown_skipped": cooldown_skipped,
                    "candidate_rotation": self._candidate_rotation.snapshot(),
                }
            },
        )
        return selected

    async def scan_all(self) -> list[ScanCandidate]:
        self._require_initialized()
        queue_lag_seconds = None
        adaptive_runtime = getattr(self, "_aitos_adaptive_compute_runtime", None)
        if adaptive_runtime is not None:
            try:
                observe_pressure = getattr(
                    adaptive_runtime, "observe_process_pressure", None
                )
                if callable(observe_pressure):
                    queue_lag_provider = getattr(
                        self._event_bus, "queue_lag_seconds", None
                    )
                    if callable(queue_lag_provider):
                        try:
                            queue_lag_seconds = await queue_lag_provider()
                        except Exception:
                            logger.debug(
                                "event-bus queue pressure sample unavailable",
                                exc_info=True,
                            )
                    try:
                        observe_pressure(queue_lag_seconds=queue_lag_seconds)
                    except TypeError:
                        # Preserve compatibility with lightweight test doubles and
                        # older injected runtimes that expose a no-argument sampler.
                        observe_pressure()
                concurrency_gate = getattr(
                    self, "_aitos_adaptive_concurrency_gate", None
                )
                budget_for_optional = getattr(
                    adaptive_runtime, "budget_for_optional_work", None
                )
                if concurrency_gate is not None and callable(budget_for_optional):
                    optional_budget = budget_for_optional()
                    await concurrency_gate.set_limit(
                        min(
                            concurrency_gate.max_concurrency,
                            optional_budget.cpu_workers,
                        )
                    )
                    background_gate = getattr(
                        self, "_aitos_adaptive_background_gate", None
                    )
                    if background_gate is not None:
                        await background_gate.set_limit(
                            min(
                                background_gate.max_concurrency,
                                optional_budget.background_task_limit,
                            )
                        )
            except Exception:
                logger.exception(
                    "adaptive process pressure sampling failed; retaining last pressure state"
                )
        reference_klines = None
        if self._reference_symbol:
            try:
                reference_klines = await self._exchange.fetch_klines(
                    self._reference_symbol, self._timeframe, limit=self._kline_lookback
                )
            except Exception as exc:
                logger.error("failed to fetch reference symbol klines: %s", exc)

        selected_symbols = await self._lightweight_rank_symbols()
        if (
            adaptive_runtime is not None
            and int(adaptive_runtime.pressure_controller.level) == 3
        ):
            # At CRITICAL, the reference market is still fetched above, but no
            # optional per-symbol scan is admitted.
            selected_symbols = []

        async def _scan_one(symbol: str) -> ScanCandidate | None:
            async def run_scan() -> ScanCandidate | None:
                async with self._scan_semaphore:
                    try:
                        return await asyncio.wait_for(
                            self.scan_symbol(symbol, reference_klines),
                            timeout=self._tuning.analysis.timeout_seconds,
                        )
                    except Exception as exc:
                        logger.error(
                            "scan failed for symbol",
                            extra={
                                "aitos_extra": {"symbol": symbol, "error": str(exc)}
                            },
                        )
                        return None

            gate = getattr(self, "_aitos_adaptive_concurrency_gate", None)
            if gate is None:
                return await run_scan()
            async with gate.slot():
                return await run_scan()

        results = await asyncio.gather(
            *(_scan_one(symbol) for symbol in selected_symbols)
        )
        candidates = [candidate for candidate in results if candidate is not None]
        if adaptive_runtime is not None:
            try:
                # The start-of-cycle sample is a CPU-time baseline. Sampling
                # again after the expensive scan measures this cycle's actual
                # process CPU/RSS pressure rather than diluting it with idle time
                # between scans.
                observe_pressure = getattr(
                    adaptive_runtime, "observe_process_pressure", None
                )
                if callable(observe_pressure):
                    try:
                        observe_pressure(queue_lag_seconds=queue_lag_seconds)
                    except TypeError:
                        observe_pressure()
                concurrency_gate = getattr(
                    self, "_aitos_adaptive_concurrency_gate", None
                )
                budget_for_optional = getattr(
                    adaptive_runtime, "budget_for_optional_work", None
                )
                if concurrency_gate is not None and callable(budget_for_optional):
                    optional_budget = budget_for_optional()
                    await concurrency_gate.set_limit(
                        min(
                            concurrency_gate.max_concurrency,
                            optional_budget.cpu_workers,
                        )
                    )
            except Exception:
                logger.exception(
                    "adaptive end-of-cycle pressure sampling failed; "
                    "retaining last admission limit"
                )
        self._last_scan_at, self._last_candidate_count = _utc_now_iso(), len(candidates)
        self._last_candidate_symbols = tuple(
            sorted({item.symbol for item in candidates})
        )
        await self._event_bus.publish(
            Event(
                topic=TOPIC_SCAN_COMPLETE,
                payload={
                    "universe_symbols": len(self._symbols),
                    "symbols_screened": len(self._symbols),
                    "symbols_scanned": len(selected_symbols),
                    "deep_analysis_budget": self._tuning.analysis.expensive_analysis_limit,
                    "candidates_found": len(candidates),
                    "compute_pressure_level": (
                        int(adaptive_runtime.pressure_controller.level)
                        if adaptive_runtime is not None
                        else None
                    ),
                    "queue_pending_idle_seconds": queue_lag_seconds,
                    "adaptive_concurrency_limit": (
                        getattr(
                            getattr(self, "_aitos_adaptive_concurrency_gate", None),
                            "limit",
                            None,
                        )
                        if adaptive_runtime is not None
                        else None
                    ),
                },
                source_module=self.module_id,
            )
        )
        return candidates

    @property
    def target_opportunities(self) -> int:
        return self._top_n

    async def _record_terminal_scan_rejection(
        self,
        *,
        symbol: str,
        direction: TradeSide,
        entry_price: float,
        atr: float,
        regime: str,
        score: float,
        reason: str,
        market_snapshot_version: int | None = None,
    ) -> None:
        """Persist a rejected directional setup even when no candidate is emitted.

        MTF is a terminal scanner gate. Without this synthetic, evidence-only
        candidate, the rejected setup never enters counterfactual markout or
        decision attribution because scan_symbol() returns None before the
        normal ScanCandidate construction path.
        """
        candidate = ScanCandidate(
            symbol=symbol,
            direction=direction,
            composite_score=max(0.0, min(100.0, float(score))),
            component_scores={},
            component_availability={},
            rationale=[f"terminal_scanner_rejection={reason}"],
            entry_price=float(entry_price),
            atr=max(0.0, float(atr)),
            regime=str(regime),
            scanned_at=_utc_now_iso(),
            trace_id=_ACTIVE_SCAN_TRACE_ID.get() or None,
            market_snapshot_version=market_snapshot_version,
        )
        # Rejection attribution touches several synchronous SQLite stores. Keep
        # that durable work off the event loop so a busy ledger cannot stall
        # WebSocket ingestion, persistence ACKs, or Gateway publication.
        await _timed_scanner_await(
            "scanner_terminal_rejection_persistence",
            symbol,
            asyncio.to_thread(self.record_candidate_rejection, candidate, reason),
        )

    def record_candidate_rejection(
        self,
        candidate: ScanCandidate,
        reason: str,
        *,
        diagnostics: dict[str, Any] | None = None,
    ) -> None:
        self._financial_ml.reject_candidate(candidate.candidate_id, reason)
        if diagnostics is None:
            rejection_id = self._candidate_outcomes.record_rejection(candidate, reason)
        else:
            rejection_id = self._candidate_outcomes.record_rejection(
                candidate, reason, diagnostics=diagnostics
            )
        attribution_id = candidate.candidate_id or rejection_id
        if rejection_id:
            decision_records = [
                {
                    "decision_id": f"{rejection_id}:REJECTION",
                    "entity_id": attribution_id,
                    "symbol": candidate.symbol,
                    "side": candidate.direction.value,
                    "decision_type": "REJECTION",
                    "accepted": False,
                    "reason": reason,
                    "payload": {
                        "rejection_id": rejection_id,
                        "trace_id": candidate.trace_id,
                        "composite_score": candidate.composite_score,
                        "regime": candidate.regime,
                        "candidate_id": candidate.candidate_id,
                        "market_snapshot_version": candidate.market_snapshot_version,
                        **(
                            {"gate_diagnostics": dict(diagnostics)}
                            if diagnostics
                            else {}
                        ),
                        **(
                            {
                                "world_intelligence_shadow": dict(
                                    getattr(candidate, "world_intelligence_shadow", {})
                                )
                            }
                            if candidate.world_intelligence_shadow
                            else {}
                        ),
                    },
                    "candidate_id": candidate.candidate_id,
                },
                {
                    "decision_id": f"{rejection_id}:MARKOUT:900",
                    "entity_id": f"{attribution_id}:MARKOUT:900",
                    "symbol": candidate.symbol,
                    "side": candidate.direction.value,
                    "decision_type": "REJECTION",
                    "accepted": False,
                    "reason": reason,
                    "payload": {
                        "rejection_id": rejection_id,
                        "candidate_id": candidate.candidate_id,
                        "trace_id": candidate.trace_id,
                        "label_horizon_seconds": 900,
                        "label_kind": "COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT",
                    },
                    "candidate_id": candidate.candidate_id,
                    "outcome_provenance": "COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT",
                },
            ]
            try:
                record_many = getattr(
                    self._decision_outcome_ledger, "record_decisions", None
                )
                if callable(record_many):
                    record_many(decision_records)
                else:
                    # Compatibility for injected legacy ledger adapters.
                    for record in decision_records:
                        decision = dict(record)
                        decision_id = str(decision.pop("decision_id"))
                        self._decision_outcome_ledger.record_decision(
                            decision_id, **decision
                        )
            except Exception:
                logger.exception(
                    "candidate rejection attribution persistence failed",
                    extra={
                        "aitos_extra": {
                            "symbol": candidate.symbol,
                            "trace_id": candidate.trace_id,
                        }
                    },
                )
        self._candidate_rotation.record_rejection(
            candidate.symbol,
            reason,
            self._lightweight_fingerprints.get(
                candidate.symbol,
                f"{candidate.direction.value}:{candidate.regime}:{candidate.composite_score:.2f}",
            ),
        )

    def _reconcile_financial_ml_labels(self) -> int:
        """Publish resolved counterfactual barrier labels with their exact resolution time."""
        resolved = 0
        for label in self._financial_ml.pending_counterfactual_labels():
            candidate_id = str(label["candidate_id"])
            try:
                updated = self._decision_outcome_ledger.resolve_entity(
                    candidate_id,
                    outcome_value=float(label["net_return"]),
                    outcome_at=str(label["label_resolution_time"]),
                    outcome={
                        **dict(label.get("outcome") or {}),
                        "label": int(label["label"]),
                        "counterfactual": True,
                        "provenance": str(label["outcome_provenance"]),
                    },
                    candidate_id=candidate_id,
                    outcome_provenance=str(label["outcome_provenance"]),
                )
                if updated:
                    self._financial_ml.mark_ledger_synced(candidate_id)
                    resolved += updated
                else:
                    existing = self._decision_outcome_ledger.list_decisions(
                        entity_id=candidate_id
                    )
                    if existing and all(
                        row.get("outcome_value") is not None for row in existing
                    ):
                        self._financial_ml.mark_ledger_synced(candidate_id)
            except Exception:
                logger.exception(
                    "financial ML candidate label could not be synchronized to decision ledger",
                    extra={"aitos_extra": {"candidate_id": candidate_id}},
                )
        return resolved

    def _reconcile_candidate_markouts(self) -> int:
        """Resolve rejected-candidate decisions from the final 15-minute markout."""
        resolved = 0
        seen = getattr(self, "_reconciled_markout_ids", None)
        if seen is None:
            from collections import OrderedDict

            seen = OrderedDict()
            self._reconciled_markout_ids = seen
        cursor = getattr(self, "_reconciled_markout_cursor", None)
        for markout in self._candidate_outcomes.completed_markouts(
            horizon_seconds=900, after_rowid=cursor
        ):
            cursor_id = markout.get("cursor_id")
            attribution_id = str(markout.get("attribution_id") or "")
            if not attribution_id:
                if cursor_id is not None:
                    self._reconciled_markout_cursor = int(cursor_id)
                continue
            markout_entity_id = f"{attribution_id}:MARKOUT:900"
            # completed_markouts() returns the full 900s window on every pass;
            # re-querying the decision ledger for already-reconciled IDs
            # dominated scanner worker CPU. Outcomes are durable, so a
            # successfully handled ID never needs another ledger lookup.
            if markout_entity_id in seen:
                if cursor_id is not None:
                    self._reconciled_markout_cursor = int(cursor_id)
                continue
            outcome_states = self._decision_outcome_ledger.entity_outcome_states(
                (markout_entity_id, attribution_id)
            )
            _markout_total, markout_resolved = outcome_states.get(
                markout_entity_id, (0, 0)
            )
            if markout_resolved > 0:
                seen[markout_entity_id] = None
                seen.move_to_end(markout_entity_id)
                while len(seen) > 10_000:
                    seen.popitem(last=False)
                if cursor_id is not None:
                    self._reconciled_markout_cursor = int(cursor_id)
                continue
            observed_at = datetime.fromtimestamp(
                float(markout["observed_at"]), tz=timezone.utc
            ).isoformat()
            counterfactual_outcome = {
                "counterfactual": True,
                "provenance": "COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT",
                "horizon_seconds": 900,
                "markout_price": float(markout["price"]),
                "mae_pct": float(markout["mae_pct"]),
                "mfe_pct": float(markout["mfe_pct"]),
                "rejection_reason": str(markout["reason"]),
            }
            counterfactual_value = float(markout["signed_return_pct"]) / 100.0
            resolved_candidate_id = str(markout.get("candidate_id") or attribution_id)
            try:
                resolved += self._decision_outcome_ledger.resolve_entity(
                    markout_entity_id,
                    outcome_value=counterfactual_value,
                    outcome_at=observed_at,
                    outcome=counterfactual_outcome,
                    candidate_id=resolved_candidate_id,
                    outcome_provenance="COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT",
                )
                # Intermediate funnel GATE and REJECTION decisions share the
                # candidate's entity_id. Apply the same 900s counterfactual
                # markout so they are counterfactually evaluated rather than
                # left permanently unresolved, but never overwrite an entity
                # already resolved by a Financial-ML barrier label.
                gate_total, gate_resolved = outcome_states.get(attribution_id, (0, 0))
                if gate_total > 0 and gate_resolved == 0:
                    self._decision_outcome_ledger.resolve_entity(
                        attribution_id,
                        outcome_value=counterfactual_value,
                        outcome_at=observed_at,
                        outcome=counterfactual_outcome,
                        candidate_id=resolved_candidate_id,
                        outcome_provenance="COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT",
                    )
                seen[markout_entity_id] = None
                seen.move_to_end(markout_entity_id)
                while len(seen) > 10_000:
                    seen.popitem(last=False)
                if cursor_id is not None:
                    self._reconciled_markout_cursor = int(cursor_id)
            except Exception:
                logger.exception(
                    "rejected-candidate outcome reconciliation failed",
                    extra={
                        "aitos_extra": {
                            "symbol": markout.get("symbol"),
                            "rejection_id": markout.get("rejection_id"),
                        }
                    },
                )
        return resolved

    def clear_candidate_cooldown(self, symbol: str) -> None:
        self._candidate_rotation.force_recheck(symbol)

    async def iter_candidate_batches(self):
        """Analyse bounded batches, yielding each to downstream gates before refill."""
        self._require_initialized()
        adaptive_runtime = getattr(self, "_aitos_adaptive_compute_runtime", None)

        async def sample_adaptive_pressure() -> float | None:
            """Sample optional-work pressure without blocking protected services."""
            if adaptive_runtime is None:
                return None
            queue_lag_seconds = None
            try:
                queue_lag_provider = getattr(self._event_bus, "queue_lag_seconds", None)
                if callable(queue_lag_provider):
                    try:
                        queue_lag_seconds = await queue_lag_provider()
                    except Exception:
                        logger.debug(
                            "event-bus queue pressure sample unavailable",
                            exc_info=True,
                        )
                observe_pressure = getattr(
                    adaptive_runtime, "observe_process_pressure", None
                )
                if callable(observe_pressure):
                    try:
                        observe_pressure(queue_lag_seconds=queue_lag_seconds)
                    except TypeError:
                        observe_pressure()
                concurrency_gate = getattr(
                    self, "_aitos_adaptive_concurrency_gate", None
                )
                budget_for_optional = getattr(
                    adaptive_runtime, "budget_for_optional_work", None
                )
                if callable(budget_for_optional):
                    optional_budget = budget_for_optional()
                    if concurrency_gate is not None:
                        await concurrency_gate.set_limit(
                            min(
                                concurrency_gate.max_concurrency,
                                optional_budget.cpu_workers,
                            )
                        )
                    background_gate = getattr(
                        self, "_aitos_adaptive_background_gate", None
                    )
                    if background_gate is not None:
                        await background_gate.set_limit(
                            min(
                                background_gate.max_concurrency,
                                optional_budget.background_task_limit,
                            )
                        )
            except Exception:
                logger.exception(
                    "adaptive process pressure sampling failed; retaining last pressure state"
                )
            return queue_lag_seconds

        queue_lag_seconds = await sample_adaptive_pressure()
        reference_klines = None
        if self._reference_symbol:
            try:
                reference_klines = await self._exchange.fetch_klines(
                    self._reference_symbol, self._timeframe, limit=self._kline_lookback
                )
            except Exception as exc:
                logger.error("failed to fetch reference symbol klines: %s", exc)
        cfg = self._tuning.analysis
        selected = await self._lightweight_rank_symbols(limit=cfg.candidate_pool_limit)
        budget = min(cfg.max_candidate_analyses_per_cycle, cfg.candidate_pool_limit)
        selected = selected[:budget]
        if (
            adaptive_runtime is not None
            and int(adaptive_runtime.pressure_controller.level) == 3
        ):
            # Preserve anchor-data fetches while deferring all optional analyses.
            selected = []
        scanned = found = 0
        candidate_symbols_seen: set[str] = set()
        batch_size = max(1, cfg.candidate_batch_size)
        for offset in range(0, len(selected), batch_size):
            batch = selected[offset : offset + batch_size]

            async def scan_one(symbol: str) -> ScanCandidate | None:
                async def run_scan() -> ScanCandidate | None:
                    semaphore_started = time.perf_counter()
                    async with self._scan_semaphore:
                        self._scan_semaphore_wait_samples_ms.append(
                            (time.perf_counter() - semaphore_started) * 1000.0
                        )
                        scan_started = time.perf_counter()
                        stage_context: dict[str, Any] = {
                            "stage": "scanner_start",
                            "stage_started_at": scan_started,
                            "last_completed_stage": None,
                            "stage_durations_ms": {},
                        }
                        stage_token = _ACTIVE_SCAN_STAGE_CONTEXT.set(stage_context)
                        try:
                            result = await asyncio.wait_for(
                                self.scan_symbol(symbol, reference_klines),
                                timeout=cfg.timeout_seconds,
                            )
                            self._scan_completed_count += 1
                            latency_ms = (time.perf_counter() - scan_started) * 1000.0
                            self._scan_symbol_latency_samples_ms.append(latency_ms)
                            self._scan_symbol_diagnostics.append(
                                {
                                    "symbol": symbol,
                                    "status": "completed",
                                    "latency_ms": round(latency_ms, 3),
                                    "candidate": result is not None,
                                }
                            )
                            return result
                        except Exception as exc:
                            elapsed_ms = (time.perf_counter() - scan_started) * 1000.0
                            self._scan_symbol_latency_samples_ms.append(elapsed_ms)
                            timeout_stage = str(stage_context.get("stage") or "unknown")
                            stage_elapsed_ms = max(
                                0.0,
                                (
                                    time.perf_counter()
                                    - float(
                                        stage_context.get(
                                            "stage_started_at", scan_started
                                        )
                                    )
                                )
                                * 1000.0,
                            )
                            is_timeout = isinstance(exc, asyncio.TimeoutError)
                            if is_timeout:
                                self._scan_timeout_count += 1
                                self._scan_timeout_stage_counts[timeout_stage] = (
                                    self._scan_timeout_stage_counts.get(
                                        timeout_stage, 0
                                    )
                                    + 1
                                )
                            else:
                                self._scan_exception_count += 1
                            failure_details = {
                                "error": str(exc)[:500],
                                "timeout_stage": timeout_stage if is_timeout else None,
                                "timeout_stage_elapsed_ms": round(stage_elapsed_ms, 3),
                                "scan_elapsed_ms": round(elapsed_ms, 3),
                                "last_completed_stage": stage_context.get(
                                    "last_completed_stage"
                                ),
                            }
                            self._scan_symbol_diagnostics.append(
                                {
                                    "symbol": symbol,
                                    "status": (
                                        "timeout" if is_timeout else "exception"
                                    ),
                                    "latency_ms": round(elapsed_ms, 3),
                                    "timeout_stage": failure_details["timeout_stage"],
                                    "timeout_stage_elapsed_ms": failure_details[
                                        "timeout_stage_elapsed_ms"
                                    ],
                                    "last_completed_stage": failure_details[
                                        "last_completed_stage"
                                    ],
                                }
                            )
                            for rejected_side in ("LONG", "SHORT"):
                                await self._record_funnel(
                                    symbol=symbol,
                                    side=rejected_side,
                                    stage="scanner_batch",
                                    accepted=False,
                                    reason=(
                                        "scan_timeout"
                                        if is_timeout
                                        else "scan_exception"
                                    ),
                                    details=failure_details,
                                )
                            logger.error(
                                "candidate batch scan failed",
                                extra={
                                    "aitos_extra": {
                                        "symbol": symbol,
                                        **failure_details,
                                    }
                                },
                            )
                            return None
                        finally:
                            final_stage = stage_context.get("stage")
                            final_stage_started_at = stage_context.get(
                                "stage_started_at"
                            )
                            if final_stage and final_stage_started_at is not None:
                                durations = stage_context.setdefault(
                                    "stage_durations_ms", {}
                                )
                                durations[final_stage] = durations.get(
                                    final_stage, 0.0
                                ) + max(
                                    0.0,
                                    (
                                        time.perf_counter()
                                        - float(final_stage_started_at)
                                    )
                                    * 1000.0,
                                )
                            for stage_name, stage_latency_ms in stage_context.get(
                                "stage_durations_ms", {}
                            ).items():
                                samples = (
                                    self._scan_stage_latency_samples_ms.setdefault(
                                        stage_name, deque(maxlen=256)
                                    )
                                )
                                samples.append(max(0.0, float(stage_latency_ms)))
                            final_thread_started = stage_context.get(
                                "stage_thread_started_at"
                            )
                            if final_stage and final_thread_started is not None:
                                thread_durations = stage_context.setdefault(
                                    "stage_thread_cpu_ms", {}
                                )
                                thread_durations[final_stage] = thread_durations.get(
                                    final_stage, 0.0
                                ) + max(
                                    0.0,
                                    (time.thread_time() - float(final_thread_started))
                                    * 1000.0,
                                )
                            for stage_name, cpu_latency_ms in stage_context.get(
                                "stage_thread_cpu_ms", {}
                            ).items():
                                samples = (
                                    self._scan_stage_thread_cpu_samples_ms.setdefault(
                                        stage_name, deque(maxlen=256)
                                    )
                                )
                                samples.append(max(0.0, float(cpu_latency_ms)))
                            _ACTIVE_SCAN_STAGE_CONTEXT.reset(stage_token)

                gate = getattr(self, "_aitos_adaptive_concurrency_gate", None)
                if gate is None:
                    return await run_scan()
                async with gate.slot():
                    return await run_scan()

            batch_started = time.perf_counter()
            results = await asyncio.gather(*(scan_one(symbol) for symbol in batch))
            self._scan_batch_latency_samples_ms.append(
                (time.perf_counter() - batch_started) * 1000.0
            )
            self._scan_batch_count += 1
            scanned += len(batch)
            candidates = [item for item in results if item is not None]
            # Re-sample after each expensive batch so the next batch's admission
            # reflects actual work pressure, not only the previous idle interval.
            if adaptive_runtime is not None:
                queue_lag_seconds = await sample_adaptive_pressure()
            ranked = await self.rank(candidates, top_n=len(candidates))
            found += len(ranked)
            self._last_scan_at, self._last_candidate_count = _utc_now_iso(), found
            candidate_symbols_seen.update(item.symbol for item in ranked)
            self._last_candidate_symbols = tuple(sorted(candidate_symbols_seen))
            payload = {
                "phase": "batch_completed",
                "batch_index": offset // batch_size + 1,
                "batch_size": len(batch),
                "symbols_scanned": scanned,
                "analysis_budget": budget,
                "candidates_found": found,
                "ranked_symbols": [item.symbol for item in ranked],
                "compute_pressure_level": (
                    int(adaptive_runtime.pressure_controller.level)
                    if adaptive_runtime is not None
                    else None
                ),
                "queue_lag_seconds": queue_lag_seconds,
                "adaptive_concurrency_limit": (
                    getattr(
                        getattr(self, "_aitos_adaptive_concurrency_gate", None),
                        "limit",
                        None,
                    )
                    if adaptive_runtime is not None
                    else None
                ),
                "adaptive_background_limit": (
                    getattr(
                        getattr(self, "_aitos_adaptive_background_gate", None),
                        "limit",
                        None,
                    )
                    if adaptive_runtime is not None
                    else None
                ),
                "rotation": self._candidate_rotation.snapshot(),
            }
            logger.info(
                "candidate analysis batch completed", extra={"aitos_extra": payload}
            )
            await self._event_bus.publish(
                Event(
                    topic="market.candidate_rotation",
                    payload=payload,
                    source_module=self.module_id,
                )
            )
            yield ranked

    async def rank(
        self, candidates: list[ScanCandidate], top_n: int | None = None
    ) -> list[ScanCandidate]:
        n = top_n if top_n is not None else self._top_n
        from dataclasses import replace as replace_candidate

        # The scanner is normally fully initialized, but lightweight unit
        # harnesses and diagnostic callers may construct it without the
        # optional FinancialMLPipeline. In that case preserve the primary
        # strategy's score/ranking behavior rather than crashing; production
        # construction always installs the pipeline in __init__.
        financial_ml = getattr(self, "_financial_ml", None)
        scored: list[ScanCandidate] = []
        predictions_by_id: dict[str, Any] = {}
        if financial_ml is None:
            scored.extend(candidates)
        else:
            prediction_inputs = [
                (candidate.candidate_id, candidate.financial_ml_features)
                for candidate in candidates
            ]
            predict_many = getattr(financial_ml, "predict_many", None)
            if callable(predict_many):
                predictions = await asyncio.to_thread(predict_many, prediction_inputs)
            else:
                predictions = []
                for candidate in candidates:
                    predictions.append(
                        await asyncio.to_thread(
                            financial_ml.predict,
                            candidate.candidate_id,
                            candidate.financial_ml_features,
                        )
                    )
            if len(predictions) != len(candidates):
                raise RuntimeError("financial-ML prediction batch length mismatch")
            for candidate, prediction in zip(candidates, predictions):
                predictions_by_id[candidate.candidate_id] = prediction
                candidate = replace_candidate(
                    candidate,
                    meta_raw_probability=prediction.raw_probability,
                    meta_probability=prediction.calibrated_probability,
                    meta_accepted=(
                        prediction.accepted
                        if prediction.calibrated_probability is not None
                        else None
                    ),
                    meta_reason=prediction.reason,
                )
                scored.append(candidate)
                if prediction.calibrated_probability is not None:
                    await self._record_funnel(
                        symbol=candidate.symbol,
                        side=candidate.direction.value,
                        stage="financial_ml_meta_gate",
                        accepted=prediction.accepted,
                        reason=prediction.reason,
                        details={
                            "candidate_id": candidate.candidate_id,
                            "raw_probability": prediction.raw_probability,
                            "calibrated_probability": prediction.calibrated_probability,
                            "mode": prediction.mode,
                            "enforced": financial_ml.should_block(prediction),
                        },
                    )
        eligible = [
            candidate
            for candidate in scored
            if candidate.composite_score >= self._min_score_threshold
            and not (
                financial_ml is not None
                and getattr(financial_ml, "enforce", False)
                and financial_ml.should_block(predictions_by_id[candidate.candidate_id])
            )
        ]
        eligible_candidate_ids = {candidate.candidate_id for candidate in eligible}
        for candidate in scored:
            accepted = candidate.candidate_id in eligible_candidate_ids
            await self._record_funnel(
                symbol=candidate.symbol,
                side=candidate.direction.value,
                stage="scanner_score_gate",
                accepted=accepted,
                reason=(
                    "score_above_threshold"
                    if accepted
                    else (
                        "financial_ml_meta_rejected"
                        if candidate.composite_score >= self._min_score_threshold
                        and financial_ml is not None
                        and getattr(financial_ml, "enforce", False)
                        else "composite_score_below_threshold"
                    )
                ),
                details={
                    "composite_score": candidate.composite_score,
                    "minimum_score": self._min_score_threshold,
                    "trace_id": candidate.trace_id,
                    "candidate_id": candidate.candidate_id,
                    "meta_probability": candidate.meta_probability,
                },
            )
        ranked = self._ranking_hysteresis.rank(eligible, n)
        ranked_candidate_ids = {candidate.candidate_id for candidate in ranked}
        for candidate in eligible:
            accepted = candidate.candidate_id in ranked_candidate_ids
            if not accepted and financial_ml is not None:
                await asyncio.to_thread(
                    financial_ml.reject_candidate,
                    candidate.candidate_id,
                    "excluded_by_top_n_or_hysteresis",
                )
            await self._record_funnel(
                symbol=candidate.symbol,
                side=candidate.direction.value,
                stage="ranking_gate",
                accepted=accepted,
                reason=(
                    "selected_for_execution_queue"
                    if accepted
                    else "excluded_by_top_n_or_hysteresis"
                ),
                details={
                    "composite_score": candidate.composite_score,
                    "top_n": n,
                    "trace_id": candidate.trace_id,
                    "candidate_id": candidate.candidate_id,
                    "meta_probability": candidate.meta_probability,
                },
            )
        for candidate in scored:
            if (
                financial_ml is not None
                and candidate.candidate_id not in ranked_candidate_ids
                and candidate.candidate_id not in eligible_candidate_ids
            ):
                await asyncio.to_thread(
                    financial_ml.reject_candidate,
                    candidate.candidate_id,
                    "score_or_meta_gate_rejection",
                )
        return ranked

    async def decide_with_kernel(self, candidate: ScanCandidate, kernel: Any) -> Any:
        from aitos.kernel.ai_kernel import DecisionContext

        return await kernel.request_decision(
            DecisionContext(
                symbol=candidate.symbol,
                context={
                    "direction": candidate.direction.value,
                    "component_scores": candidate.component_scores,
                    "component_availability": dict(candidate.component_availability),
                    "regime": candidate.regime,
                    "entry_price": candidate.entry_price,
                    "candidate_id": candidate.candidate_id,
                    "financial_ml_meta": {
                        "raw_probability": candidate.meta_raw_probability,
                        "calibrated_probability": candidate.meta_probability,
                        "accepted": candidate.meta_accepted,
                        "reason": candidate.meta_reason,
                    },
                },
            )
        )

    def to_opportunity(
        self,
        candidate: ScanCandidate,
        risk_reward_multiples: tuple[float, ...] | None = None,
        atr_stop_multiplier: float = 1.5,
        strategy_id: str = "opportunity-scanner",
        is_production: bool = False,
        approved_by: str | None = None,
    ) -> Opportunity:
        entry = candidate.entry_price
        # Keep the first two partial targets conservative while allowing the
        # final runner target to expand with a confirmed HTF trend. Explicit
        # caller-supplied multiples always take precedence.
        if risk_reward_multiples is None:
            if candidate.htf_adx > 35.0:
                risk_reward_multiples = (1.0, 2.0, 3.3)
            elif candidate.htf_adx >= 25.0:
                risk_reward_multiples = (1.0, 2.0, 2.5)
            else:
                risk_reward_multiples = (1.0, 2.0, 3.0)
        stop_distance = (
            candidate.atr * atr_stop_multiplier if candidate.atr > 0 else entry * 0.01
        )
        if candidate.direction == TradeSide.LONG:
            stop_loss_price, take_profit_levels = entry - stop_distance, [
                entry + stop_distance * r for r in risk_reward_multiples
            ]
        else:
            stop_loss_price, take_profit_levels = entry + stop_distance, [
                entry - stop_distance * r for r in risk_reward_multiples
            ]
        return Opportunity(
            symbol=candidate.symbol,
            side=candidate.direction,
            entry_price=entry,
            stop_loss_price=stop_loss_price,
            take_profit_levels=take_profit_levels,
            confidence=round(candidate.composite_score / 100.0, 4),
            strategy_id=strategy_id,
            rationale="; ".join(candidate.rationale),
            agent_consensus={
                **dict(candidate.component_scores),
                "trace_id": candidate.trace_id,
                "candidate_id": candidate.candidate_id,
                "financial_ml_meta": {
                    "raw_probability": candidate.meta_raw_probability,
                    "calibrated_probability": candidate.meta_probability,
                    "accepted": candidate.meta_accepted,
                    "reason": candidate.meta_reason,
                    "mode": self._financial_ml.mode,
                    "features": dict(candidate.financial_ml_features),
                },
                **(
                    {
                        "world_intelligence_shadow": dict(
                            candidate.world_intelligence_shadow
                        )
                    }
                    if candidate.world_intelligence_shadow
                    else {}
                ),
                **(
                    {"statistical_forecast": dict(candidate.statistical_forecast)}
                    if candidate.statistical_forecast is not None
                    else {}
                ),
            },
            is_production=is_production,
            approved_by=approved_by,
            trailing_sl_enabled=True,
            regime=candidate.regime,
            timeframe=self._timeframe,
        )

    def _require_initialized(self) -> None:
        if not self._initialized:
            raise ModuleNotInitializedError(
                "OpportunityScanner.initialize() must be called first"
            )
