import asyncio
import threading
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from aitos.config.tuning import TuningSettings
from aitos.exchange.base import ExchangeAdapter
from aitos.intelligence.htf_cache import timeframe_delta
from aitos.intelligence.scanner import (
    FINANCIAL_ML_MAX_IN_FLIGHT,
    OpportunityScanner,
    ScanCandidate,
    _source_time_alignment,
    determine_direction,
    higher_timeframe_alignment,
    resolve_higher_timeframe,
)
from aitos.models.market import (
    FundingRate,
    Kline,
    OpenInterest,
    OrderBookSnapshot,
)
from aitos.models.market import TradeSide as MarketTradeSide

# isort: off
from aitos.models.market import TradeTick

# isort: on
from aitos.models.trade import TradeSide
from aitos.risk.models import PortfolioState
from aitos.trading.lifecycle import TradeLifecycle
from tests.test_indicators import make_klines, make_trending_up_klines

NOW = datetime.now(timezone.utc)


@pytest.mark.asyncio
async def test_scanner_initialization_warms_inline_cpu_modules(monkeypatch, event_bus):
    calls = []
    monkeypatch.setattr(
        "aitos.intelligence.scanner.warm_scanner_cpu_modules",
        lambda: calls.append("warmed"),
    )
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
        tuning=TuningSettings(),
    )
    await scanner.initialize({})
    try:
        assert calls == ["warmed"]
    finally:
        await scanner.shutdown()


@pytest.mark.asyncio
async def test_terminal_scan_rejection_persistence_runs_off_event_loop():
    scanner = object.__new__(OpportunityScanner)
    started = threading.Event()
    release = threading.Event()

    def blocking_persistence(_candidate, _reason):
        started.set()
        release.wait(timeout=0.5)

    scanner.record_candidate_rejection = blocking_persistence
    release_timer = threading.Timer(0.3, release.set)
    release_timer.start()
    started_at = time.perf_counter()
    try:
        task = asyncio.create_task(
            scanner._record_terminal_scan_rejection(
                symbol="BTCUSDT",
                direction=TradeSide.LONG,
                entry_price=100.0,
                atr=1.0,
                regime="TRENDING",
                score=80.0,
                reason="mtf_rejected:test",
            )
        )
        await asyncio.wait_for(task, timeout=0.1)
        await asyncio.sleep(0.05)
        assert started.is_set()
        assert task.done()
        pending = tuple(scanner._terminal_rejection_tasks)
        assert len(pending) == 1
        release.set()
        await asyncio.gather(*pending)
    finally:
        release.set()
        release_timer.cancel()
    assert time.perf_counter() - started_at < 0.2


class FakeScannerExchange(ExchangeAdapter):
    """Deterministic exchange double: BTCUSDT trends up strongly (clear long
    setup), ETHUSDT stays flat/choppy (no clear edge, should be skipped).

    Streaming methods intentionally remain alive after startup. The canonical
    market-data runtime treats an exhausted stream as a reconnect condition;
    returning immediately here therefore creates a tight reconnect loop during
    full-system wiring tests. Sleeping keeps the fake stream connected until
    the runtime cancels it during shutdown, matching a real long-lived socket.
    """

    def __init__(self):
        self.connected = False
        self.closed = False

    async def connect(self):
        self.connected = True

    async def close(self):
        self.closed = True

    async def fetch_exchange_info(self, symbols=None):
        from aitos.exchange.symbol_filters import SymbolFilters

        requested = list(symbols or ["BTCUSDT", "ETHUSDT"])
        return {
            symbol: SymbolFilters(
                symbol=symbol,
                step_size=0.001,
                tick_size=0.1,
                min_notional=5.0,
                quantity_precision=3,
                price_precision=1,
                status="TRADING",
                contract_type="PERPETUAL",
                quote_asset="USDT",
            )
            for symbol in requested
        }

    async def _connect_raw_dynamic(
        self, *, get_streams, changed, emit_reconnect=True, label="test"
    ):
        # Keep the managed-stream contract alive without generating synthetic
        # market events. Integration tests seed any required market context
        # explicitly; an exhausted stream would trigger a reconnect hot loop.
        await asyncio.sleep(3600)
        if False:
            yield None, label

    async def fetch_klines(self, symbol, timeframe, limit=500) -> list[Kline]:
        if symbol == "ETHUSDT":
            candles = make_klines(
                [100.0 + (0.3 if i % 2 == 0 else -0.3) for i in range(40)],
                taker_buy_ratio=0.5,
            )
        else:
            candles = make_trending_up_klines(n=40, start=100.0, step=2.0)
        interval = timeframe_delta(timeframe)
        latest_close = datetime.now(timezone.utc) - interval / 2
        return [
            replace(
                candle,
                timeframe=timeframe,
                open_time=latest_close - interval * (len(candles) - index),
                close_time=latest_close - interval * (len(candles) - index - 1),
            )
            for index, candle in enumerate(candles)
        ]

    async def fetch_order_book(self, symbol, limit=50) -> OrderBookSnapshot:
        return OrderBookSnapshot(
            symbol=symbol,
            bids=((99.9, 10.0),),
            asks=((100.0, 10.0),),
            last_update_id=1,
            timestamp=NOW,
        )

    async def fetch_recent_trades(self, symbol, limit=500):
        return []

    async def fetch_funding_rate(self, symbol) -> FundingRate:
        return FundingRate(
            symbol=symbol, funding_rate=-0.0003, funding_time=NOW, mark_price=100.0
        )

    async def fetch_open_interest(self, symbol) -> OpenInterest:
        return OpenInterest(symbol=symbol, open_interest=10_000.0, timestamp=NOW)

    async def stream_klines(self, symbols, timeframe) -> AsyncIterator[Kline]:
        await asyncio.sleep(3600)
        yield  # pragma: no cover

    async def stream_trades(self, symbols) -> AsyncIterator:
        await asyncio.sleep(3600)
        yield  # pragma: no cover

    async def stream_order_book(
        self, symbols, levels=20
    ) -> AsyncIterator[OrderBookSnapshot]:
        await asyncio.sleep(3600)
        yield  # pragma: no cover


def test_determine_direction_bullish_bos_with_confirming_flow():
    assert determine_direction("bullish_bos", cvd_score=7.0) == TradeSide.LONG


def test_determine_direction_bullish_bos_without_confirming_flow_is_none():
    assert determine_direction("bullish_bos", cvd_score=3.0) is None


def test_determine_direction_no_structure_relies_on_strong_cvd():
    assert determine_direction("none", cvd_score=7.0) == TradeSide.LONG
    assert determine_direction("none", cvd_score=3.0) == TradeSide.SHORT
    assert determine_direction("none", cvd_score=5.0) is None


@pytest.mark.asyncio
async def test_scan_symbol_passes_direction_and_component_scores_to_rl_scorer(
    event_bus,
):
    from aitos.intelligence.rl_policy import RLPolicyScorer

    captured_contexts = []

    class SpyRLScorer(RLPolicyScorer):
        async def score(self, symbol, context):
            captured_contexts.append(context)
            return 5.0

    exchange = FakeScannerExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT"],
        reference_symbol="",
        rl_scorer=SpyRLScorer(),
    )
    await scanner.initialize({})

    await scanner.scan_symbol("BTCUSDT")

    assert len(captured_contexts) == 1
    assert captured_contexts[0]["direction"] == "LONG"
    assert "trend_strength" in captured_contexts[0]
    assert "regime" in captured_contexts[0]


@pytest.mark.asyncio
async def test_scan_symbol_finds_long_setup_for_trending_symbol(event_bus):
    exchange = FakeScannerExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT", "ETHUSDT"],
        reference_symbol="",
    )
    await scanner.initialize({})

    candidate = await scanner.scan_symbol("BTCUSDT")

    assert candidate is not None
    assert candidate.direction == TradeSide.LONG
    assert 0 <= candidate.composite_score <= 100
    assert candidate.atr > 0
    assert any("regime=" in line for line in candidate.rationale)


@pytest.mark.asyncio
async def test_scan_symbol_returns_none_for_choppy_symbol(event_bus):
    exchange = FakeScannerExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT", "ETHUSDT"],
        reference_symbol="",
    )
    await scanner.initialize({})

    candidate = await scanner.scan_symbol("ETHUSDT")

    assert candidate is None


@pytest.mark.asyncio
async def test_scan_all_and_rank_returns_top_candidates(event_bus):
    exchange = FakeScannerExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT", "ETHUSDT"],
        reference_symbol="",
        min_score_threshold=0.0,
        top_n=5,
    )
    await scanner.initialize({})

    candidates = await scanner.scan_all()
    ranked = await scanner.rank(candidates)

    assert len(candidates) == 1
    assert ranked[0].symbol == "BTCUSDT"

    health = await scanner.health_check()
    assert health.details["last_candidate_count"] == 1

    await scanner.shutdown()
    assert exchange.closed is True


@pytest.mark.asyncio
async def test_rank_filters_below_threshold(event_bus):
    exchange = FakeScannerExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT"],
        reference_symbol="",
        min_score_threshold=999.0,
    )
    await scanner.initialize({})
    candidates = await scanner.scan_all()
    ranked = await scanner.rank(candidates)
    assert ranked == []


@pytest.mark.asyncio
async def test_rank_batches_financial_ml_off_event_loop_and_keeps_side_identity(
    event_bus,
):
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
        min_score_threshold=0.0,
        top_n=5,
    )
    await scanner.initialize({})
    original_pipeline = scanner._financial_ml
    candidate = await scanner.scan_symbol("BTCUSDT")
    assert candidate is not None
    long_candidate = replace(
        candidate, candidate_id="long-candidate", direction=TradeSide.LONG
    )
    short_candidate = replace(
        candidate, candidate_id="short-candidate", direction=TradeSide.SHORT
    )
    main_thread_id = threading.get_ident()
    heartbeat_ticks = []

    class FakeFinancialML:
        mode = "shadow"
        enforce = True

        def __init__(self):
            self.calls = 0
            self.thread_id = None

        def predict_many(self, inputs):
            self.calls += 1
            self.thread_id = threading.get_ident()
            time.sleep(0.05)
            return tuple(
                SimpleNamespace(
                    raw_probability=0.8 if candidate_id == "long-candidate" else 0.2,
                    calibrated_probability=(
                        0.8 if candidate_id == "long-candidate" else 0.2
                    ),
                    accepted=candidate_id == "long-candidate",
                    reason=(
                        "meta_acceptance_threshold_met"
                        if candidate_id == "long-candidate"
                        else "meta_probability_below_threshold"
                    ),
                    mode=self.mode,
                )
                for candidate_id, _ in inputs
            )

        @staticmethod
        def should_block(prediction):
            return not prediction.accepted

        @staticmethod
        def reject_candidate(*_args, **_kwargs):
            return None

        @staticmethod
        def close():
            return None

    fake_financial_ml = FakeFinancialML()
    scanner._financial_ml = fake_financial_ml

    async def heartbeat():
        for _ in range(5):
            await asyncio.sleep(0.01)
            heartbeat_ticks.append(True)

    heartbeat_task = asyncio.create_task(heartbeat())
    ranked = await scanner.rank([long_candidate, short_candidate])
    await heartbeat_task

    assert fake_financial_ml.calls == 1
    assert fake_financial_ml.thread_id != main_thread_id
    assert len(heartbeat_ticks) == 5
    assert [item.candidate_id for item in ranked] == ["long-candidate"]

    funnel = scanner._directional_funnel.snapshot()
    by_side = funnel["stages"]["scanner_score_gate"]["by_symbol"]["BTCUSDT"]["by_side"]
    assert by_side["LONG"]["accepted"] == 1
    assert by_side["SHORT"]["rejected"] == 1

    scanner._financial_ml = original_pipeline
    await scanner.shutdown()


@pytest.mark.asyncio
async def test_to_opportunity_places_atr_based_sl_and_r_multiple_tps(event_bus):
    exchange = FakeScannerExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus, exchange=exchange, symbols=["BTCUSDT"], reference_symbol=""
    )
    await scanner.initialize({})
    candidate = await scanner.scan_symbol("BTCUSDT")

    opportunity = scanner.to_opportunity(
        candidate, risk_reward_multiples=(1.0, 2.0, 3.0), atr_stop_multiplier=1.5
    )

    assert opportunity.side == TradeSide.LONG
    assert opportunity.stop_loss_price < opportunity.entry_price
    stop_distance = opportunity.entry_price - opportunity.stop_loss_price
    assert len(opportunity.take_profit_levels) == 3
    assert opportunity.take_profit_levels[0] == pytest.approx(
        opportunity.entry_price + stop_distance * 1.0
    )
    assert opportunity.take_profit_levels[2] == pytest.approx(
        opportunity.entry_price + stop_distance * 3.0
    )
    assert opportunity.trailing_sl_enabled is True
    assert 0.0 <= opportunity.confidence <= 1.0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("adx", "expected_last_r"),
    [(20.0, 3.0), (30.0, 2.5), (40.0, 3.3)],
)
async def test_default_final_target_adapts_to_confirmed_htf_adx(
    event_bus, adx, expected_last_r
):
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
    )
    candidate = ScanCandidate(
        symbol="BTCUSDT",
        direction=TradeSide.LONG,
        composite_score=80.0,
        component_scores={},
        component_availability={},
        rationale=[],
        entry_price=100.0,
        atr=1.0,
        regime="trending",
        htf_adx=adx,
    )
    opportunity = scanner.to_opportunity(candidate)
    stop_distance = candidate.atr * 1.5
    assert opportunity.take_profit_levels[-1] == pytest.approx(
        candidate.entry_price + stop_distance * expected_last_r
    )


@pytest.mark.asyncio
async def test_scanner_to_lifecycle_end_to_end(event_bus, risk_engine):
    exchange = FakeScannerExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT", "ETHUSDT"],
        reference_symbol="",
        min_score_threshold=0.0,
    )
    await scanner.initialize({})
    lifecycle = TradeLifecycle(event_bus=event_bus, risk_engine=risk_engine)
    await lifecycle.initialize({})

    candidates = await scanner.scan_all()
    ranked = await scanner.rank(candidates)
    assert ranked

    opportunity = scanner.to_opportunity(ranked[0])
    portfolio = PortfolioState(
        equity_usd=10_000.0, peak_equity_usd=10_000.0, volatility_percentile=30.0
    )

    trade = await lifecycle.submit_opportunity(opportunity, portfolio)

    assert trade.state.value == "position_opened"
    assert trade.symbol == "BTCUSDT"
    assert len(trade.take_profit_levels) == 3


@pytest.mark.asyncio
async def test_scanner_ignores_in_progress_rest_candle(event_bus):
    class FormingCandleExchange(FakeScannerExchange):
        async def fetch_klines(self, symbol, timeframe, limit=500):
            candles = await super().fetch_klines(symbol, timeframe, limit)
            interval = timeframe_delta(timeframe)
            forming = replace(
                candles[-1],
                open_time=candles[-1].close_time,
                close_time=candles[-1].close_time + interval,
                is_closed=False,
            )
            return [*candles, forming]

    exchange = FormingCandleExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus, exchange=exchange, symbols=["BTCUSDT"], reference_symbol=""
    )
    await scanner.initialize({})
    expected = (await exchange.fetch_klines("BTCUSDT", "15m", 40))[-2].close
    candidate = await scanner.scan_symbol("BTCUSDT")
    assert candidate is not None
    assert candidate.entry_price == expected
    assert "entry_timing" in candidate.component_scores
    assert "breakout_acceptance" in candidate.component_scores


@pytest.mark.asyncio
async def test_live_scanner_blocks_when_websocket_market_state_is_stale(event_bus):
    exchange = FakeScannerExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT"],
        reference_symbol="",
        tuning=TuningSettings(mode="live"),
    )
    await scanner.initialize({})
    assert await scanner.scan_symbol("BTCUSDT") is None
    await scanner.shutdown()


def test_resolve_higher_timeframe_uses_conservative_auto_mapping():
    assert resolve_higher_timeframe("15m") == "1h"
    assert resolve_higher_timeframe("5m") == "15m"
    assert resolve_higher_timeframe("15m", "4h") == "4h"


def test_htf_alignment_accepts_matching_directional_trend():
    aligned, details = higher_timeframe_alignment(
        make_trending_up_klines(n=80, step=2.0), TradeSide.LONG
    )
    assert aligned is True
    assert details["trend"] == "bullish"
    assert details["adx"] >= 25.0


def test_htf_alignment_rejects_countertrend_ltf_signal():
    aligned, details = higher_timeframe_alignment(
        make_trending_up_klines(n=80, step=2.0), TradeSide.SHORT
    )
    assert aligned is False
    assert details["reason"] == "ltf_signal_opposes_htf_trend"


def test_htf_alignment_fails_closed_for_choppy_or_insufficient_data():
    choppy = make_klines(
        [100.0 + (0.3 if i % 2 == 0 else -0.3) for i in range(80)],
        taker_buy_ratio=0.5,
    )
    aligned, details = higher_timeframe_alignment(choppy, TradeSide.LONG)
    assert aligned is False
    assert details["reason"] == "htf_trend_weak_or_choppy"

    aligned, details = higher_timeframe_alignment(
        make_trending_up_klines(n=20), TradeSide.LONG
    )
    assert aligned is False
    assert details["reason"] == "insufficient_htf_history"


@pytest.mark.asyncio
async def test_scanner_blocks_ltf_long_when_htf_is_bearish(event_bus):
    class CountertrendHTFExchange(FakeScannerExchange):
        async def fetch_klines(self, symbol, timeframe, limit=500):
            if timeframe == "1h":
                closes = [200.0 - i * 2.0 for i in range(80)]
                return make_klines(closes, taker_buy_ratio=0.35)
            return make_trending_up_klines(n=80, step=2.0)

    exchange = CountertrendHTFExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT"],
        reference_symbol="",
    )
    await scanner.initialize({})
    assert await scanner.scan_symbol("BTCUSDT") is None
    pending_rejections = tuple(scanner._terminal_rejection_tasks)
    if pending_rejections:
        await asyncio.gather(*pending_rejections)
    with scanner._candidate_outcomes._lock:
        rows = scanner._candidate_outcomes._conn.execute(
            "SELECT reason, entry_price, side FROM candidate_rejections"
        ).fetchall()
    assert len(rows) == 1
    assert rows[0]["reason"].startswith("mtf_rejected:")
    assert rows[0]["entry_price"] > 0
    assert rows[0]["side"] == "LONG"
    await scanner.shutdown()


@pytest.mark.asyncio
@pytest.mark.asyncio
async def test_scanner_health_exposes_decision_outcome_ledger_snapshot(event_bus):
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
    )
    await scanner.initialize({})
    health = await scanner.health_check()
    ledger = health.details["decision_outcome_ledger"]
    assert ledger["decisions_total"] == 0
    assert ledger["resolved_total"] == 0
    assert ledger["unresolved_total"] == 0
    assert ledger["by_provenance"] == {}
    await scanner.shutdown()


async def test_to_opportunity_preserves_statistical_forecast_identity(event_bus):
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
    )
    forecast = {
        "symbol": "BTCUSDT",
        "horizon": "15m",
        "side": "LONG",
        "model_id": "aitos-contract-statistical-stack",
        "model_version": "1",
        "as_of": "2026-11-07T10:00:00+00:00",
        "sample_size": 256,
        "forecast_volatility": 0.04,
        "reference_volatility": 0.02,
        "tail_probability": 0.2,
        "expected_shortfall": 0.05,
    }
    candidate = ScanCandidate(
        symbol="BTCUSDT",
        direction=TradeSide.LONG,
        composite_score=80.0,
        component_scores={"a_stat": 8.0},
        component_availability={"a_stat": True},
        rationale=["statistical forecast available"],
        entry_price=100.0,
        atr=1.0,
        regime="trending",
        statistical_forecast=forecast,
    )
    opportunity = scanner.to_opportunity(candidate)
    assert opportunity.timeframe == scanner._timeframe
    assert opportunity.agent_consensus["statistical_forecast"] == forecast


@pytest.mark.asyncio
async def test_financial_ml_candidate_identity_flows_through_shadow_scanner(event_bus):
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
        min_score_threshold=0.0,
        top_n=5,
    )
    await scanner.initialize({})
    candidate = await scanner.scan_symbol("BTCUSDT")
    assert candidate is not None
    assert len(candidate.candidate_id) == 32
    assert "sv_log_variance" in candidate.financial_ml_features
    assert "jump_intensity" in candidate.financial_ml_features

    persisted = scanner._financial_ml._conn.execute(
        "SELECT candidate_id,status,features_json FROM financial_ml_candidates "
        "WHERE candidate_id=?",
        (candidate.candidate_id,),
    ).fetchone()
    assert persisted is not None
    assert persisted["status"] == "PENDING"

    ranked = await scanner.rank([candidate])
    assert len(ranked) == 1
    assert ranked[0].meta_probability is None
    opportunity = scanner.to_opportunity(ranked[0])
    assert opportunity.agent_consensus["candidate_id"] == candidate.candidate_id
    assert opportunity.agent_consensus["financial_ml_meta"]["mode"] == "shadow"

    await scanner.shutdown()


@pytest.mark.asyncio
async def test_scan_symbol_cancels_idle_event_loop_lag_probe(monkeypatch, event_bus):
    from aitos.intelligence import scanner as scanner_module

    probe_cancelled = asyncio.Event()

    async def idle_probe(_task, *, interval_seconds=0.01):
        try:
            await asyncio.Event().wait()
        finally:
            probe_cancelled.set()

    monkeypatch.setattr(scanner_module, "_measure_event_loop_lag", idle_probe)
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
    )
    await scanner.initialize({})

    async def no_op_scan(_symbol, _reference_klines=None):
        return None

    monkeypatch.setattr(scanner, "_scan_symbol_impl", no_op_scan)
    assert await scanner.scan_symbol("BTCUSDT") is None
    assert probe_cancelled.is_set()

    await scanner.shutdown()


@pytest.mark.asyncio
async def test_scan_symbol_records_rest_and_context_stage_timings(event_bus):
    from aitos.forensics.data_flow_registry import get_data_flow_registry

    registry = get_data_flow_registry()
    registry.reset()
    exchange = FakeScannerExchange()
    fetch_klines_calls = 0
    original_fetch_klines = exchange.fetch_klines

    async def counted_fetch_klines(symbol, timeframe, limit=500):
        nonlocal fetch_klines_calls
        fetch_klines_calls += 1
        return await original_fetch_klines(symbol, timeframe, limit=limit)

    exchange.fetch_klines = counted_fetch_klines
    fetch_rest_trades_calls = 0
    fetch_rest_book_calls = 0
    original_fetch_recent_trades = exchange.fetch_recent_trades
    original_fetch_order_book = exchange.fetch_order_book

    async def counted_fetch_recent_trades(symbol, limit=500):
        nonlocal fetch_rest_trades_calls
        fetch_rest_trades_calls += 1
        return await original_fetch_recent_trades(symbol, limit=limit)

    async def counted_fetch_order_book(symbol, limit=50):
        nonlocal fetch_rest_book_calls
        fetch_rest_book_calls += 1
        return await original_fetch_order_book(symbol, limit=limit)

    exchange.fetch_recent_trades = counted_fetch_recent_trades
    exchange.fetch_order_book = counted_fetch_order_book
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT"],
        reference_symbol="",
    )
    # Avoid wall-clock test flakiness from process-pool cold-start; production
    # uses the 1-second default, while this test asserts hit/miss behavior.
    scanner._klines_cache.ttl_seconds = 60.0
    await scanner.initialize({})

    scanner._rest_fallback_cooldown.cooldown_seconds = 60.0
    await scanner.scan_symbol("BTCUSDT")
    first_scan_fetches = fetch_klines_calls
    stages = {
        "scanner_kline_context",
        "scanner_rest_klines",
        "scanner_rest_trades",
        "scanner_rest_order_book",
        "scanner_funding_context",
        "scanner_open_interest_context",
    }
    snapshots = {stage: registry.snapshot_stage(stage, "BTCUSDT") for stage in stages}
    assert snapshots["scanner_kline_context"].latency_sample_count == 1
    assert snapshots["scanner_rest_klines"].latency_sample_count == 1
    assert snapshots["scanner_rest_trades"].latency_sample_count == 1
    assert snapshots["scanner_rest_order_book"].latency_sample_count == 1
    assert snapshots["scanner_funding_context"].latency_sample_count == 1
    assert snapshots["scanner_open_interest_context"].latency_sample_count == 1

    assert first_scan_fetches >= 1

    # The second scan reuses the entry-timeframe cache, then the REST fallback
    # cooldown deliberately short-circuits before funding/OI context retrieval.
    second_scan = await scanner.scan_symbol("BTCUSDT")
    assert second_scan is None
    assert fetch_klines_calls == first_scan_fetches
    assert fetch_rest_trades_calls == 1
    assert fetch_rest_book_calls == 1
    assert (
        registry.snapshot_stage("scanner_kline_context", "BTCUSDT").latency_sample_count
        == 2
    )
    funding = registry.recent_traces(limit=200, symbol="BTCUSDT")
    funding_statuses = [
        item.get("cache_status")
        for item in funding
        if item.get("stage") == "scanner_funding_context"
    ]
    kline_statuses = [
        item.get("cache_status")
        for item in funding
        if item.get("stage") == "scanner_kline_context"
    ]
    assert "miss" in funding_statuses
    assert "miss" in kline_statuses
    assert "hit" in kline_statuses

    await scanner.shutdown()


@pytest.mark.asyncio
async def test_iter_candidate_batches_records_timeout_and_queue_latency(event_bus):
    settings = TuningSettings()
    analysis = settings.analysis.model_copy(
        update={
            "candidate_pool_limit": 1,
            "max_candidate_analyses_per_cycle": 1,
            "candidate_batch_size": 1,
            "timeout_seconds": 0.01,
        }
    )
    tuning = settings.model_copy(update={"analysis": analysis})
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
        tuning=tuning,
    )
    await scanner.initialize({})

    async def rank_one(*_args, **_kwargs):
        return ["BTCUSDT"]

    async def slow_scan(*_args, **_kwargs):
        await asyncio.sleep(0.05)
        return None

    scanner._lightweight_rank_symbols = rank_one
    scanner.scan_symbol = slow_scan
    async for _batch in scanner.iter_candidate_batches():
        pass

    runtime = scanner._scan_runtime_snapshot()
    assert runtime["timeouts"] == 1
    assert runtime["timeout_by_stage"] == {"scanner_start": 1}
    assert runtime["completed_symbols"] == 0
    assert runtime["symbol_execution"]["count"] == 1
    assert runtime["semaphore_wait"]["count"] == 1
    assert runtime["batch_execution"]["count"] == 1
    assert runtime["stage_latency"]["scanner_start"]["count"] == 1
    await scanner.shutdown()


@pytest.mark.asyncio
async def test_iter_candidate_batches_records_completed_stage_latency(event_bus):
    from aitos.intelligence.scanner import _set_active_scan_stage

    settings = TuningSettings()
    analysis = settings.analysis.model_copy(
        update={
            "candidate_pool_limit": 1,
            "max_candidate_analyses_per_cycle": 1,
            "candidate_batch_size": 1,
            "timeout_seconds": 1.0,
        }
    )
    tuning = settings.model_copy(update={"analysis": analysis})
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
        tuning=tuning,
    )
    await scanner.initialize({})

    async def rank_one(*_args, **_kwargs):
        return ["BTCUSDT"]

    async def staged_scan(*_args, **_kwargs):
        _set_active_scan_stage("scanner_test_cpu_stage")
        await asyncio.sleep(0.002)
        _set_active_scan_stage("scanner_test_finalize_stage")
        await asyncio.sleep(0.001)
        return None

    scanner._lightweight_rank_symbols = rank_one
    scanner.scan_symbol = staged_scan
    async for _batch in scanner.iter_candidate_batches():
        pass

    stage_latency = scanner._scan_runtime_snapshot()["stage_latency"]
    assert stage_latency["scanner_test_cpu_stage"]["count"] == 1
    assert stage_latency["scanner_test_finalize_stage"]["count"] == 1
    await scanner.shutdown()


@pytest.mark.asyncio
async def test_financial_ml_consumer_waits_for_durable_work_before_return():
    import threading
    import time
    from types import SimpleNamespace

    from aitos.market_data.contracts import MarketSource

    scanner = object.__new__(OpportunityScanner)
    scanner._symbols = {"BTCUSDT"}
    scanner._symbol_set = {"BTCUSDT"}
    scanner._financial_ml_symbol_locks = {}
    scanner._financial_ml_events_processed = 0
    scanner._financial_ml_event_errors = 0
    processed = threading.Event()

    def slow_analytics(_work_item):
        time.sleep(0.1)
        processed.set()

    scanner._process_live_trade_analytics = slow_analytics
    event = SimpleNamespace(
        market_type="futures",
        source=MarketSource.WEBSOCKET,
        symbol="BTCUSDT",
        event_time=NOW,
        event_id="BTCUSDT:1",
        payload={
            "trade_id": 1,
            "price": 100.0,
            "quantity": 0.5,
            "side": "BUY",
            "is_buyer_maker": False,
        },
    )

    started = time.perf_counter()
    await scanner._handle_financial_ml_market_event(event)
    elapsed = time.perf_counter() - started

    assert elapsed >= 0.09
    assert processed.is_set()
    assert scanner._financial_ml_events_processed == 1
    assert scanner._financial_ml_event_errors == 0


@pytest.mark.asyncio
async def test_financial_ml_consumer_parallelizes_symbols_and_preserves_symbol_order():
    from aitos.market_data.contracts import MarketSource

    scanner = object.__new__(OpportunityScanner)
    scanner._symbols = {"BTCUSDT", "ETHUSDT"}
    scanner._symbol_set = {"BTCUSDT", "ETHUSDT"}
    scanner._financial_ml_symbol_locks = {}
    scanner._financial_ml_events_processed = 0
    scanner._financial_ml_event_errors = 0
    guard = threading.Lock()
    active = 0
    maximum_active = 0
    started = []

    def slow_analytics(work_item):
        nonlocal active, maximum_active
        symbol, research_event, _, _ = work_item
        with guard:
            active += 1
            maximum_active = max(maximum_active, active)
            started.append((symbol, research_event.event_id))
        time.sleep(0.05)
        with guard:
            active -= 1

    scanner._process_live_trade_analytics = slow_analytics

    def make_event(symbol, trade_id):
        return SimpleNamespace(
            market_type="futures",
            source=MarketSource.WEBSOCKET,
            symbol=symbol,
            event_time=NOW,
            event_id=f"{symbol}:{trade_id}",
            payload={
                "symbol": symbol,
                "trade_id": trade_id,
                "price": 100.0 + trade_id,
                "quantity": 0.5,
                "side": "BUY",
                "is_buyer_maker": False,
            },
        )

    await asyncio.gather(
        scanner._handle_financial_ml_market_event(make_event("BTCUSDT", 1)),
        scanner._handle_financial_ml_market_event(make_event("BTCUSDT", 2)),
        scanner._handle_financial_ml_market_event(make_event("ETHUSDT", 1)),
    )

    btc_order = [event_id for symbol, event_id in started if symbol == "BTCUSDT"]
    assert btc_order == ["BTCUSDT:1", "BTCUSDT:2"]
    assert maximum_active >= 2
    assert scanner._financial_ml_events_processed == 3
    assert scanner._financial_ml_event_errors == 0


@pytest.mark.asyncio
async def test_direct_live_trade_callback_does_not_run_research_persistence():
    from aitos.models.market import TradeTick

    scanner = OpportunityScanner(
        event_bus=None,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
        footprint_tick_sizes={"BTCUSDT": 0.01},
    )

    def forbidden_analytics(_work_item):
        raise AssertionError("research persistence must use the durable consumer")

    scanner._process_live_trade_analytics = forbidden_analytics
    trade = TradeTick(
        symbol="BTCUSDT",
        trade_id=1,
        price=100.0,
        quantity=0.5,
        side=MarketTradeSide.BUY,
        is_buyer_maker=False,
        timestamp=datetime.now(timezone.utc),
    )
    await scanner.accept_live_trade(trade)

    state = scanner._live_cache.snapshot("BTCUSDT")
    assert state is not None
    assert state.trades[-1] == trade


@pytest.mark.asyncio
async def test_scanner_fetches_independent_rest_fallbacks_concurrently(event_bus):
    class ConcurrentFallbackExchange(FakeScannerExchange):
        def __init__(self):
            super().__init__()
            self.active_fallbacks = 0
            self.max_active_fallbacks = 0

        async def _fallback_wait(self):
            self.active_fallbacks += 1
            self.max_active_fallbacks = max(
                self.max_active_fallbacks, self.active_fallbacks
            )
            try:
                await asyncio.sleep(0.05)
            finally:
                self.active_fallbacks -= 1

        async def fetch_recent_trades(self, symbol, limit=500):
            await self._fallback_wait()
            return []

        async def fetch_order_book(self, symbol, limit=50):
            await self._fallback_wait()
            return await super().fetch_order_book(symbol, limit)

    exchange = ConcurrentFallbackExchange()
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT"],
        reference_symbol="",
        footprint_tick_sizes={"BTCUSDT": 0.01},
    )
    await scanner.initialize({})
    await scanner.scan_symbol("BTCUSDT")

    assert exchange.max_active_fallbacks == 2
    await scanner.shutdown()


@pytest.mark.asyncio
async def test_feature_bundle_cache_reuses_stable_candles_across_live_state_changes(
    monkeypatch,
):
    from types import SimpleNamespace

    from aitos.intelligence import scanner as scanner_module

    scanner = OpportunityScanner(
        event_bus=None,
        exchange=None,
        symbols=[],
    )
    calls = []

    async def fake_run_scanner_cpu(function, *args):
        calls.append((function, args))
        candle_features = args[-1] if len(args) >= 13 else None
        if candle_features is None:
            candle_features = tuple(
                f"candle-{len(calls)}-{index}" for index in range(5)
            )
        return (
            candle_features[0],
            candle_features[1],
            candle_features[2],
            candle_features[3],
            f"flow-{len(calls)}",
            candle_features[4],
            f"amt-{len(calls)}",
            f"footprint-{len(calls)}",
        )

    monkeypatch.setattr(scanner_module, "run_scanner_cpu", fake_run_scanner_cpu)
    candle = SimpleNamespace(
        open_time=1,
        close_time=2,
        open=100.0,
        high=102.0,
        low=99.0,
        close=101.0,
        volume=10.0,
    )
    trade = SimpleNamespace(
        trade_id=1,
        timestamp=NOW,
        price=101.0,
        quantity=0.5,
        side=MarketTradeSide.BUY,
        is_buyer_maker=False,
    )
    book = SimpleNamespace(
        last_update_id=10,
        timestamp=NOW,
        bids=((100.0, 2.0),),
        asks=((101.0, 1.0),),
    )
    flow = SimpleNamespace(
        delta=0.5,
        cvd=0.5,
        buy_ratio=1.0,
        aggression=1.0,
        vwap=101.0,
        bias_score=10.0,
    )

    first = await scanner._compute_feature_bundle(
        "BTCUSDT", [candle], [trade], book, 0.01, flow, "websocket_live_state"
    )
    second = await scanner._compute_feature_bundle(
        "BTCUSDT", [candle], [trade], book, 0.01, flow, "websocket_live_state"
    )
    assert first[:4] == second[:4]
    assert first[5] == second[5]
    assert first[4] != second[4]
    assert len(calls) == 2

    changed_trade = SimpleNamespace(
        trade_id=2,
        timestamp=NOW,
        price=101.1,
        quantity=0.25,
        side=MarketTradeSide.BUY,
        is_buyer_maker=False,
    )
    await scanner._compute_feature_bundle(
        "BTCUSDT",
        [candle],
        [trade, changed_trade],
        book,
        0.01,
        flow,
        "websocket_live_state",
    )
    assert len(calls) == 3

    changed_book = SimpleNamespace(
        last_update_id=11,
        timestamp=NOW,
        bids=((100.0, 3.0),),
        asks=((101.0, 1.0),),
    )
    await scanner._compute_feature_bundle(
        "BTCUSDT",
        [candle],
        [trade, changed_trade],
        changed_book,
        0.01,
        flow,
        "websocket_live_state",
    )
    changed_candle = SimpleNamespace(
        open_time=1,
        close_time=2,
        open=100.0,
        high=102.0,
        low=99.0,
        close=101.2,
        volume=10.0,
    )
    await scanner._compute_feature_bundle(
        "BTCUSDT",
        [changed_candle],
        [trade, changed_trade],
        changed_book,
        0.01,
        flow,
        "websocket_live_state",
    )
    assert len(calls) == 5

    # AMT's previous session profile changes dynamic AMT output, but must not
    # invalidate the independently cached candle-derived indicators.
    from aitos.intelligence.amt.volume_profile import VolumeProfile

    scanner._last_amt_profile["BTCUSDT"] = VolumeProfile(
        bins=((100.0, 1.0),),
        poc=100.0,
        vah=100.0,
        val=100.0,
        high=100.0,
        low=100.0,
        total_volume=1.0,
        value_area_volume=1.0,
        value_area_pct=0.7,
    )
    await scanner._compute_feature_bundle(
        "BTCUSDT",
        [changed_candle],
        [trade, changed_trade],
        changed_book,
        0.01,
        flow,
        "websocket_live_state",
    )
    scanner._last_amt_profile["BTCUSDT"] = VolumeProfile(
        bins=((101.0, 2.0),),
        poc=101.0,
        vah=101.0,
        val=101.0,
        high=101.0,
        low=101.0,
        total_volume=2.0,
        value_area_volume=2.0,
        value_area_pct=0.7,
    )
    await scanner._compute_feature_bundle(
        "BTCUSDT",
        [changed_candle],
        [trade, changed_trade],
        changed_book,
        0.01,
        flow,
        "websocket_live_state",
    )
    assert len(calls) == 7

    # REST recovery data is never promoted into the live snapshot cache.
    await scanner._compute_feature_bundle(
        "BTCUSDT", [candle], [trade], book, 0.01, flow, "rest_fallback"
    )
    await scanner._compute_feature_bundle(
        "BTCUSDT", [candle], [trade], book, 0.01, flow, "rest_fallback"
    )
    assert len(calls) == 9
    assert scanner._scan_runtime_snapshot()["feature_bundle_cache"] == {
        "entries": 1,
        "hits": 5,
        "misses": 2,
        "scope": "stable_candle_features_only",
    }


@pytest.mark.asyncio
async def test_scanner_initializes_durable_financial_ml_consumer(event_bus):
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=FakeScannerExchange(),
        symbols=["BTCUSDT"],
        reference_symbol="",
        footprint_tick_sizes={"BTCUSDT": 0.01},
    )
    subscribe_kwargs = {}
    original_subscribe = scanner._financial_ml_bus.subscribe

    async def capture_subscribe(*args, **kwargs):
        subscribe_kwargs.update(kwargs)
        return await original_subscribe(*args, **kwargs)

    scanner._financial_ml_bus.subscribe = capture_subscribe
    await scanner.initialize({})

    subscription = scanner._financial_ml_subscription
    assert subscription is not None
    assert subscription.group == "scanner-financial-ml-v1"
    assert subscribe_kwargs["max_in_flight"] == FINANCIAL_ML_MAX_IN_FLIGHT
    assert (
        scanner.background_work_snapshot()["financial_ml_consumer"]["max_in_flight"]
        == FINANCIAL_ML_MAX_IN_FLIGHT
    )
    assert scanner.background_work_snapshot()["financial_ml_consumer"]["active"]

    await scanner.shutdown()
    assert scanner._financial_ml_subscription is None


def test_live_market_data_uses_exchange_source_age_not_receive_time():
    scanner = OpportunityScanner(
        event_bus=None,
        exchange=None,
        symbols=["BTCUSDT"],
        live_state_stale_seconds=1.0,
    )
    state = scanner._live_cache._cache("BTCUSDT")
    received_at = datetime.now(timezone.utc)
    stale_source_at = received_at - timedelta(seconds=5)
    trade = TradeTick(
        "BTCUSDT",
        1,
        100.0,
        1.0,
        MarketTradeSide.BUY,
        False,
        stale_source_at,
    )
    book = OrderBookSnapshot(
        "BTCUSDT",
        ((99.0, 2.0),),
        ((101.0, 2.0),),
        7,
        stale_source_at,
    )
    state.trades.append(trade)
    state.order_book = book
    state.last_trade_at = received_at
    state.last_book_at = received_at
    state.last_trade_source_at = stale_source_at
    state.last_book_source_at = stale_source_at

    trades, live_book, trade_fresh, book_fresh, flow = scanner._live_market_data(
        "BTCUSDT"
    )

    assert trades == []
    assert live_book is None
    assert not trade_fresh
    assert not book_fresh
    assert flow is None


@pytest.mark.asyncio
async def test_scan_uses_one_immutable_snapshot_even_if_live_cache_advances():
    scanner = OpportunityScanner(
        event_bus=None,
        exchange=None,
        symbols=["BTCUSDT"],
        live_state_stale_seconds=30.0,
    )
    now = datetime.now(timezone.utc)
    first = TradeTick("BTCUSDT", 1, 100.0, 1.0, MarketTradeSide.BUY, False, now)
    second = TradeTick("BTCUSDT", 2, 101.0, 1.0, MarketTradeSide.SELL, True, now)
    await scanner._live_cache.accept_live_trade(first)
    snapshot = scanner._live_cache.snapshot_immutable("BTCUSDT")
    await scanner._live_cache.accept_live_trade(second)

    trades, _, trade_fresh, _, _ = scanner._live_market_data("BTCUSDT", snapshot)

    assert trade_fresh
    assert trades == [first]
    assert snapshot is not None
    assert snapshot.version == 1
    assert scanner._live_cache.snapshot_immutable("BTCUSDT").version == 2


def test_scanner_reports_kline_to_live_source_time_skew():
    kline_close = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    snapshot = SimpleNamespace(
        last_trade_source_at=kline_close + timedelta(milliseconds=125),
        last_book_source_at=kline_close - timedelta(milliseconds=250),
    )

    alignment = _source_time_alignment(
        SimpleNamespace(close_time=kline_close), snapshot
    )

    assert alignment["kline_source_at"] == kline_close.isoformat()
    assert alignment["kline_trade_source_skew_ms"] == 125.0
    assert alignment["kline_book_source_skew_ms"] == 250.0
    assert alignment["alignment_status"] == "source_times_available"


def test_scanner_marks_missing_kline_source_time():
    alignment = _source_time_alignment(SimpleNamespace(), None)

    assert alignment == {
        "kline_source_at": None,
        "kline_trade_source_skew_ms": None,
        "kline_book_source_skew_ms": None,
        "alignment_status": "missing_kline_source_time",
    }


@pytest.mark.parametrize(
    ("structure", "flow", "bias", "event", "expected"),
    [
        ("bullish_bos", 6.5, None, None, TradeSide.LONG),
        ("bullish_bos", 6.499, None, None, None),
        ("bearish_bos", 3.5, None, None, TradeSide.SHORT),
        ("bearish_bos", 3.501, None, None, None),
        ("none", 6.5, "bearish", None, None),
        ("none", 6.5, "bullish", None, TradeSide.LONG),
        ("bullish_bos", 6.5, "bearish", "choch", TradeSide.LONG),
        ("bearish_bos", 3.5, "bullish", "choch", TradeSide.SHORT),
        ("bullish_bos", 6.499, "bearish", "choch", None),
    ],
)
def test_direction_gate_discrete_replay_matches_golden(
    structure, flow, bias, event, expected
):
    assert (
        determine_direction(
            structure,
            flow,
            structure_bias=bias,
            structure_event=event,
        )
        is expected
    )


def test_liquidity_depth_gate_exact_threshold_and_reason_replay():
    from aitos.intelligence.scanner import entry_liquidity_depth_rejection

    below_floor = entry_liquidity_depth_rejection(
        direction=TradeSide.LONG,
        liquidity_quality=4.999,
        depth_analysis={"ofi_available": False},
        min_liquidity_quality=5.0,
    )
    assert below_floor is not None
    assert below_floor[0] == "liquidity_quality_below_floor"

    exact_cancel_limit = entry_liquidity_depth_rejection(
        direction=TradeSide.LONG,
        liquidity_quality=5.0,
        depth_analysis={
            "ofi_available": True,
            "bid_inferred_cancel_pressure": 0.6,
            "ofi_confidence": 1.0,
            "freshness_ms": 100.0,
        },
        min_liquidity_quality=5.0,
        max_directional_cancel_pressure=0.6,
    )
    assert exact_cancel_limit is None

    above_cancel_limit = entry_liquidity_depth_rejection(
        direction=TradeSide.LONG,
        liquidity_quality=5.0,
        depth_analysis={
            "ofi_available": True,
            "bid_inferred_cancel_pressure": 0.600001,
            "ofi_confidence": 1.0,
            "freshness_ms": 100.0,
        },
        min_liquidity_quality=5.0,
        max_directional_cancel_pressure=0.6,
    )
    assert above_cancel_limit is not None
    assert above_cancel_limit[0] == "directional_cancel_pressure_too_high"


@pytest.mark.asyncio
async def test_scan_symbol_fetches_independent_context_in_parallel(event_bus):
    import asyncio
    import time

    exchange = FakeScannerExchange()
    original_klines = exchange.fetch_klines
    original_funding = exchange.fetch_funding_rate
    original_oi = exchange.fetch_open_interest

    async def delayed_klines(symbol, timeframe, limit=500):
        await asyncio.sleep(0.25)
        return await original_klines(symbol, timeframe, limit=limit)

    async def delayed_funding(symbol):
        await asyncio.sleep(0.25)
        return await original_funding(symbol)

    async def delayed_oi(symbol):
        await asyncio.sleep(0.25)
        return await original_oi(symbol)

    exchange.fetch_klines = delayed_klines
    exchange.fetch_funding_rate = delayed_funding
    exchange.fetch_open_interest = delayed_oi
    scanner = OpportunityScanner(
        event_bus=event_bus,
        exchange=exchange,
        symbols=["BTCUSDT"],
        reference_symbol="",
    )
    await scanner.initialize({})
    try:
        from aitos.forensics.data_flow_registry import get_data_flow_registry

        registry = get_data_flow_registry()
        registry.reset()
        started = time.perf_counter()
        await scanner.scan_symbol("BTCUSDT")
        elapsed = time.perf_counter() - started
        # Three 250ms context calls serialized would take >=750ms before MTF;
        # with parallel context and 6-way HTF fetch the whole scan stays <1s.
        assert elapsed < 1.0
        for stage in (
            "scanner_kline_context",
            "scanner_funding_context",
            "scanner_open_interest_context",
        ):
            assert (registry.snapshot_stage(stage).latency_p95_ms or 9999) < 400
    finally:
        await scanner.shutdown()


@pytest.mark.asyncio
async def test_timed_scanner_context_enforces_bounded_timeout():
    import asyncio

    from aitos.forensics.data_flow_registry import get_data_flow_registry
    from aitos.intelligence.async_ttl_cache import AsyncTTLCache
    from aitos.intelligence.scanner import _timed_scanner_context

    registry = get_data_flow_registry()
    registry.reset()
    cache: AsyncTTLCache[str, str] = AsyncTTLCache(ttl_seconds=10.0)

    async def hang():
        await asyncio.sleep(5)

    with pytest.raises(asyncio.TimeoutError):
        await _timed_scanner_context(
            "scanner_bounded_context_test",
            "BTCUSDT",
            cache,
            hang,
            timeout_seconds=0.05,
        )
    stage = registry.snapshot_stage("scanner_bounded_context_test")
    assert stage.error_count >= 1


@pytest.mark.asyncio
async def test_scanner_health_does_not_block_on_slow_diagnostic_queries(monkeypatch):
    import asyncio
    import time

    from aitos.core.contracts import ModuleStatus

    scanner = OpportunityScanner(
        event_bus=None,
        exchange=FakeScannerExchange(),
        symbols=[],
        reference_symbol="",
    )
    scanner._initialized = True
    release = asyncio.Event()

    def slow_snapshots():
        # Simulate a multi-second SQLite aggregation in the thread executor.
        time.sleep(3.0)
        return {"directional_funnel": {"events_retained": 1}}

    monkeypatch.setattr(scanner, "_expensive_health_snapshots", slow_snapshots)
    started = time.perf_counter()
    try:
        health = await asyncio.wait_for(scanner.health_check(), timeout=2.0)
        assert health.status == ModuleStatus.HEALTHY
        assert time.perf_counter() - started < 1.7
    finally:
        await scanner.shutdown()
