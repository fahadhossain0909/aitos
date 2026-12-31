from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from aitos.intelligence.amt.engine import AMTEngine
from aitos.intelligence.footprint import FootprintEngine
from aitos.intelligence.footprint_signals import FootprintSignalEngine
from aitos.intelligence.scanner import _measure_event_loop_lag
from aitos.intelligence.scanner_cpu import (
    _SCANNER_CPU_WORKERS,
    compute_amt_footprint_features,
    compute_scanner_feature_bundle,
    compute_scanner_market_features,
    get_scanner_cpu_executor,
    run_scanner_cpu,
    shutdown_scanner_cpu_executor,
    warm_scanner_cpu_executor,
)
from aitos.models.market import Kline, TradeSide, TradeTick


def _busy_cpu_kernel(duration_seconds: float) -> float:
    import time

    deadline = time.perf_counter() + duration_seconds
    value = 0.0
    while time.perf_counter() < deadline:
        value += 1.0
    return value


def _trades() -> list[TradeTick]:
    start = datetime.now(timezone.utc) - timedelta(seconds=30)
    return [
        TradeTick(
            symbol="BTCUSDT",
            trade_id=index,
            price=90000.0 + (index % 5) * 0.1,
            quantity=0.01 + (index % 3) * 0.005,
            side=TradeSide.BUY if index % 2 else TradeSide.SELL,
            is_buyer_maker=index % 2 == 0,
            timestamp=start + timedelta(milliseconds=index * 100),
        )
        for index in range(30)
    ]


def _klines() -> list[Kline]:
    start = datetime.now(timezone.utc) - timedelta(minutes=40)
    result = []
    for index in range(40):
        close = 100.0 + index * 0.15 + (index % 4) * 0.03
        result.append(
            Kline(
                symbol="BTCUSDT",
                timeframe="1m",
                open_time=start + timedelta(minutes=index),
                close_time=start + timedelta(minutes=index + 1),
                open=close - 0.05,
                high=close + 0.2,
                low=close - 0.2,
                close=close,
                volume=10.0 + index,
                quote_volume=(10.0 + index) * close,
                trades_count=20 + index,
                taker_buy_volume=5.0 + index * 0.2,
                taker_buy_quote_volume=(5.0 + index * 0.2) * close,
            )
        )
    return result


def test_scanner_market_feature_bundle_matches_inline_calculation():
    from aitos.intelligence import indicators
    from aitos.intelligence.order_flow_engine import OrderFlowEngine

    klines, trades = _klines(), _trades()
    expected = (
        indicators.average_true_range(klines),
        indicators.atr_percentile(klines),
        indicators.classify_regime(klines),
        indicators.analyze_market_structure(klines),
        OrderFlowEngine(max_trades=500).ingest_many(trades),
        indicators.cvd_trend_score(klines),
    )

    assert compute_scanner_market_features(klines, trades, 500) == expected


def test_scanner_market_features_are_order_independent_for_replayed_trades():
    klines, trades = _klines(), _trades()
    expected = compute_scanner_market_features(klines, trades, 500)
    replayed = compute_scanner_market_features(
        klines, [trades[2], trades[0], trades[1], *trades[3:], trades[1]], 500
    )

    assert replayed == expected


@pytest.mark.asyncio
async def test_spawned_worker_matches_inline_scanner_market_features():
    args = (_klines(), _trades(), 500)
    expected = compute_scanner_market_features(*args)

    actual = await run_scanner_cpu(compute_scanner_market_features, *args)

    assert actual == expected


def test_isolated_feature_function_preserves_amt_and_footprint_outputs():
    trades = _trades()
    expected_amt = AMTEngine(0.1, value_area_pct=0.70, ib_minutes=60).analyze(
        trades, klines=[], book=None, previous_profile=None
    )
    footprint = FootprintEngine(0.1).build(trades)
    expected_signals = FootprintSignalEngine(
        imbalance_threshold=0.60, min_level_volume=0.0
    ).evaluate(footprint)

    actual = compute_amt_footprint_features(
        trades, [], None, None, 0.1, 0.70, 60, 0.60, 0.0
    )

    assert actual == (expected_amt, expected_signals)
    assert actual[0] is not None
    assert actual[1] is not None


def test_amt_replay_uses_explicit_capture_session_start():
    trades = _trades()
    session_start = trades[0].timestamp

    expected = AMTEngine(0.1, value_area_pct=0.70, ib_minutes=60).analyze(
        trades,
        klines=_klines(),
        book=None,
        previous_profile=None,
        session_start=session_start,
    )
    actual = compute_amt_footprint_features(
        trades,
        _klines(),
        None,
        None,
        0.1,
        0.70,
        60,
        0.60,
        0.0,
        session_start,
    )

    assert actual[0] == expected
    assert actual[0].ib_high == max(trade.price for trade in trades)
    assert actual[0].ib_low == min(trade.price for trade in trades)


def test_consolidated_bundle_propagates_capture_session_start_to_amt():
    klines, trades = _klines(), _trades()
    session_start = trades[0].timestamp
    result = compute_scanner_feature_bundle(
        klines,
        trades,
        500,
        None,
        None,
        0.1,
        0.70,
        60,
        0.60,
        0.0,
        None,
        session_start,
    )

    assert result[6].ib_high == max(trade.price for trade in trades)
    assert result[6].ib_low == min(trade.price for trade in trades)


@pytest.mark.asyncio
async def test_spawned_cpu_worker_matches_inline_feature_results():
    trades = _trades()
    args = (trades, [], None, None, 0.1, 0.70, 60, 0.60, 0.0)
    expected = compute_amt_footprint_features(*args)

    actual = await run_scanner_cpu(compute_amt_footprint_features, *args)

    assert actual == expected


def test_scanner_liquidity_bundle_matches_inline_calculation():
    from aitos.intelligence.liquidity import (
        absorption_proxy_score,
        adverse_flow_without_progress,
        depth_event_flow_analysis,
        depth_imbalance_score,
        liquidity_intelligence_score,
        liquidity_quality_score,
        liquidity_wall_score,
        sweep_potential_score,
    )
    from aitos.intelligence.scanner_cpu import compute_scanner_liquidity_bundle
    from aitos.models.market import OrderBookSnapshot

    trades = _trades()
    book = OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=tuple((90000.0 - i * 0.1, 1.0 + i * 0.1) for i in range(20)),
        asks=tuple((90000.1 + i * 0.1, 0.9 + i * 0.1) for i in range(20)),
        last_update_id=42,
        timestamp=datetime.now(timezone.utc),
    )
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    depth_events = [
        {
            "event_time_ms": now_ms - index * 10,
            "ofi_raw": 0.2 - index * 0.01,
            "ofi_scale": 2.0,
            "bid_add_qty": 0.1,
            "bid_reduce_qty": 0.2,
            "ask_add_qty": 0.3,
            "ask_reduce_qty": 0.1,
            "matched_trade_ids": [str(index)],
            "matched_execution_qty": 0.1,
            "matched_bid_execution_qty": 0.05,
            "matched_ask_execution_qty": 0.05,
            "bid_cancellation_proxy_qty": 0.1,
            "ask_cancellation_proxy_qty": 0.05,
            "replenishment_qty": 0.2,
            "bid_replenishment_qty": 0.1,
            "ask_replenishment_qty": 0.1,
            "addition_qty": 0.4,
        }
        for index in range(8)
    ]
    expected_depth = depth_event_flow_analysis(depth_events, now_ms=now_ms)
    expected = {
        "depth_analysis": expected_depth,
        "adverse_flow_without_progress": adverse_flow_without_progress(trades, "LONG"),
        "liquidity_quality": liquidity_quality_score(book),
        "depth_imbalance": depth_imbalance_score(book),
        "liquidity_wall": liquidity_wall_score(book),
        "sweep_potential": sweep_potential_score(book),
        "absorption": absorption_proxy_score(book, trades),
        "liquidity_score": liquidity_intelligence_score(book, trades),
    }

    assert (
        compute_scanner_liquidity_bundle(depth_events, book, trades, "LONG", now_ms)
        == expected
    )


@pytest.mark.asyncio
async def test_spawned_worker_matches_inline_scanner_liquidity_bundle():
    from aitos.intelligence.scanner_cpu import compute_scanner_liquidity_bundle
    from aitos.models.market import OrderBookSnapshot

    trades = _trades()
    book = OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=tuple((90000.0 - i * 0.1, 1.0 + i * 0.1) for i in range(20)),
        asks=tuple((90000.1 + i * 0.1, 0.9 + i * 0.1) for i in range(20)),
        last_update_id=43,
        timestamp=datetime.now(timezone.utc),
    )
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    depth_events = [
        {"event_time_ms": now_ms - i * 10, "ofi_raw": 0.1, "ofi_scale": 1.0}
        for i in range(8)
    ]
    args = (depth_events, book, trades, "SHORT", now_ms)

    expected = compute_scanner_liquidity_bundle(*args)
    actual = await run_scanner_cpu(compute_scanner_liquidity_bundle, *args)

    assert actual == expected


def test_scanner_cpu_executor_matches_bounded_scan_parallelism():
    assert get_scanner_cpu_executor()._max_workers == _SCANNER_CPU_WORKERS
    assert 1 <= _SCANNER_CPU_WORKERS <= 4


@pytest.mark.asyncio
async def test_event_loop_lag_probe_detects_synchronous_scan_stall():
    import asyncio
    import time

    release = asyncio.Event()

    async def blocking_scan():
        await release.wait()
        time.sleep(0.05)

    scan_task = asyncio.create_task(blocking_scan())
    lag_task = asyncio.create_task(_measure_event_loop_lag(scan_task))
    await asyncio.sleep(0)
    release.set()

    await scan_task
    await asyncio.sleep(0)
    lag_ms = await lag_task

    assert lag_ms >= 30.0


@pytest.mark.asyncio
async def test_cpu_executor_stage_timings_are_observable(monkeypatch):
    """Executor telemetry is retained when process offload is explicitly forced.

    Small deterministic feature kernels now run inline by default because
    production profiling measured p95 IPC overhead (~955ms) far above p95
    worker compute (~15.7ms). Forcing the process pool preserves the original
    executor observability contract for heavy/generic workloads.
    """
    from aitos.forensics.data_flow_registry import get_data_flow_registry
    from aitos.intelligence.scanner_cpu import scanner_cpu_execution_snapshot

    before = scanner_cpu_execution_snapshot()["counts"]
    registry = get_data_flow_registry()
    registry.reset()
    args = (_klines(), _trades(), 500)

    await run_scanner_cpu(compute_scanner_market_features, *args)
    inline = registry.snapshot_stage("scanner_cpu_inline_compute")
    assert inline.output_count >= 1
    assert inline.latency_sample_count >= 1
    assert inline.latency_p50_ms is not None
    assert registry.snapshot_stage("scanner_cpu_executor_roundtrip").output_count == 0
    inline_snapshot = scanner_cpu_execution_snapshot()
    assert (
        inline_snapshot["counts"]["inline_calls"] >= before.get("inline_calls", 0) + 1
    )
    assert inline_snapshot["timings"]["inline_compute_ms"]["count"] >= 1

    registry.reset()
    monkeypatch.setenv("AITOS_SCANNER_FORCE_PROCESS_POOL", "1")
    await run_scanner_cpu(compute_scanner_market_features, *args)

    slot_wait = registry.snapshot_stage("scanner_cpu_slot_wait")
    roundtrip = registry.snapshot_stage("scanner_cpu_executor_roundtrip")
    worker_compute = registry.snapshot_stage("scanner_cpu_worker_compute")
    executor_overhead = registry.snapshot_stage("scanner_cpu_executor_overhead")
    assert slot_wait.output_count >= 1
    assert slot_wait.latency_sample_count >= 1
    assert slot_wait.latency_p50_ms is not None
    assert roundtrip.output_count >= 1
    assert roundtrip.latency_sample_count >= 1
    assert roundtrip.latency_p50_ms is not None
    assert worker_compute.latency_sample_count >= 1
    assert executor_overhead.latency_sample_count >= 1
    process_snapshot = scanner_cpu_execution_snapshot()
    assert process_snapshot["counts"]["process_pool_completed"] >= (
        inline_snapshot["counts"].get("process_pool_completed", 0) + 1
    )
    assert process_snapshot["timings"]["executor_roundtrip_ms"]["count"] >= 1


def test_consolidated_scanner_bundle_matches_two_original_feature_functions():
    klines, trades = _klines(), _trades()
    order_book = None
    previous_profile = None
    core = compute_scanner_market_features(klines, trades, 500)
    amt = compute_amt_footprint_features(
        trades, klines, order_book, previous_profile, 0.1, 0.70, 60, 0.60, 0.0
    )

    actual = compute_scanner_feature_bundle(
        klines,
        trades,
        500,
        order_book,
        previous_profile,
        0.1,
        0.70,
        60,
        0.60,
        0.0,
    )

    assert actual == (*core, *amt)


def test_consolidated_scanner_bundle_skips_amt_when_inputs_are_unavailable():
    klines, trades = _klines(), _trades()
    core = compute_scanner_market_features(klines, trades, 500)

    no_tick_size = compute_scanner_feature_bundle(
        klines, trades, 500, None, None, None, 0.70, 60, 0.60, 0.0
    )
    no_trades = compute_scanner_feature_bundle(
        klines, [], 500, None, None, 0.1, 0.70, 60, 0.60, 0.0
    )

    assert no_tick_size == (*core, None, None)
    assert no_trades == (*compute_scanner_market_features(klines, [], 500), None, None)


@pytest.mark.asyncio
async def test_spawned_worker_matches_consolidated_scanner_feature_bundle():
    klines, trades = _klines(), _trades()
    args = (klines, trades, 500, None, None, 0.1, 0.70, 60, 0.60, 0.0)
    expected = compute_scanner_feature_bundle(*args)

    actual = await run_scanner_cpu(compute_scanner_feature_bundle, *args)

    assert actual == expected


def test_scanner_cpu_bundle_uses_precomputed_live_order_flow_features(monkeypatch):
    from aitos.intelligence.order_flow_engine import OrderFlowEngine

    klines, trades = _klines(), _trades()
    engine = OrderFlowEngine(max_trades=500)
    expected = engine.ingest_many(trades)

    def unexpected_replay(*_args, **_kwargs):
        raise AssertionError("live order-flow snapshot should avoid batch replay")

    monkeypatch.setattr(OrderFlowEngine, "ingest_many", unexpected_replay)
    bundle = compute_scanner_feature_bundle(
        klines,
        trades,
        500,
        None,
        None,
        None,
        0.70,
        60,
        0.60,
        0.0,
        expected,
    )

    assert bundle[4] == expected


@pytest.mark.asyncio
async def test_cpu_slot_pool_is_shared_within_event_loop():
    from aitos.intelligence.scanner_cpu import _cpu_slot_for_loop

    first = _cpu_slot_for_loop()
    second = _cpu_slot_for_loop()

    assert first is second
    assert first._value == _SCANNER_CPU_WORKERS


@pytest.mark.asyncio
async def test_cpu_offload_keeps_event_loop_responsive():
    import asyncio

    ticks = 0
    running = True

    async def heartbeat():
        nonlocal ticks
        while running:
            ticks += 1
            await asyncio.sleep(0.01)

    heartbeat_task = asyncio.create_task(heartbeat())
    try:
        result = await run_scanner_cpu(_busy_cpu_kernel, 0.15)
    finally:
        running = False
        await heartbeat_task

    assert result > 0
    assert ticks >= 5


@pytest.mark.asyncio
async def test_cpu_slot_is_released_when_executor_setup_fails(monkeypatch):
    import aitos.intelligence.scanner_cpu as scanner_cpu

    slot = scanner_cpu._cpu_slot_for_loop()
    available_before = slot._value

    def fail_executor_setup():
        raise RuntimeError("executor unavailable")

    monkeypatch.setattr(scanner_cpu, "get_scanner_cpu_executor", fail_executor_setup)

    with pytest.raises(RuntimeError, match="executor unavailable"):
        await scanner_cpu.run_scanner_cpu(_busy_cpu_kernel, 0.01)

    assert slot._value == available_before


@pytest.mark.asyncio
async def test_spawned_worker_writes_bounded_function_level_cpu_profile(
    tmp_path, monkeypatch
):
    import asyncio
    import pstats

    import aitos.intelligence.scanner_cpu as scanner_cpu

    await asyncio.to_thread(shutdown_scanner_cpu_executor)
    monkeypatch.setenv("AITOS_SCANNER_CPU_PROFILE_DIR", str(tmp_path))
    monkeypatch.setenv("AITOS_SCANNER_CPU_PROFILE_LIMIT", "1")
    try:
        await run_scanner_cpu(_busy_cpu_kernel, 0.02)
    finally:
        await asyncio.to_thread(scanner_cpu.shutdown_scanner_cpu_executor)

    profiles = list(tmp_path.glob("scanner-worker-*.pstats"))
    assert len(profiles) == 1
    stats = pstats.Stats(str(profiles[0]))
    assert any(function == "_busy_cpu_kernel" for _, _, function in stats.stats)


@pytest.mark.asyncio
async def test_warm_scanner_cpu_executor_starts_spawned_workers():
    import asyncio

    await asyncio.to_thread(shutdown_scanner_cpu_executor)
    try:
        worker_pids = await warm_scanner_cpu_executor()
        assert worker_pids
        assert all(isinstance(pid, int) and pid > 0 for pid in worker_pids)
    finally:
        await asyncio.to_thread(shutdown_scanner_cpu_executor)


def test_scanner_cpu_worker_budget_honors_staging_environment_override(monkeypatch):
    from aitos.compute.resource_governor import ResourceSnapshot
    from aitos.intelligence import scanner_cpu

    def resources(cpus):
        return ResourceSnapshot(cpus, float(cpus), 4096, 4096, 3000, False, False)

    monkeypatch.setattr(scanner_cpu, "detect_resources", lambda: resources(2))
    monkeypatch.setenv("AITOS_SCANNER_CPU_WORKERS", "1")
    assert scanner_cpu._scanner_cpu_worker_count() == 1

    # A 2-vCPU host reserves one CPU for the live Paper event loop.
    monkeypatch.setenv("AITOS_SCANNER_CPU_WORKERS", "4")
    assert scanner_cpu._scanner_cpu_worker_count() == 1

    monkeypatch.setattr(scanner_cpu, "detect_resources", lambda: resources(6))
    assert scanner_cpu._scanner_cpu_worker_count() == 4

    monkeypatch.setenv("AITOS_SCANNER_CPU_WORKERS", "0")
    with pytest.raises(ValueError, match="between 1 and 4"):
        scanner_cpu._scanner_cpu_worker_count()


def test_scanner_cpu_worker_budget_respects_cgroup_quota_not_host_cpu_count(
    monkeypatch,
):
    from aitos.compute.resource_governor import ResourceSnapshot
    from aitos.intelligence import scanner_cpu

    # 64 logical host CPUs, but the container is capped at 2 CPUs: the pool
    # must be sized from the quota, not the host.
    monkeypatch.setattr(
        scanner_cpu,
        "detect_resources",
        lambda: ResourceSnapshot(64, 2.0, 8192, 8192, 6000, True, False),
    )
    monkeypatch.setenv("AITOS_SCANNER_CPU_WORKERS", "4")
    assert scanner_cpu._scanner_cpu_worker_count() == 1

    snapshot = scanner_cpu.cpu_allocation_snapshot()
    assert snapshot["effective_cpus"] == 2.0
    assert snapshot["quota_limited"] is True
    assert snapshot["worker_pool_size"] == scanner_cpu._SCANNER_CPU_WORKERS
    assert "cpu_throttling" in snapshot


@pytest.mark.asyncio
async def test_scanner_feature_cache_matches_reference_bundle(monkeypatch):
    from aitos.intelligence import scanner as scanner_module
    from aitos.intelligence.scanner import OpportunityScanner

    async def inline_cpu(function, *args):
        return function(*args)

    monkeypatch.setattr(scanner_module, "run_scanner_cpu", inline_cpu)
    scanner = OpportunityScanner(
        event_bus=None,
        exchange=None,
        symbols=["BTCUSDT"],
        footprint_tick_sizes={"BTCUSDT": 0.1},
    )
    klines, trades = _klines(), _trades()
    max_trades = max(100, scanner._trade_lookback)
    expected = compute_scanner_feature_bundle(
        klines,
        trades,
        max_trades,
        None,
        None,
        0.1,
        scanner._amt_value_area_pct,
        scanner._amt_ib_minutes,
        scanner._footprint_signal_engine.imbalance_threshold,
        scanner._footprint_signal_engine.min_level_volume,
        None,
    )

    actual = await scanner._compute_feature_bundle(
        "BTCUSDT",
        klines,
        trades,
        None,
        0.1,
        None,
        "websocket_live_state",
    )
    cached = await scanner._compute_feature_bundle(
        "BTCUSDT",
        klines,
        trades,
        None,
        0.1,
        None,
        "websocket_live_state",
    )

    assert actual == expected
    assert cached == expected
    assert scanner._scan_runtime_snapshot()["feature_bundle_cache"]["hits"] == 1


def test_small_feature_kernels_run_inline_while_heavy_inputs_offload(monkeypatch):
    import aitos.intelligence.scanner_cpu as scanner_cpu

    monkeypatch.delenv("AITOS_SCANNER_FORCE_PROCESS_POOL", raising=False)
    args = (_klines(), _trades(), 500)
    assert scanner_cpu._should_run_inline(
        compute_scanner_feature_bundle, (*args, None, None, 0.1, 0.7, 60, 0.6, 0.0)
    )
    assert scanner_cpu._should_run_inline(
        scanner_cpu.compute_scanner_liquidity_bundle,
        ([], None, _trades(), "LONG", 1_700_000_000_000),
    )
    # Generic or deliberately heavy CPU kernels stay in the bounded worker pool.
    assert not scanner_cpu._should_run_inline(scanner_cpu._execute_timed, args)
    assert not scanner_cpu._should_run_inline(
        compute_scanner_feature_bundle,
        (*args, None, None, 0.1, 0.7, 60, 0.6, 0.0)
        + (list(range(scanner_cpu._INLINE_MAX_ITEMS)),),
    )
    monkeypatch.setenv("AITOS_SCANNER_FORCE_PROCESS_POOL", "1")
    assert not scanner_cpu._should_run_inline(compute_scanner_market_features, args)
