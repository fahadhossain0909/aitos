"""Bounded process-isolated CPU work for scanner feature extraction.

Only deterministic, side-effect-free feature builders live here. Network I/O,
scanner state mutation, funnel writes and trade/risk decisions stay in the
parent event loop. A bounded spawned worker pool avoids GIL contention without
forking an already-running async process; one logical CPU is reserved for the
parent runtime whenever the host exposes more than one CPU.
"""

from __future__ import annotations

import asyncio
import atexit
import os
import threading
import time
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from typing import Any

from aitos.compute.cpu_allocation import (
    DEFAULT_SCANNER_WORKERS,
    MAX_SCANNER_WORKERS,
    allocate_cpu_capacity,
)
from aitos.compute.resource_governor import detect_cpu_throttling, detect_resources


def _requested_scanner_workers() -> int:
    raw = os.getenv("AITOS_SCANNER_CPU_WORKERS", str(DEFAULT_SCANNER_WORKERS))
    try:
        requested = int(raw)
    except ValueError as exc:
        raise ValueError("AITOS_SCANNER_CPU_WORKERS must be an integer") from exc
    if not 1 <= requested <= MAX_SCANNER_WORKERS:
        raise ValueError(
            f"AITOS_SCANNER_CPU_WORKERS must be between 1 and {MAX_SCANNER_WORKERS}"
        )
    return requested


def resolve_cpu_allocation():
    return allocate_cpu_capacity(
        detect_resources(), requested_scanner_workers=_requested_scanner_workers()
    )


def _scanner_cpu_worker_count() -> int:
    # Effective capacity (affinity + cgroup quota), not the host's nominal
    # CPU count: a 2-vCPU container on a 64-core host must not spawn a pool
    # sized for the host. One core is reserved for the event loop.
    return resolve_cpu_allocation().scanner_workers


_SCANNER_CPU_WORKERS = _scanner_cpu_worker_count()
_EXECUTOR: ProcessPoolExecutor | None = None
_WORKER_PROFILE_SEQUENCE = 0
_CPU_METRICS_LOCK = threading.Lock()
_CPU_EXECUTION_COUNTS: Counter[str] = Counter()
_CPU_TIMING_SAMPLES: dict[str, deque[float]] = {}


def _record_cpu_execution(kind: str, **timings_ms: float) -> None:
    with _CPU_METRICS_LOCK:
        _CPU_EXECUTION_COUNTS[kind] += 1
        for name, value in timings_ms.items():
            samples = _CPU_TIMING_SAMPLES.setdefault(name, deque(maxlen=512))
            samples.append(max(0.0, float(value)))


def _cpu_timing_summary(samples: deque[float]) -> dict[str, float | int | None]:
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
        index = min(len(ordered) - 1, int((len(ordered) - 1) * fraction + 0.5))
        return round(ordered[index], 3)

    return {
        "count": len(ordered),
        "p50_ms": percentile(0.50),
        "p95_ms": percentile(0.95),
        "p99_ms": percentile(0.99),
        "max_ms": round(ordered[-1], 3),
    }


def scanner_cpu_execution_snapshot() -> dict[str, Any]:
    """Report actual inline versus spawned-process execution, not pool capacity."""
    with _CPU_METRICS_LOCK:
        counts = dict(_CPU_EXECUTION_COUNTS)
        timings = {
            name: _cpu_timing_summary(samples)
            for name, samples in sorted(_CPU_TIMING_SAMPLES.items())
        }
    return {"counts": counts, "timings": timings}


def warm_scanner_cpu_modules() -> None:
    """Import inline CPU kernels before the first live scan.

    The adaptive dispatcher intentionally keeps small kernels inline because
    process serialization costs more than their normal compute time. Importing
    their dependencies lazily on the first scan, however, can block the event
    loop for hundreds of milliseconds. Move that one-time cost into scanner
    startup without spawning otherwise-idle worker processes.
    """
    from aitos.intelligence import indicators
    from aitos.intelligence.amt.engine import AMTEngine
    from aitos.intelligence.footprint import FootprintEngine
    from aitos.intelligence.footprint_signals import FootprintSignalEngine
    from aitos.intelligence.order_flow_engine import OrderFlowEngine

    # Keep explicit references so static analyzers and import-time side effects
    # both see the same modules used by the inline feature bundle.
    _ = (AMTEngine, FootprintEngine, FootprintSignalEngine, indicators, OrderFlowEngine)


def cpu_allocation_snapshot() -> dict[str, Any]:
    """Bounded, low-overhead CPU capacity/worker/throttling view for health."""
    allocation = resolve_cpu_allocation()
    throttling = detect_cpu_throttling()
    return {
        **allocation.health_snapshot(),
        "worker_pool_size": _SCANNER_CPU_WORKERS,
        "cpu_throttling": {
            "nr_periods": throttling.nr_periods,
            "nr_throttled": throttling.nr_throttled,
            "throttled_fraction": round(throttling.throttled_fraction, 4),
            "throttled_seconds": round(throttling.throttled_seconds, 3),
        },
    }


def _cpu_slot_for_loop() -> asyncio.Semaphore:
    """Return a bounded CPU slot pool scoped to the active event loop."""
    loop = asyncio.get_running_loop()
    slot = getattr(loop, "_aitos_scanner_cpu_slots", None)
    if slot is None:
        slot = asyncio.Semaphore(_SCANNER_CPU_WORKERS)
        setattr(loop, "_aitos_scanner_cpu_slots", slot)
    return slot


def compute_amt_footprint_features(
    trades: list[Any],
    klines: list[Any],
    order_book: Any,
    previous_profile: Any,
    tick_size: float,
    value_area_pct: float,
    ib_minutes: int,
    imbalance_threshold: float,
    min_level_volume: float,
    session_start: Any | None = None,
) -> tuple[Any, Any]:
    """Compute AMT and footprint features in an isolated CPU process."""

    from aitos.intelligence.amt.engine import AMTEngine
    from aitos.intelligence.footprint import FootprintEngine
    from aitos.intelligence.footprint_signals import FootprintSignalEngine

    amt_context = AMTEngine(
        tick_size, value_area_pct=value_area_pct, ib_minutes=ib_minutes
    ).analyze(
        trades,
        klines=klines,
        book=order_book,
        previous_profile=previous_profile,
        session_start=session_start,
    )
    footprint = FootprintEngine(tick_size).build(trades)
    signals = FootprintSignalEngine(
        imbalance_threshold=imbalance_threshold,
        min_level_volume=min_level_volume,
    ).evaluate(footprint)
    return amt_context, signals


def compute_scanner_candle_features(
    klines: list[Any],
) -> tuple[Any, Any, Any, Any, float]:
    """Compute features that change only when the candle snapshot changes."""
    from aitos.intelligence import indicators

    return (
        indicators.average_true_range(klines),
        indicators.atr_percentile(klines),
        indicators.classify_regime(klines),
        indicators.analyze_market_structure(klines),
        indicators.cvd_trend_score(klines),
    )


def compute_scanner_flow_features(
    trades: list[Any],
    max_trades: int,
    flow_features_override: Any | None = None,
) -> Any:
    """Compute the trade-dependent order-flow feature without candle work."""
    if flow_features_override is not None or not trades:
        return flow_features_override

    from aitos.intelligence.order_flow_engine import OrderFlowEngine

    return OrderFlowEngine(max_trades=max(100, int(max_trades))).replay(trades)


def compute_scanner_market_features(
    klines: list[Any],
    trades: list[Any],
    max_trades: int,
    flow_features_override: Any | None = None,
) -> tuple[Any, Any, Any, Any, Any, float]:
    """Compute the scanner's synchronous market-feature bundle off-loop.

    Candle-stable indicators and trade-dependent order flow are separate pure
    kernels. This lets the live scanner reuse unchanged candle features while
    recalculating the current order-flow state on every scan.
    """
    candle = compute_scanner_candle_features(klines)
    flow_features = compute_scanner_flow_features(
        trades, max_trades, flow_features_override
    )
    return (
        candle[0],
        candle[1],
        candle[2],
        candle[3],
        flow_features,
        candle[4],
    )


def compute_scanner_feature_bundle(
    klines: list[Any],
    trades: list[Any],
    max_trades: int,
    order_book: Any,
    previous_profile: Any,
    tick_size: float | None,
    value_area_pct: float,
    ib_minutes: int,
    imbalance_threshold: float,
    min_level_volume: float,
    flow_features_override: Any | None = None,
    session_start: Any | None = None,
    candle_features_override: tuple[Any, Any, Any, Any, float] | None = None,
) -> tuple[Any, Any, Any, Any, Any, float, Any, Any]:
    """Compute one coherent feature bundle with optional stable-candle reuse.

    The returned tuple keeps the existing eight-value contract. Only the
    candle-derived features may be reused; live order flow, AMT and footprint
    are recalculated from the current trade/book snapshot on every scan.
    """
    candle = (
        candle_features_override
        if candle_features_override is not None
        else compute_scanner_candle_features(klines)
    )
    if len(candle) != 5:
        raise ValueError("candle_features_override must contain five values")
    flow_features = compute_scanner_flow_features(
        trades, max_trades, flow_features_override
    )
    core = (
        candle[0],
        candle[1],
        candle[2],
        candle[3],
        flow_features,
        candle[4],
    )
    if tick_size is None or not trades:
        return (*core, None, None)
    amt_context, footprint_signals = compute_amt_footprint_features(
        trades,
        klines,
        order_book,
        previous_profile,
        tick_size,
        value_area_pct,
        ib_minutes,
        imbalance_threshold,
        min_level_volume,
        session_start,
    )
    return (*core, amt_context, footprint_signals)


def _next_worker_profile_path() -> str | None:
    """Return a bounded per-worker profile path when staging profiling is enabled."""
    global _WORKER_PROFILE_SEQUENCE
    profile_dir = os.getenv("AITOS_SCANNER_CPU_PROFILE_DIR", "").strip()
    if not profile_dir:
        return None
    try:
        profile_limit = max(0, int(os.getenv("AITOS_SCANNER_CPU_PROFILE_LIMIT", "3")))
    except ValueError:
        profile_limit = 3
    if profile_limit == 0 or _WORKER_PROFILE_SEQUENCE >= profile_limit:
        return None
    _WORKER_PROFILE_SEQUENCE += 1
    try:
        os.makedirs(profile_dir, exist_ok=True)
    except OSError:
        return None
    return os.path.join(
        profile_dir,
        f"scanner-worker-{os.getpid()}-{_WORKER_PROFILE_SEQUENCE:03d}.pstats",
    )


def _execute_timed(function, args):
    """Measure worker compute and optionally capture bounded function-level CPU profiles."""
    started = time.perf_counter()
    profile_path = _next_worker_profile_path()
    profiler = None
    if profile_path is not None:
        import cProfile

        profiler = cProfile.Profile()
        profiler.enable()
    try:
        result = function(*args)
    finally:
        if profiler is not None:
            profiler.disable()
            try:
                profiler.dump_stats(profile_path)
            except OSError:
                # Profiling is observational; a disk error must not fail trading work.
                pass
    return result, (time.perf_counter() - started) * 1000.0


def _warm_scanner_cpu_worker() -> int:
    """Import feature modules in the worker before market streams are activated."""
    from aitos.intelligence import indicators
    from aitos.intelligence.amt.engine import AMTEngine
    from aitos.intelligence.footprint import FootprintEngine
    from aitos.intelligence.footprint_signals import FootprintSignalEngine
    from aitos.intelligence.order_flow_engine import OrderFlowEngine

    # Keep references live through the import warmup and return the worker PID.
    _ = indicators, AMTEngine, FootprintEngine, FootprintSignalEngine, OrderFlowEngine
    return os.getpid()


async def warm_scanner_cpu_executor() -> list[int]:
    """Start the bounded spawned pool and import the scanner hot-path modules."""
    executor = get_scanner_cpu_executor()
    loop = asyncio.get_running_loop()
    warmups = [
        loop.run_in_executor(executor, _warm_scanner_cpu_worker)
        for _ in range(_SCANNER_CPU_WORKERS)
    ]
    return sorted(set(await asyncio.gather(*warmups)))


def get_scanner_cpu_executor() -> ProcessPoolExecutor:
    """Return the process-wide, bounded scanner CPU executor."""
    global _EXECUTOR
    if _EXECUTOR is None:
        _EXECUTOR = ProcessPoolExecutor(
            max_workers=_SCANNER_CPU_WORKERS,
            mp_context=get_context("spawn"),
        )
    return _EXECUTOR


async def run_scanner_cpu(function, *args):
    """Submit bounded CPU work and expose semaphore wait vs executor round-trip.

    Small, deterministic scanner feature kernels run inline when measured IPC
    exceeds their compute cost; heavier payloads and generic CPU kernels use
    the bounded spawned worker pool. Metrics are observational and must never
    affect results.
    """
    if _should_run_inline(function, args):
        started = time.perf_counter()
        try:
            result = function(*args)
        except Exception:
            _record_cpu_execution("inline_errors")
            raise
        inline_compute_ms = (time.perf_counter() - started) * 1000.0
        _record_cpu_execution("inline_calls", inline_compute_ms=inline_compute_ms)
        _record_cpu_timing("scanner_cpu_inline_compute", inline_compute_ms)
        return result

    slot = _cpu_slot_for_loop()
    slot_wait_started = time.perf_counter()
    await slot.acquire()
    slot_wait_ms = (time.perf_counter() - slot_wait_started) * 1000.0
    try:
        executor = get_scanner_cpu_executor()
        executor_started = time.perf_counter()
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(executor, _execute_timed, function, args)
    except BaseException:
        slot.release()
        raise

    release_on_completion = False
    try:
        result, worker_compute_ms = await asyncio.shield(future)
        roundtrip_ms = (time.perf_counter() - executor_started) * 1000.0
        _record_cpu_execution(
            "process_pool_completed",
            slot_wait_ms=slot_wait_ms,
            worker_compute_ms=worker_compute_ms,
            executor_roundtrip_ms=roundtrip_ms,
            executor_overhead_ms=max(0.0, roundtrip_ms - worker_compute_ms),
        )
        _record_cpu_timing("scanner_cpu_worker_compute", worker_compute_ms)
        _record_cpu_timing("scanner_cpu_executor_roundtrip", roundtrip_ms)
        _record_cpu_timing(
            "scanner_cpu_executor_overhead",
            max(0.0, roundtrip_ms - worker_compute_ms),
        )
        return result
    except asyncio.CancelledError:
        release_on_completion = True
        _record_cpu_execution("process_pool_cancelled")
        _record_cpu_timing("scanner_cpu_cancelled", None)

        def release_slot(done) -> None:
            try:
                done.exception()
            except asyncio.CancelledError:
                pass
            slot.release()

        future.add_done_callback(release_slot)
        raise
    except Exception:
        _record_cpu_execution("process_pool_errors")
        _record_cpu_timing(
            "scanner_cpu_executor_error",
            (time.perf_counter() - executor_started) * 1000.0,
            failed=True,
        )
        raise
    finally:
        _record_cpu_timing("scanner_cpu_slot_wait", slot_wait_ms)
        if not release_on_completion:
            slot.release()


def _record_cpu_timing(
    stage: str, latency_ms: float | None, *, failed: bool = False
) -> None:
    """Best-effort low-overhead timing hook; metrics cannot fail CPU work."""
    try:
        from aitos.forensics.data_flow_hooks import (
            record_error,
            record_input,
            record_output,
        )

        record_input(stage)
        if latency_ms is not None:
            record_output(stage, latency_ms=max(0.0, latency_ms))
        if failed:
            record_error(stage, issue="processing_error")
    except Exception:
        pass


def shutdown_scanner_cpu_executor() -> None:
    """Release the shared worker during normal process shutdown."""
    global _EXECUTOR
    executor, _EXECUTOR = _EXECUTOR, None
    if executor is not None:
        executor.shutdown(wait=True, cancel_futures=True)


atexit.register(shutdown_scanner_cpu_executor)


def compute_scanner_liquidity_bundle(
    depth_events: list[dict[str, Any]],
    order_book: Any,
    trades: list[Any],
    direction: str | None,
    now_ms: int,
) -> dict[str, Any]:
    """Compute deterministic depth, flow and liquidity scores off the event loop.

    Inputs are immutable snapshots captured by the scanner. The worker performs
    no I/O and returns plain values, preserving the existing scoring functions
    and their exact order/threshold semantics.
    """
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

    depth_analysis = depth_event_flow_analysis(depth_events, now_ms=now_ms)
    return {
        "depth_analysis": depth_analysis,
        "adverse_flow_without_progress": (
            adverse_flow_without_progress(trades, direction) if direction else False
        ),
        "liquidity_quality": liquidity_quality_score(order_book),
        "depth_imbalance": depth_imbalance_score(order_book),
        "liquidity_wall": liquidity_wall_score(order_book),
        "sweep_potential": sweep_potential_score(order_book),
        "absorption": absorption_proxy_score(order_book, trades),
        "liquidity_score": liquidity_intelligence_score(order_book, trades),
    }


# Measured production evidence (2026-12-30 staging paper): worker compute for
# the scanner feature bundle is p50 ~3.7ms / p95 ~15.7ms while process-pool
# serialization + scheduling (executor overhead) is p50 ~34ms / p95 ~955ms.
# Offloading these small, pure snapshots to a spawned process is net negative
# and starves the shared worker pool. Run bounded snapshots inline and keep
# the process pool for genuinely larger payloads or generic CPU kernels.
_INLINE_KERNELS = frozenset(
    {
        compute_scanner_market_features,
        compute_amt_footprint_features,
        compute_scanner_feature_bundle,
        compute_scanner_liquidity_bundle,
    }
)
_INLINE_MAX_ITEMS = 2000


def _inline_item_count(args: tuple[Any, ...]) -> int:
    """Estimate serialized input size without traversing nested feature objects."""
    count = 0
    for arg in args:
        if isinstance(arg, (list, tuple, set)):
            count += len(arg)
        elif hasattr(arg, "bids") and hasattr(arg, "asks"):
            count += len(getattr(arg, "bids", ())) + len(getattr(arg, "asks", ()))
    return count


def _should_run_inline(function: Any, args: tuple[Any, ...]) -> bool:
    if os.getenv("AITOS_SCANNER_FORCE_PROCESS_POOL", "") == "1":
        return False
    return function in _INLINE_KERNELS and _inline_item_count(args) <= _INLINE_MAX_ITEMS
