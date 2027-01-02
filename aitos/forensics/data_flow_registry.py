"""In-process stage metrics registry with percentile latency tracking.

Consolidates component-level counters into one place so /data-flow and
Prometheus exporters can answer: input vs output rate, queue age, and
where pressure builds (input_rate > output_rate with rising age).
"""

from __future__ import annotations

import heapq
import threading
import time
from collections import defaultdict, deque
from typing import Any

from aitos.forensics.data_flow_schema import (
    PIPELINE_ORDER,
    DataIssueClass,
    PipelineStage,
    StageSnapshot,
    make_trace_id,
)


def _stage_name(stage: str | PipelineStage) -> str:
    return stage.value if isinstance(stage, PipelineStage) else str(stage)


def _percentile(samples: list[float], pct: float) -> float | None:
    if not samples:
        return None
    ordered = sorted(samples)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    frac = rank - lo
    return ordered[lo] * (1.0 - frac) + ordered[hi] * frac


class _StageBucket:
    __slots__ = (
        "drop_count",
        "error_count",
        "input_count",
        "issues",
        "latencies_ms",
        "oldest_event_age_ms",
        "output_count",
        "queue_depth",
        "source_age_ms",
        "window_inputs",
        "window_outputs",
    )

    def __init__(self) -> None:
        self.input_count = 0
        self.output_count = 0
        self.error_count = 0
        self.drop_count = 0
        self.queue_depth = 0
        self.oldest_event_age_ms: float | None = None
        self.source_age_ms: float | None = None
        self.latencies_ms: deque[float] = deque(maxlen=2048)
        self.issues: dict[str, int] = defaultdict(int)
        self.window_inputs: deque[tuple[float, int]] = deque(maxlen=256)
        self.window_outputs: deque[tuple[float, int]] = deque(maxlen=256)


class DataFlowRegistry:
    """Process-wide registry keyed by (stage, symbol). symbol='' = aggregate."""

    def __init__(self, rate_window_seconds: float = 10.0) -> None:
        self._lock = threading.RLock()
        self._buckets: dict[tuple[str, str], _StageBucket] = {}
        # Queue aggregates are maintained incrementally. Re-scanning every
        # (stage, symbol) bucket for every market event made set_queue O(N) on
        # the websocket receive path.
        self._queue_depth_symbol_totals: dict[str, int] = defaultdict(int)
        self._queue_age_heaps: dict[str, list[tuple[float, int, str]]] = defaultdict(
            list
        )
        self._queue_age_versions: dict[tuple[str, str], int] = defaultdict(int)
        self._queue_age_values: dict[str, dict[str, float]] = defaultdict(dict)
        self._rate_window = float(rate_window_seconds)
        self._recent_traces: deque[dict[str, Any]] = deque(maxlen=200)

    def _bucket(self, stage: str | PipelineStage, symbol: str = "") -> _StageBucket:
        key = (_stage_name(stage), str(symbol or "").upper())
        if key not in self._buckets:
            self._buckets[key] = _StageBucket()
        return self._buckets[key]

    def record_input(
        self,
        stage: str | PipelineStage,
        *,
        symbol: str = "",
        n: int = 1,
        source_age_ms: float | None = None,
    ) -> None:
        now = time.monotonic()
        with self._lock:
            b = self._bucket(stage, symbol)
            b.input_count += n
            b.window_inputs.append((now, n))
            if source_age_ms is not None:
                b.source_age_ms = float(source_age_ms)
            if symbol:
                agg = self._bucket(stage, "")
                agg.input_count += n
                agg.window_inputs.append((now, n))

    def record_output(
        self,
        stage: str | PipelineStage,
        *,
        symbol: str = "",
        n: int = 1,
        latency_ms: float | None = None,
    ) -> None:
        now = time.monotonic()
        with self._lock:
            b = self._bucket(stage, symbol)
            b.output_count += n
            b.window_outputs.append((now, n))
            if latency_ms is not None:
                b.latencies_ms.append(float(latency_ms))
            if symbol:
                agg = self._bucket(stage, "")
                agg.output_count += n
                agg.window_outputs.append((now, n))
                if latency_ms is not None:
                    agg.latencies_ms.append(float(latency_ms))

    def record_error(
        self,
        stage: str | PipelineStage,
        *,
        symbol: str = "",
        issue: DataIssueClass | str = DataIssueClass.NONE,
        n: int = 1,
    ) -> None:
        issue_key = str(issue.value if isinstance(issue, DataIssueClass) else issue)
        with self._lock:
            b = self._bucket(stage, symbol)
            b.error_count += n
            b.issues[issue_key] += n
            if symbol:
                agg = self._bucket(stage, "")
                agg.error_count += n
                agg.issues[issue_key] += n

    def record_drop(
        self,
        stage: str | PipelineStage,
        *,
        symbol: str = "",
        issue: DataIssueClass | str = DataIssueClass.DROPPED_BACKPRESSURE,
        n: int = 1,
    ) -> None:
        issue_key = str(issue.value if isinstance(issue, DataIssueClass) else issue)
        with self._lock:
            b = self._bucket(stage, symbol)
            b.drop_count += n
            b.issues[issue_key] += n
            if symbol:
                agg = self._bucket(stage, "")
                agg.drop_count += n
                agg.issues[issue_key] += n

    def _refresh_aggregate_queue_age(self, stage_key: str) -> None:
        """Refresh the max queue age from a lazy-invalidated per-stage heap."""
        heap = self._queue_age_heaps[stage_key]
        while heap:
            negative_age, version, symbol = heap[0]
            key = (stage_key, symbol)
            bucket = self._buckets.get(key)
            if (
                bucket is None
                or self._queue_age_versions.get(key, 0) != version
                or bucket.oldest_event_age_ms is None
                or bucket.oldest_event_age_ms != -negative_age
            ):
                heapq.heappop(heap)
                continue
            break

        aggregate = self._bucket(stage_key, "")
        aggregate.oldest_event_age_ms = -heap[0][0] if heap else None

        # Lazy invalidation is O(1) per update. Periodically compact stale
        # entries so a busy symbol cannot grow the heap without bound.
        active_ages = self._queue_age_values[stage_key]
        if len(heap) > max(64, len(active_ages) * 4):
            compacted = [
                (-age, self._queue_age_versions[(stage_key, symbol)], symbol)
                for symbol, age in active_ages.items()
            ]
            heapq.heapify(compacted)
            self._queue_age_heaps[stage_key] = compacted
            aggregate.oldest_event_age_ms = -compacted[0][0] if compacted else None

    def set_queue(
        self,
        stage: str | PipelineStage,
        *,
        depth: int,
        oldest_event_age_ms: float | None = None,
        symbol: str = "",
    ) -> None:
        with self._lock:
            stage_key = _stage_name(stage)
            symbol_key = str(symbol or "").upper()
            b = self._bucket(stage_key, symbol_key)
            previous_depth = b.queue_depth
            b.queue_depth = max(0, int(depth))

            if oldest_event_age_ms is not None:
                age = max(0.0, float(oldest_event_age_ms))
                if symbol_key:
                    b.oldest_event_age_ms = age
                    self._queue_age_values[stage_key][symbol_key] = age
                    key = (stage_key, symbol_key)
                    version = self._queue_age_versions[key] + 1
                    self._queue_age_versions[key] = version
                    heapq.heappush(
                        self._queue_age_heaps[stage_key],
                        (-age, version, symbol_key),
                    )
                else:
                    b.oldest_event_age_ms = age
            elif b.queue_depth == 0:
                if symbol_key and b.oldest_event_age_ms is not None:
                    self._queue_age_values[stage_key].pop(symbol_key, None)
                    key = (stage_key, symbol_key)
                    self._queue_age_versions[key] += 1
                b.oldest_event_age_ms = None

            if symbol_key:
                self._queue_depth_symbol_totals[stage_key] = max(
                    0,
                    self._queue_depth_symbol_totals[stage_key]
                    + b.queue_depth
                    - previous_depth,
                )
                aggregate = self._bucket(stage_key, "")
                aggregate.queue_depth = self._queue_depth_symbol_totals[stage_key]
                self._refresh_aggregate_queue_age(stage_key)

    def note_trace(
        self,
        *,
        trace_id: str | None,
        stage: str | PipelineStage,
        symbol: str = "",
        latency_ms: float | None = None,
        extra: dict[str, Any] | None = None,
        event_id: str | None = None,
        parent_trace_id: str | None = None,
    ) -> None:
        if not trace_id:
            return
        now = time.time()
        sample = {
            "trace_id": trace_id,
            "event_id": event_id,
            "parent_trace_id": parent_trace_id,
            "stage": _stage_name(stage),
            "symbol": str(symbol or "").upper(),
            "latency_ms": latency_ms,
            "ts": now,
            "timestamp_ms": now * 1000.0,
        }
        if extra:
            sample.update(extra)
        with self._lock:
            self._recent_traces.append(sample)

    def cardinality_snapshot(self) -> dict[str, Any]:
        """Return bounded-cardinality registry gauges without exposing symbol labels."""
        with self._lock:
            symbol_keys = [(stage, symbol) for stage, symbol in self._buckets if symbol]
            aggregate_count = sum(1 for _, symbol in self._buckets if not symbol)
            stage_bucket_counts: dict[str, int] = defaultdict(int)
            for stage, _ in self._buckets:
                stage_bucket_counts[stage] += 1
            return {
                "bucket_count": len(self._buckets),
                "symbol_bucket_count": len(symbol_keys),
                "aggregate_bucket_count": aggregate_count,
                "symbol_count": len({symbol for _, symbol in symbol_keys}),
                "stage_bucket_counts": dict(stage_bucket_counts),
            }

    def symbols(self) -> list[str]:
        """Return symbols currently represented in the registry (aggregate excluded)."""
        with self._lock:
            return sorted({symbol for _, symbol in self._buckets if symbol})

    def trace_for_event(
        self,
        *,
        trace_id: str,
        event_id: str | None = None,
        parent_trace_id: str | None = None,
        stage: str | PipelineStage,
        symbol: str = "",
        latency_ms: float | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        """Record one stage in an event's causal timeline."""
        self.note_trace(
            trace_id=trace_id,
            stage=stage,
            symbol=symbol,
            latency_ms=latency_ms,
            event_id=event_id,
            parent_trace_id=parent_trace_id,
            extra=extra,
        )

    def _rate(self, window: deque[tuple[float, int]]) -> float:
        if not window:
            return 0.0
        now = time.monotonic()
        cutoff = now - self._rate_window
        total = 0
        for ts, n in window:
            if ts >= cutoff:
                total += n
        return total / self._rate_window if self._rate_window > 0 else 0.0

    def snapshot_stage(
        self, stage: str | PipelineStage, symbol: str = ""
    ) -> StageSnapshot:
        with self._lock:
            return self._snapshot_locked(_stage_name(stage), symbol)

    def pipeline_snapshot(self, symbol: str = "") -> list[StageSnapshot]:
        return [self.snapshot_stage(stage, symbol) for stage in PIPELINE_ORDER]

    def custom_stage_snapshots(
        self, *, exclude: set[str] | None = None, limit: int = 80
    ) -> list[StageSnapshot]:
        """Return bounded aggregate diagnostics for non-pipeline instrumented stages.

        Scanner sub-stages and CPU worker stages are recorded under their own
        names. Exposing them (bounded and read-only) makes timeout attribution
        and event-loop profiling observable without a debugger attach.
        """
        excluded = set(exclude or ())
        with self._lock:
            names = sorted(
                {
                    stage
                    for stage, sym in self._buckets
                    if not sym and stage not in excluded
                }
            )
            ranked = sorted(
                names,
                key=lambda name: (
                    len(self._buckets[(name, "")].latencies_ms),
                    self._buckets[(name, "")].input_count,
                ),
                reverse=True,
            )
            return [
                self._snapshot_locked(name, "")
                for name in ranked[: max(0, min(limit, len(ranked)))]
            ]

    def _snapshot_locked(self, stage: str, symbol: str) -> StageSnapshot:
        """Build a StageSnapshot while the registry lock is already held."""
        b = self._bucket(stage, symbol)
        samples = list(b.latencies_ms)
        in_rate = self._rate(b.window_inputs)
        out_rate = self._rate(b.window_outputs)
        pressure = in_rate > out_rate * 1.05 and (
            (b.oldest_event_age_ms or 0) > 50 or b.queue_depth > 0
        )
        return StageSnapshot(
            stage=_stage_name(stage),
            input_count=b.input_count,
            output_count=b.output_count,
            error_count=b.error_count,
            drop_count=b.drop_count,
            queue_depth=b.queue_depth,
            oldest_event_age_ms=b.oldest_event_age_ms,
            source_age_ms=b.source_age_ms,
            latency_p50_ms=_percentile(samples, 50),
            latency_p95_ms=_percentile(samples, 95),
            latency_p99_ms=_percentile(samples, 99),
            latency_max_ms=max(samples) if samples else None,
            latency_sample_count=len(samples),
            input_rate=round(in_rate, 3),
            output_rate=round(out_rate, 3),
            issues=dict(b.issues),
            pressure=pressure,
        )

    def recent_traces(
        self, limit: int = 50, symbol: str | None = None
    ) -> list[dict[str, Any]]:
        """Return recent trace events, optionally restricted to one symbol."""
        with self._lock:
            items = list(self._recent_traces)
        if symbol:
            symbol_n = str(symbol).strip().upper()
            items = [item for item in items if item.get("symbol") == symbol_n]
        return items[-max(0, limit) :]

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()
            self._recent_traces.clear()


_GLOBAL: DataFlowRegistry | None = None
_GLOBAL_LOCK = threading.Lock()


def get_data_flow_registry() -> DataFlowRegistry:
    global _GLOBAL
    with _GLOBAL_LOCK:
        if _GLOBAL is None:
            _GLOBAL = DataFlowRegistry()
        return _GLOBAL


__all__ = [
    "DataFlowRegistry",
    "get_data_flow_registry",
    "make_trace_id",
]
