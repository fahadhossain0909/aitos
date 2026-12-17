"""Opt-in runtime call-edge tracing for latency acceptance runs.

Enable with AITOS_RUNTIME_CALLGRAPH_PATH=/path/report.json when launching a
paper or live runtime. Profiling is disabled by default because sys.setprofile
adds overhead to Python call dispatch.
"""

from __future__ import annotations

import asyncio
import cProfile
import gc
import json
import math
import os
import queue
import sys
import threading
import time
from collections import Counter
from contextlib import nullcontext
from pathlib import Path
from types import FrameType
from typing import Any


class RuntimeCallGraph:
    """Collect bounded Python call edges for code executing in this checkout."""

    def __init__(self, output_path: str | Path, *, max_edges: int = 200_000) -> None:
        self.output_path = Path(output_path)
        self.max_edges = max(1, int(max_edges))
        self.root = Path(__file__).resolve().parents[2]
        self._path_cache: dict[str, bool] = {}
        self._edges: Counter[tuple[str, str, int, str, str]] = Counter()
        self._calls = 0
        self._dropped = 0
        self._started = 0.0
        self._previous_sys_trace: Any = None
        self._previous_thread_trace: Any = None
        self._original_sys_trace: Any = None
        self._original_thread_trace: Any = None
        self._previous_frame_traces: dict[int, Any] = {}
        self._main_thread_id = threading.get_ident()
        self._patched_initializers: list[tuple[type, Any]] = []
        self._capture_started: float | None = None
        self._capture_finished: float | None = None
        self._active = False

    def start_capture(self) -> None:
        """Start collecting call edges, chaining any active CPU profiler."""
        if self._active:
            return
        self._previous_sys_trace = sys.gettrace()
        self._previous_thread_trace = threading.gettrace()
        self._previous_frame_traces.clear()
        sys.settrace(self._trace)
        threading.settrace(self._trace)
        self._active = True
        if self._capture_started is None:
            self._capture_started = time.perf_counter()

    def stop_capture(self) -> None:
        """Stop collecting call edges and restore the profile hooks we chained."""
        if not self._active:
            return
        self._capture_finished = time.perf_counter()
        sys.settrace(self._previous_sys_trace)
        threading.settrace(self._previous_thread_trace)
        self._previous_frame_traces.clear()
        self._active = False

    def chain_current_profile(self, *, include_current: bool) -> None:
        """Compatibility wrapper for callers that toggle the profile hook."""
        if include_current:
            self.start_capture()
        else:
            self.stop_capture()

    def _in_checkout(self, filename: str) -> bool:
        cached = self._path_cache.get(filename)
        if cached is not None:
            return cached
        try:
            Path(filename).resolve().relative_to(self.root)
            found = True
        except (OSError, ValueError):
            found = False
        self._path_cache[filename] = found
        return found

    @staticmethod
    def _qualified_name(frame: FrameType) -> str:
        module = str(frame.f_globals.get("__name__", "<unknown>"))
        function = getattr(frame.f_code, "co_qualname", frame.f_code.co_name)
        return f"{module}.{function}"

    def _frame_location(self, frame: FrameType | None) -> str:
        if frame is None:
            return "<external>"
        filename = frame.f_code.co_filename
        try:
            relative = str(Path(filename).resolve().relative_to(self.root))
        except (OSError, ValueError):
            relative = filename
        return f"{relative}:{frame.f_lineno}"

    def _record_call(self, frame: FrameType) -> None:
        if not self._in_checkout(frame.f_code.co_filename):
            return
        self._calls += 1
        caller_frame = frame.f_back
        caller = (
            self._qualified_name(caller_frame)
            if caller_frame is not None
            and self._in_checkout(caller_frame.f_code.co_filename)
            else "<external>"
        )
        callee = self._qualified_name(frame)
        caller_location = self._frame_location(caller_frame)
        callee_location = self._frame_location(frame)
        try:
            task = asyncio.current_task()
            task_name = task.get_name() if task is not None else "<no-async-task>"
        except RuntimeError:
            task_name = "<no-async-task>"
        thread_id = threading.get_ident()
        thread_name = threading.current_thread().name
        key = (
            caller,
            callee,
            caller_location,
            callee_location,
            thread_id,
            thread_name,
            task_name,
        )
        if key in self._edges or len(self._edges) < self.max_edges:
            self._edges[key] += 1
        else:
            self._dropped += 1

    def _trace(self, frame: FrameType, event: str, arg: Any):
        if not self._active:
            return None

        frame_id = id(frame)
        is_main_thread = threading.get_ident() == self._main_thread_id
        if event == "call" or frame_id not in self._previous_frame_traces:
            previous = (
                self._previous_sys_trace
                if is_main_thread
                else self._previous_thread_trace
            )
        else:
            previous = self._previous_frame_traces[frame_id]

        next_previous = None
        if callable(previous) and previous is not self._trace:
            try:
                next_previous = previous(frame, event, arg)
            except Exception:
                # A diagnostic tracer must not break the profiled application.
                next_previous = None

        if event == "call":
            self._record_call(frame)
            self._previous_frame_traces[frame_id] = next_previous
            # Preserve line events for an existing tracer such as coverage.py.
            frame.f_trace_lines = callable(next_previous)
        elif event == "return":
            self._previous_frame_traces.pop(frame_id, None)
        elif frame_id in self._previous_frame_traces:
            self._previous_frame_traces[frame_id] = next_previous
        return self._trace

    @staticmethod
    def _resource_snapshot() -> list[dict[str, Any]]:
        """Inspect live queue/synchronization objects at opt-in trace shutdown."""
        resource_types = (
            asyncio.Queue,
            asyncio.PriorityQueue,
            asyncio.LifoQueue,
            asyncio.Semaphore,
            asyncio.Lock,
            asyncio.Event,
            asyncio.Condition,
            queue.Queue,
            queue.PriorityQueue,
            queue.LifoQueue,
        )
        objects = gc.get_objects()
        live_resources = []
        for resource in objects:
            try:
                is_resource = isinstance(resource, resource_types)
            except Exception:
                # Optional dependency proxies may reject __class__ access.
                continue
            if is_resource:
                live_resources.append(resource)
                if len(live_resources) >= 1000:
                    break
        if not live_resources:
            return []

        # Build direct owner references in one pass. Calling gc.get_referrers()
        # once per queue/lock repeatedly scans the entire GC heap and made
        # diagnostic shutdown quadratic on large test/runtime heaps.
        resource_ids = {id(resource) for resource in live_resources}
        owners_by_resource: dict[int, set[str]] = {}
        for owner in objects:
            try:
                namespace = getattr(owner, "__dict__", None)
            except Exception:
                continue
            if not isinstance(namespace, dict):
                continue
            try:
                owner_items = tuple(namespace.items())
            except RuntimeError:
                continue
            owner_type = type(owner)
            owner_label = f"{owner_type.__module__}.{owner_type.__qualname__}"
            for owner_name, value in owner_items:
                if owner_name.startswith("__") or id(value) not in resource_ids:
                    continue
                owners_by_resource.setdefault(id(value), set()).add(
                    f"{owner_label}.{owner_name}"
                )

        resources: list[dict[str, Any]] = []
        for resource in live_resources:
            kind = type(resource).__name__
            record: dict[str, Any] = {"kind": kind}
            if isinstance(resource, (asyncio.Queue, queue.Queue)):
                record.update(
                    capacity=getattr(
                        resource,
                        "_aitos_runtime_capacity",
                        getattr(resource, "maxsize", None),
                    ),
                    size=resource.qsize(),
                )
            elif isinstance(resource, asyncio.Semaphore):
                record.update(
                    configured_capacity=getattr(
                        resource,
                        "_aitos_runtime_capacity",
                        getattr(resource, "_initial_value", None),
                    ),
                    available=getattr(resource, "_value", None),
                    waiters=len(getattr(resource, "_waiters", None) or ()),
                )
            else:
                record["waiters"] = len(getattr(resource, "_waiters", None) or ())
            record["owner_attributes"] = sorted(
                owners_by_resource.get(id(resource), ())
            )
            resources.append(record)
        return sorted(
            resources,
            key=lambda item: (item["kind"], item.get("owner_attributes", [])),
        )

    def __enter__(self) -> "RuntimeCallGraph":
        self._started = time.perf_counter()
        self._original_sys_trace = sys.gettrace()
        self._original_thread_trace = threading.gettrace()
        # Record constructor arguments without replacing queue/semaphore types.
        # The original initializer is restored on exit; runtime objects keep
        # the observed configured capacity for the final resource snapshot.
        for resource_type, capacity_arg in (
            (asyncio.Queue, "maxsize"),
            (queue.Queue, "maxsize"),
            (asyncio.Semaphore, "value"),
        ):
            original = resource_type.__init__

            def traced_init(
                instance: Any,
                *args: Any,
                _original=original,
                _capacity_arg=capacity_arg,
                **kwargs: Any,
            ) -> None:
                _original(instance, *args, **kwargs)
                if _capacity_arg == "maxsize":
                    capacity = kwargs.get("maxsize", args[0] if args else 0)
                else:
                    capacity = kwargs.get("value", args[0] if args else 1)
                instance._aitos_runtime_capacity = capacity

            resource_type.__init__ = traced_init
            self._patched_initializers.append((resource_type, original))
        self.start_capture()
        return self

    def write_snapshot(
        self, *, runtime_exception: str | None = None, snapshot: bool = False
    ) -> None:
        """Persist the currently collected edge set without stopping the runtime."""
        capture_duration = (
            max(
                0.0,
                (self._capture_finished or time.perf_counter()) - self._capture_started,
            )
            if self._capture_started is not None
            else 0.0
        )
        report = {
            "schema_version": 1,
            "mode": "runtime_call_edges",
            "snapshot": snapshot,
            "duration_seconds": round(time.perf_counter() - self._started, 6),
            "capture_duration_seconds": round(capture_duration, 6),
            "call_count": self._calls,
            "unique_edge_count": len(self._edges),
            "dropped_edge_count": self._dropped,
            "runtime_exception": runtime_exception,
            "runtime_resources": self._resource_snapshot(),
            "edges": [
                {
                    "caller": caller,
                    "callee": callee,
                    "caller_location": caller_location,
                    "callee_location": callee_location,
                    "thread_id": thread_id,
                    "thread_name": thread_name,
                    "asyncio_task": task_name,
                    "calls": count,
                }
                for (
                    caller,
                    callee,
                    caller_location,
                    callee_location,
                    thread_id,
                    thread_name,
                    task_name,
                ), count in sorted(
                    self._edges.items(),
                    key=lambda item: (-item[1], item[0]),
                )
            ],
        }
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self.output_path.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.stop_capture()
        sys.settrace(self._original_sys_trace)
        threading.settrace(self._original_thread_trace)
        for resource_type, original in reversed(self._patched_initializers):
            resource_type.__init__ = original
        self.write_snapshot(
            runtime_exception=(
                f"{exc_type.__name__}: {exc}" if exc_type is not None else None
            )
        )


def _cpu_profile_window_settings() -> tuple[float, float] | None:
    raw_window = os.getenv("AITOS_CPU_PROFILE_WINDOW_SECONDS", "").strip()
    if not raw_window:
        return None
    try:
        window_seconds = float(raw_window)
        delay_seconds = float(os.getenv("AITOS_CPU_PROFILE_DELAY_SECONDS", "0"))
    except ValueError:
        return None
    if (
        not math.isfinite(window_seconds)
        or not math.isfinite(delay_seconds)
        or window_seconds <= 0
        or delay_seconds < 0
    ):
        return None
    return delay_seconds, window_seconds


def run_profiled(
    coroutine: Any,
    *,
    cpu_profile_path: str | Path | None = None,
    callgraph_path: str | Path | None = None,
) -> None:
    """Run one async runtime with opt-in call edges and bounded CPU profiling."""
    if not cpu_profile_path and not callgraph_path:
        asyncio.run(coroutine)
        return

    profiler = cProfile.Profile() if cpu_profile_path else None
    graph = RuntimeCallGraph(callgraph_path) if callgraph_path else None
    context = graph if graph is not None else nullcontext()
    window = _cpu_profile_window_settings() if profiler is not None else None

    if profiler is None:
        with context:
            asyncio.run(coroutine)
        return

    if window is None:
        profiler.enable()
        try:
            with context:
                asyncio.run(coroutine)
        finally:
            profiler.disable()
            output = Path(cpu_profile_path)
            output.parent.mkdir(parents=True, exist_ok=True)
            profiler.dump_stats(str(output))
        return

    delay_seconds, window_seconds = window
    profile_state: dict[str, Any] = {
        "enabled": False,
        "started_at": None,
        "finished_at": None,
        "written": False,
    }

    def enable_profile() -> None:
        if profile_state["enabled"] or profile_state["written"]:
            return
        profiler.enable()
        profile_state["enabled"] = True
        profile_state["started_at"] = time.time()
        if graph is not None:
            graph.start_capture()

    def finish_profile() -> None:
        if profile_state["written"] or profile_state["started_at"] is None:
            return
        if profile_state["enabled"]:
            if graph is not None:
                graph.stop_capture()
            profiler.disable()
            profile_state["enabled"] = False
        profile_state["finished_at"] = time.time()
        output = Path(cpu_profile_path)
        try:
            output.parent.mkdir(parents=True, exist_ok=True)
            profiler.dump_stats(str(output))
            metadata = {
                "profile_started_at_epoch": profile_state["started_at"],
                "profile_finished_at_epoch": profile_state["finished_at"],
                "profile_duration_seconds": round(
                    profile_state["finished_at"] - profile_state["started_at"], 3
                ),
                "requested_window_seconds": window_seconds,
                "delay_seconds": delay_seconds,
            }
            Path(f"{output}.json").write_text(
                json.dumps(metadata, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            profile_state["written"] = True
            if graph is not None:
                graph.write_snapshot(snapshot=True)
        except OSError:
            # Profiling is observational; the acceptance gate reports missing files.
            return

    async def run_windowed() -> None:
        loop = asyncio.get_running_loop()
        if delay_seconds <= 0:
            enable_profile()
        else:
            loop.call_later(delay_seconds, enable_profile)
        loop.call_later(delay_seconds + window_seconds, finish_profile)
        await coroutine

    with context:
        if graph is not None:
            graph.stop_capture()
        try:
            asyncio.run(run_windowed())
        finally:
            finish_profile()
