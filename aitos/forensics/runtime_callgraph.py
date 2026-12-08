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
        self._previous_sys_profile: Any = None
        self._previous_thread_profile: Any = None
        self._patched_initializers: list[tuple[type, Any]] = []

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

    def _profile(self, frame: FrameType, event: str, arg: Any) -> None:
        previous = (
            self._previous_sys_profile
            if threading.get_ident() == threading.main_thread().ident
            else self._previous_thread_profile
        )
        if callable(previous) and previous is not self._profile:
            previous(frame, event, arg)
        if event != "call" or not self._in_checkout(frame.f_code.co_filename):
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
        resources: list[dict[str, Any]] = []
        for resource in gc.get_objects():
            if not isinstance(resource, resource_types):
                continue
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
            owners: set[str] = set()
            for reference in gc.get_referrers(resource):
                if not isinstance(reference, dict):
                    continue
                try:
                    owner_items = list(reference.items())
                except RuntimeError:
                    continue
                for owner_name, value in owner_items:
                    if value is not resource or owner_name.startswith("__"):
                        continue
                    for owner in gc.get_referrers(reference):
                        owner_type = type(owner)
                        if hasattr(owner, "__dict__") and owner.__dict__ is reference:
                            owners.add(
                                f"{owner_type.__module__}.{owner_type.__qualname__}.{owner_name}"
                            )
                            break
            record["owner_attributes"] = sorted(owners)
            resources.append(record)
            if len(resources) >= 1000:
                break
        return sorted(
            resources,
            key=lambda item: (item["kind"], item.get("owner_attributes", [])),
        )

    def __enter__(self) -> "RuntimeCallGraph":
        self._started = time.perf_counter()
        self._previous_sys_profile = sys.getprofile()
        self._previous_thread_profile = threading.getprofile()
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
        sys.setprofile(self._profile)
        threading.setprofile(self._profile)
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        sys.setprofile(self._previous_sys_profile)
        threading.setprofile(self._previous_thread_profile)
        for resource_type, original in reversed(self._patched_initializers):
            resource_type.__init__ = original
        report = {
            "schema_version": 1,
            "mode": "runtime_call_edges",
            "duration_seconds": round(time.perf_counter() - self._started, 6),
            "call_count": self._calls,
            "unique_edge_count": len(self._edges),
            "dropped_edge_count": self._dropped,
            "runtime_exception": (
                f"{exc_type.__name__}: {exc}" if exc_type is not None else None
            ),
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


def run_profiled(
    coroutine: Any,
    *,
    cpu_profile_path: str | Path | None = None,
    callgraph_path: str | Path | None = None,
) -> None:
    """Run one async runtime with opt-in event-loop CPU and call-edge profiles."""
    if not cpu_profile_path and not callgraph_path:
        asyncio.run(coroutine)
        return

    profiler = cProfile.Profile() if cpu_profile_path else None
    if profiler is not None:
        profiler.enable()
    context = RuntimeCallGraph(callgraph_path) if callgraph_path else nullcontext()
    try:
        with context:
            asyncio.run(coroutine)
    finally:
        if profiler is not None:
            profiler.disable()
            output = Path(cpu_profile_path)
            output.parent.mkdir(parents=True, exist_ok=True)
            profiler.dump_stats(str(output))
