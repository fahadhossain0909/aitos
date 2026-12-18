import asyncio
import json
import pstats
import sys
from pathlib import Path

from aitos.forensics.runtime_callgraph import RuntimeCallGraph, run_profiled


def test_runtime_callgraph_records_dynamic_python_call_edges(tmp_path):
    output = tmp_path / "runtime-callgraph.json"
    previous_profile = sys.getprofile()
    previous_trace = sys.gettrace()

    with RuntimeCallGraph(output) as graph:
        assert graph._in_checkout(str(Path(__file__).resolve()))

    assert sys.getprofile() is previous_profile
    assert sys.gettrace() is previous_trace
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["mode"] == "runtime_call_edges"
    assert report["call_count"] >= 1
    assert report["unique_edge_count"] >= 1
    assert all(
        edge["caller_location"] and edge["callee_location"] for edge in report["edges"]
    )
    assert any(
        edge["callee"].endswith("RuntimeCallGraph._in_checkout")
        and edge["caller"].endswith(
            "test_runtime_callgraph_records_dynamic_python_call_edges"
        )
        for edge in report["edges"]
    )


def test_runtime_callgraph_bounds_unique_edges_and_counts_dropped_edges(tmp_path):
    output = tmp_path / "bounded-runtime-callgraph.json"

    with RuntimeCallGraph(output, max_edges=1) as graph:
        graph._in_checkout(str(Path(__file__).resolve()))
        graph._in_checkout(str(Path(__file__).resolve()))

    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["unique_edge_count"] <= 1
    assert report["dropped_edge_count"] >= 0


def test_run_profiled_writes_cpu_and_runtime_call_edge_artifacts(tmp_path):
    cpu_profile = tmp_path / "paper-runtime.prof"
    callgraph = tmp_path / "paper-runtime-callgraph.json"

    run_profiled(
        asyncio.sleep(0),
        cpu_profile_path=cpu_profile,
        callgraph_path=callgraph,
    )

    assert cpu_profile.is_file()
    assert pstats.Stats(str(cpu_profile)).total_calls > 0
    report = json.loads(callgraph.read_text(encoding="utf-8"))
    assert report["mode"] == "runtime_call_edges"
    assert report["unique_edge_count"] > 0
    assert report["capture_duration_seconds"] > 0


def test_run_profiled_writes_bounded_cpu_profile_window_and_keeps_callgraph(
    tmp_path, monkeypatch
):
    cpu_profile = tmp_path / "windowed-runtime.prof"
    callgraph = tmp_path / "windowed-runtime-callgraph.json"
    monkeypatch.setenv("AITOS_CPU_PROFILE_DELAY_SECONDS", "0.01")
    monkeypatch.setenv("AITOS_CPU_PROFILE_WINDOW_SECONDS", "0.03")

    async def invoke():
        async def leaf():
            await asyncio.sleep(0.001)

        for _ in range(20):
            await leaf()
        await asyncio.sleep(0.06)
        assert callgraph.is_file()

    run_profiled(
        invoke(),
        cpu_profile_path=cpu_profile,
        callgraph_path=callgraph,
    )

    assert cpu_profile.is_file()
    assert pstats.Stats(str(cpu_profile)).total_calls > 0
    metadata = json.loads(Path(f"{cpu_profile}.json").read_text(encoding="utf-8"))
    assert metadata["profile_duration_seconds"] > 0
    report = json.loads(callgraph.read_text(encoding="utf-8"))
    assert any(edge["callee"].endswith("leaf") for edge in report["edges"])


def test_runtime_callgraph_records_async_task_and_thread_identity(tmp_path):
    output = tmp_path / "async-runtime-callgraph.json"

    async def invoke():
        async def leaf():
            return "ok"

        task = asyncio.create_task(leaf(), name="p0-runtime-probe")
        assert await task == "ok"

    run_profiled(invoke(), callgraph_path=output)
    raw = output.read_text(encoding="utf-8")
    assert raw.endswith("\n")
    report = json.loads(raw)
    assert any(
        edge["asyncio_task"] == "p0-runtime-probe"
        and edge["thread_name"] == "MainThread"
        for edge in report["edges"]
    )


def test_runtime_callgraph_reports_live_queue_capacity_and_owner(tmp_path):
    output = tmp_path / "runtime-resources.json"

    class QueueOwner:
        def __init__(self):
            self.ingress = asyncio.Queue(maxsize=17)
            self.slots = asyncio.Semaphore(3)

    owner = None
    original_queue_init = asyncio.Queue.__init__
    original_semaphore_init = asyncio.Semaphore.__init__

    async def invoke():
        nonlocal owner
        owner = QueueOwner()
        await owner.ingress.put("event")
        assert owner.ingress.qsize() == 1

    run_profiled(invoke(), callgraph_path=output)
    assert owner is not None
    assert asyncio.Queue.__init__ is original_queue_init
    assert asyncio.Semaphore.__init__ is original_semaphore_init
    report = json.loads(output.read_text(encoding="utf-8"))
    queues = [
        item
        for item in report["runtime_resources"]
        if item["kind"] == "Queue" and item.get("capacity") == 17
    ]
    assert queues
    assert any(
        any(
            "QueueOwner.ingress" in owner_name
            for owner_name in item["owner_attributes"]
        )
        for item in queues
    )
    semaphores = [
        item
        for item in report["runtime_resources"]
        if item["kind"] == "Semaphore" and item.get("configured_capacity") == 3
    ]
    assert semaphores
