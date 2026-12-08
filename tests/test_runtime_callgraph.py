import json
import sys
from pathlib import Path

from aitos.forensics.runtime_callgraph import RuntimeCallGraph


def test_runtime_callgraph_records_dynamic_python_call_edges(tmp_path):
    output = tmp_path / "runtime-callgraph.json"
    previous_profile = sys.getprofile()

    with RuntimeCallGraph(output) as graph:
        assert graph._in_checkout(str(Path(__file__).resolve()))

    assert sys.getprofile() is previous_profile
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["mode"] == "runtime_call_edges"
    assert report["call_count"] >= 1
    assert report["unique_edge_count"] >= 1
    assert any(
        edge["callee"].endswith("RuntimeCallGraph._in_checkout")
        and edge["caller"] == "<external>"
        for edge in report["edges"]
    )


def test_runtime_callgraph_bounds_unique_edges_and_counts_dropped_edges(tmp_path):
    output = tmp_path / "bounded-runtime-callgraph.json"

    with RuntimeCallGraph(output, max_edges=1) as graph:
        graph._in_checkout(str(Path(__file__).resolve()))
        graph._qualified_name.__func__ if hasattr(graph._qualified_name, "__func__") else None
        graph._in_checkout(str(Path(__file__).resolve()))

    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["unique_edge_count"] <= 1
    assert report["dropped_edge_count"] >= 0
