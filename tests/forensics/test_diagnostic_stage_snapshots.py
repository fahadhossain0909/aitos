"""Regression coverage for non-pipeline diagnostic stage observability."""

from __future__ import annotations

from aitos.forensics.data_flow_debugger import build_data_flow_report
from aitos.forensics.data_flow_registry import DataFlowRegistry
from aitos.forensics.data_flow_schema import PIPELINE_ORDER


def test_custom_stage_snapshots_expose_scanner_stage_latencies() -> None:
    registry = DataFlowRegistry()
    pipeline_names = {s.value for s in PIPELINE_ORDER}
    registry.record_input("scanner_cpu_feature_bundle", symbol="BTCUSDT")
    registry.record_output(
        "scanner_cpu_feature_bundle", symbol="BTCUSDT", latency_ms=42.5
    )
    registry.record_input("scanner_cpu_executor_roundtrip")
    registry.record_output("scanner_cpu_executor_roundtrip", latency_ms=88.0)
    registry.record_input(PIPELINE_ORDER[0].value)
    registry.record_output(PIPELINE_ORDER[0].value, latency_ms=1.0)

    report = build_data_flow_report(registry=registry)
    diagnostics = {item["stage"]: item for item in report["diagnostic_stages"]}
    assert "scanner_cpu_feature_bundle" in diagnostics
    assert "scanner_cpu_executor_roundtrip" in diagnostics
    assert diagnostics["scanner_cpu_executor_roundtrip"]["latency_ms"]["p95"] == 88.0
    assert all(
        item["stage"] not in pipeline_names for item in report["diagnostic_stages"]
    )
    assert len(report["stages"]) == len(PIPELINE_ORDER)


def test_custom_stage_snapshots_are_bounded() -> None:
    registry = DataFlowRegistry()
    for index in range(120):
        stage = f"diagnostic_stage_{index}"
        registry.record_input(stage)
        registry.record_output(stage, latency_ms=float(index))
    assert len(registry.custom_stage_snapshots(limit=10)) == 10
