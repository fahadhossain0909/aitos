"""Adaptive compute capability and capacity planning primitives."""

from aitos.compute.adaptive_runtime import (
    AdaptiveComputeRuntime,
    create_adaptive_compute_runtime,
)
from aitos.compute.concurrency import AdaptiveConcurrencyGate, ConcurrencySnapshot
from aitos.compute.cpu_allocation import (
    CPUAllocation,
    allocate_cpu_capacity,
)
from aitos.compute.pressure_controller import (
    PressureDecision,
    PressurePolicy,
    ProcessPressureSample,
    ProcessPressureSampler,
    ResourcePressureController,
)
from aitos.compute.resource_governor import (
    CapacityPlan,
    CPUThrottlingSnapshot,
    PressureLevel,
    ResourceBudget,
    ResourceSnapshot,
    SymbolWorkload,
    build_resource_budget,
    classify_pressure,
    detect_cpu_throttling,
    detect_resources,
    plan_symbol_capacity,
)
from aitos.compute.telemetry_collector import (
    SymbolTelemetryCollector,
    TelemetryCollectorStats,
)
from aitos.compute.work_scheduler import (
    WorkloadAdmission,
    WorkloadClass,
    WorkloadRequest,
    admit_optional_work,
)
from aitos.compute.workload_estimator import (
    SymbolTelemetry,
    WorkloadCostModel,
    WorkloadEstimate,
    estimate_symbol_workload,
)

__all__ = [
    "AdaptiveComputeRuntime",
    "AdaptiveConcurrencyGate",
    "CapacityPlan",
    "ConcurrencySnapshot",
    "CPUAllocation",
    "CPUThrottlingSnapshot",
    "allocate_cpu_capacity",
    "PressureDecision",
    "PressureLevel",
    "PressurePolicy",
    "ProcessPressureSample",
    "ProcessPressureSampler",
    "ResourceBudget",
    "ResourcePressureController",
    "ResourceSnapshot",
    "SymbolTelemetry",
    "SymbolTelemetryCollector",
    "SymbolWorkload",
    "TelemetryCollectorStats",
    "WorkloadAdmission",
    "WorkloadClass",
    "WorkloadCostModel",
    "WorkloadEstimate",
    "WorkloadRequest",
    "admit_optional_work",
    "build_resource_budget",
    "classify_pressure",
    "create_adaptive_compute_runtime",
    "detect_cpu_throttling",
    "detect_resources",
    "estimate_symbol_workload",
    "plan_symbol_capacity",
]
