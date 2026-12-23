"""CPU-aware workload allocation from effective (not nominal) capacity.

One source of truth for how many worker slots each workload class may use.
Effective capacity already accounts for CPU affinity and cgroup quotas via
``resource_governor.detect_resources``; this module reserves capacity for the
event loop first, then hands the remainder to the scanner process pool and
optional background work.

These are upper bounds, never resource guarantees. Pressure-based reductions
remain the job of ``AdaptiveComputeRuntime``/``AdaptiveConcurrencyGate``.
"""

from __future__ import annotations

from dataclasses import dataclass
from math import floor, isfinite

from aitos.compute.resource_governor import ResourceSnapshot
from aitos.compute.work_scheduler import WorkloadClass

DEFAULT_SCANNER_WORKERS = 2
MAX_SCANNER_WORKERS = 4
DEFAULT_BACKGROUND_TASKS = 4
MAX_BACKGROUND_TASKS = 4


def _loop_reserved_cpus(effective_cpus: float) -> float:
    """Capacity kept for the event loop, websocket callbacks and risk paths.

    One full core when at least two are visible; on a single-vCPU box keep
    half so CPU-bound work can still make progress without owning the loop.
    """
    if effective_cpus >= 2.0:
        return 1.0
    return max(0.25, effective_cpus / 2.0)


@dataclass(frozen=True)
class CPUAllocation:
    logical_cpus: int
    effective_cpus: float
    quota_limited: bool
    loop_reserved_cpus: float
    scanner_workers: int
    background_workers: int

    def __post_init__(self) -> None:
        if (
            isinstance(self.logical_cpus, bool)
            or not isinstance(self.logical_cpus, int)
            or self.logical_cpus < 1
        ):
            raise ValueError("logical_cpus must be a positive integer")
        for value in (
            self.effective_cpus,
            self.loop_reserved_cpus,
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not isfinite(value)
                or value <= 0
            ):
                raise ValueError("CPU capacity values must be finite and positive")
        for value in (self.scanner_workers, self.background_workers):
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError("worker counts must be non-negative integers")

    @property
    def compute_cpus(self) -> float:
        return max(0.0, self.effective_cpus - self.loop_reserved_cpus)

    def worker_limit(self, workload: WorkloadClass) -> int:
        """Upper bound for one workload class.

        Interactive work (market routing, scanner decisions) owns the scanner
        budget; background and bulk work only get what is left over.
        """
        if workload is WorkloadClass.INTERACTIVE:
            return self.scanner_workers
        return self.background_workers

    def health_snapshot(self) -> dict[str, int | float | bool]:
        return {
            "logical_cpus": self.logical_cpus,
            "effective_cpus": round(self.effective_cpus, 3),
            "quota_limited": self.quota_limited,
            "loop_reserved_cpus": round(self.loop_reserved_cpus, 3),
            "compute_cpus": round(self.compute_cpus, 3),
            "scanner_workers": self.scanner_workers,
            "background_workers": self.background_workers,
        }


def allocate_cpu_capacity(
    resources: ResourceSnapshot,
    *,
    requested_scanner_workers: int = DEFAULT_SCANNER_WORKERS,
    max_scanner_workers: int = MAX_SCANNER_WORKERS,
    requested_background_tasks: int = DEFAULT_BACKGROUND_TASKS,
    max_background_tasks: int = MAX_BACKGROUND_TASKS,
) -> CPUAllocation:
    """Derive bounded worker counts from effective CPU capacity.

    ``effective_cpus`` may be fractional when a cgroup quota is active. The
    event loop is reserved first; the scanner gets at most the remaining whole
    cores (and at least one slot, since analysis is the scanner's only job),
    and background work receives what is left after that.
    """
    if not isinstance(resources, ResourceSnapshot):
        raise ValueError("resources must be a ResourceSnapshot")
    for value, upper in (
        (requested_scanner_workers, max_scanner_workers),
        (requested_background_tasks, max_background_tasks),
    ):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError("requested worker counts must be positive integers")
        if isinstance(upper, bool) or not isinstance(upper, int) or upper < 1:
            raise ValueError("maximum worker counts must be positive integers")
    if requested_scanner_workers > MAX_SCANNER_WORKERS and (
        max_scanner_workers > MAX_SCANNER_WORKERS
    ):
        raise ValueError(
            f"max_scanner_workers must not exceed {MAX_SCANNER_WORKERS}"
        )

    effective = float(resources.effective_cpus)
    loop_reserved = _loop_reserved_cpus(effective)
    usable = max(0.0, effective - loop_reserved)
    whole_usable = int(floor(usable))
    scanner_workers = min(
        requested_scanner_workers,
        max_scanner_workers,
        max(1, whole_usable),
    )
    background_workers = min(
        requested_background_tasks,
        max_background_tasks,
        max(0, whole_usable - scanner_workers),
    )
    return CPUAllocation(
        logical_cpus=resources.logical_cpus,
        effective_cpus=effective,
        quota_limited=resources.cpu_quota_limited,
        loop_reserved_cpus=loop_reserved,
        scanner_workers=scanner_workers,
        background_workers=background_workers,
    )
