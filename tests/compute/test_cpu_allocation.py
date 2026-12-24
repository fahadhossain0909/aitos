import pytest

from aitos.compute.cpu_allocation import (
    CPUAllocation,
    allocate_cpu_capacity,
)
from aitos.compute.resource_governor import (
    CPUThrottlingSnapshot,
    ResourceSnapshot,
    detect_cpu_throttling,
)
from aitos.compute.work_scheduler import WorkloadClass


def _resources(cpus, *, logical=None, quota_limited=False):
    return ResourceSnapshot(
        logical_cpus=logical or max(1, int(cpus)),
        effective_cpus=float(cpus),
        memory_total_mb=8192,
        memory_limit_mb=8192,
        memory_available_mb=6000,
        cpu_quota_limited=quota_limited,
        memory_limit_limited=False,
    )


@pytest.mark.parametrize(
    ("cpus", "expected_scanner", "expected_background"),
    [
        (1.0, 1, 0),
        (2.0, 1, 0),
        (4.0, 2, 1),
        (6.0, 2, 3),
        (8.0, 2, 4),
        (12.0, 2, 4),
        (16.0, 2, 4),
    ],
)
def test_allocation_scales_across_supported_cpu_configurations(
    cpus, expected_scanner, expected_background
):
    allocation = allocate_cpu_capacity(_resources(cpus))
    assert allocation.scanner_workers == expected_scanner
    assert allocation.background_workers == expected_background
    # The event loop always keeps its reserve.
    assert allocation.compute_cpus == pytest.approx(
        max(0.0, cpus - allocation.loop_reserved_cpus)
    )
    assert allocation.scanner_workers + allocation.background_workers <= max(
        1, int(allocation.compute_cpus)
    )


def test_allocation_caps_scanner_by_effective_quota_not_host():
    # 64 host CPUs, 2-CPU quota: identical to a native 2-vCPU box.
    allocation = allocate_cpu_capacity(
        _resources(2.0, logical=64, quota_limited=True),
        requested_scanner_workers=4,
    )
    assert allocation.logical_cpus == 64
    assert allocation.effective_cpus == 2.0
    assert allocation.quota_limited is True
    assert allocation.scanner_workers == 1
    assert allocation.background_workers == 0


def test_allocation_honors_requested_workers_up_to_available_cores():
    assert (
        allocate_cpu_capacity(
            _resources(4.0), requested_scanner_workers=4
        ).scanner_workers
        == 3
    )
    assert (
        allocate_cpu_capacity(
            _resources(8.0), requested_scanner_workers=4
        ).scanner_workers
        == 4
    )


def test_allocation_never_returns_zero_scanner_slots_on_fractional_quota():
    allocation = allocate_cpu_capacity(_resources(1.5, logical=8, quota_limited=True))
    assert allocation.scanner_workers == 1
    assert allocation.background_workers == 0


def test_allocation_workload_limits_separate_interactive_from_background():
    allocation = allocate_cpu_capacity(_resources(6.0))
    assert allocation.worker_limit(WorkloadClass.INTERACTIVE) == 2
    assert allocation.worker_limit(WorkloadClass.BACKGROUND) == 3
    assert allocation.worker_limit(WorkloadClass.BULK) == 3
    snapshot = allocation.health_snapshot()
    assert snapshot["scanner_workers"] == 2
    assert snapshot["background_workers"] == 3
    assert snapshot["effective_cpus"] == 6.0


def test_allocation_rejects_invalid_requests():
    with pytest.raises(ValueError):
        allocate_cpu_capacity(_resources(4.0), requested_scanner_workers=0)
    with pytest.raises(ValueError):
        allocate_cpu_capacity(_resources(4.0), max_scanner_workers=0)
    with pytest.raises(ValueError):
        allocate_cpu_capacity("not-a-snapshot")


def test_cpu_allocation_contract_rejects_invalid_values():
    with pytest.raises(ValueError):
        CPUAllocation(0, 4.0, False, 1.0, 2, 1)
    with pytest.raises(ValueError):
        CPUAllocation(4, -1.0, False, 1.0, 2, 1)
    with pytest.raises(ValueError):
        CPUAllocation(4, 4.0, False, 1.0, -1, 1)


def test_detect_cpu_throttling_reads_cgroup_v2_counters(tmp_path):
    proc = tmp_path / "proc"
    cgroup = tmp_path / "cgroup"
    (proc / "self").mkdir(parents=True)
    (proc / "self" / "cgroup").write_text("0::/\n")
    cgroup.mkdir()
    (cgroup / "cpu.stat").write_text(
        "usage_usec 1000\nuser_usec 700\nsystem_usec 300\n"
        "nr_periods 200\nnr_throttled 50\nthrottled_usec 2500000\n"
    )
    snapshot = detect_cpu_throttling(proc_root=proc, cgroup_root=cgroup)
    assert snapshot == CPUThrottlingSnapshot(200, 50, 2_500_000)
    assert snapshot.throttled_fraction == pytest.approx(0.25)
    assert snapshot.throttled_seconds == pytest.approx(2.5)


def test_detect_cpu_throttling_degrades_to_zero_without_counters(tmp_path):
    proc = tmp_path / "proc"
    cgroup = tmp_path / "cgroup"
    (proc / "self").mkdir(parents=True)
    (proc / "self" / "cgroup").write_text("0::/\n")
    cgroup.mkdir()
    snapshot = detect_cpu_throttling(proc_root=proc, cgroup_root=cgroup)
    assert snapshot == CPUThrottlingSnapshot(0, 0, 0)
    assert snapshot.throttled_fraction == 0.0



def test_allocation_rejects_scanner_cap_above_hard_limit():
    with pytest.raises(ValueError, match="max_scanner_workers"):
        allocate_cpu_capacity(
            _resources(16.0),
            requested_scanner_workers=2,
            max_scanner_workers=8,
        )
