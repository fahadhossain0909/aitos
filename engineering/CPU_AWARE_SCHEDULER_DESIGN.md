# CPU-Aware Scheduler Design

## Goal

Size every worker pool from *effective* CPU capacity - affinity and cgroup
quota - rather than the host's nominal CPU count, reserve capacity for the
event loop first, and never let background work starve latency-critical work.

## Existing primitives reused (no duplicate system)

- `aitos/compute/resource_governor.py`: `detect_resources()` already parses
  `sched_getaffinity`, cgroup v2 `cpu.max` and cgroup v1
  `cpu.cfs_quota_us`/`cpu.cfs_period_us`, plus memory limits.
- `aitos/compute/work_scheduler.py`: `WorkloadClass` (`INTERACTIVE`,
  `BACKGROUND`, `BULK`) and pressure-aware `admit_optional_work`.
- `aitos/compute/adaptive_runtime.py` + `pressure_controller.py`: hysteretic
  pressure state and `budget_for_optional_work()` scaling.
- `aitos/compute/concurrency.py`: `AdaptiveConcurrencyGate`, whose limit can
  shrink without cancelling in-flight work.

## New layer

`aitos/compute/cpu_allocation.py`:

- `allocate_cpu_capacity(resources, requested_scanner_workers=2,
  max_scanner_workers=4, requested_background_tasks=4,
  max_background_tasks=4) -> CPUAllocation`.
- The event loop is reserved first: one full core when `effective_cpus >= 2`,
  otherwise half of a core.
- `scanner_workers = min(requested, max, max(1, floor(effective - reserve)))`.
- `background_workers = min(requested, max,
  max(0, floor(effective - reserve) - scanner_workers))`.
- `worker_limit(WorkloadClass.INTERACTIVE) == scanner_workers`;
  `BACKGROUND`/`BULK` share `background_workers`.
- `health_snapshot()` is bounded and cheap.

`CPUThrottlingSnapshot` / `detect_cpu_throttling()` in `resource_governor.py`
read cgroup `cpu.stat` (`nr_periods`, `nr_throttled`, `throttled_usec`) so
"host busy" is distinguishable from "this container is capped".

## Wiring

| Consumer | Change |
| --- | --- |
| `scanner_cpu._scanner_cpu_worker_count()` | Uses `allocate_cpu_capacity(detect_resources(), requested_scanner_workers=$AITOS_SCANNER_CPU_WORKERS)`; the pool and its slot semaphore stay the same objects |
| `scanner_cpu.cpu_allocation_snapshot()` | Effective CPUs, quota flag, worker bounds, pool size, throttling - exported via scanner `/health` (`scan_runtime.cpu_allocation`) |
| `app.py` adaptive gates | Scanner gate initial limit = `min(lightweight_concurrency, allocation.scanner_workers)`; background gate = `min(max_background_tasks, allocation.background_workers)` |
| `EventBus.health_check` | Adds `redis_persistence` (AOF/RDB status) and `trimmed_unread_detected` |

Pressure-based reductions remain in `AdaptiveComputeRuntime`: the allocation
is a static upper bound; hysteresis lowers it under load.

## Behaviour by configuration

| Effective vCPU | Loop reserve | Scanner workers (requested 2) | Background |
| ---: | ---: | ---: | ---: |
| 1 | 0.5 | 1 | 0 |
| 2 | 1.0 | 1 | 0 |
| 4 | 1.0 | 2 | 1 |
| 6 | 1.0 | 2 | 3 |
| 8 | 1.0 | 2 | 4 |
| 12 | 1.0 | 2 | 4 |
| 16 | 1.0 | 2 | 4 |

A 2-vCPU quota on a 64-core host behaves like a 2-vCPU box. With
`AITOS_SCANNER_CPU_WORKERS=4`, 4 vCPU yields 3 scanner workers and 6 vCPU+ yields 4.

## Guarantees and limits

- Worker counts are bounded integers; the process pool never exceeds
  `max_scanner_workers` (4) and background never exceeds 4.
- The event loop always keeps capacity; scanner work is never sized to all
  cores.
- Sizing is resolved at import/startup. A cgroup change after startup does not
  resize existing pools (restart required) - documented, not hidden.
- The allocation does not change trading decisions, risk limits, or symbol
  selection; it only bounds execution resources.
- The default CPython thread executor remains shared by `asyncio.to_thread`
  callers and is not yet governed by this budget (see baseline report).
