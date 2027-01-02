# CPU Scaling Benchmarks (2026-12-23)

Harness: `benchmarks/cpu_scaling_benchmark.py` on image `aitos-audit:9fa17b1`,
repo mounted at `/app`, cgroup CPU limits applied with `docker run --cpus`.
Each row is 24 tasks, 3 repeats, after warming the process pool. The event-loop
probe samples scheduling lag every 5 ms during the workload.

Interpretation rules: a benchmark is evidence only within the configuration it
measured. The host has 6 physical CPUs, so 8/12/16-vCPU behaviour is covered by
unit tests (`tests/compute/test_cpu_allocation.py`), not by live runs.

## CPU-bound kernel (pure Python, deterministic)

`--modes kernel-inline kernel-pool`, `--cpus 6`:

| Pool workers | Inline tasks/s | Pool tasks/s | Pool p50 ms | Pool loop lag p95 / max |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 13.0 | 8.2 | 2,922 | 13.6 / 183.0 ms |
| 2 | 13.7 | 20.0 | 1,198 | 8.3 / 51.8 ms |
| 4 | 15.4 | 36.1 | 665 | 7.9 / 100.1 ms |

Pool throughput scales **2.4x** from 1 to 2 workers and **4.4x** from 1 to 4,
and p50 latency drops from 2.9 s to 0.67 s. Multi-process CPU distribution is
therefore measurably effective for CPU-bound work.

## Scanner feature bundle (representative, serialization-heavy)

`--modes inline pool`, 24 tasks:

| CPU limit | Requested workers | Effective CPUs | Inline p50 (tasks/s) | Pool p50 (tasks/s) | Pool loop lag p95 / max |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 1 | 2.0 | 69.9 ms (343) | 650 ms (37) | 22.2 / 201.5 ms |
| 4 | 2 | 4.0 | 87.8 ms (273) | 510 ms (47) | 30.9 / 144.3 ms |
| 6 | 2 | 6.0 | 108.5 ms (221) | 153 ms (157) | 3.1 / 4.4 ms |
| 6 | 4 | 6.0 | 133.8 ms (179) | 255 ms (94) | 22.3 / 69.4 ms |

This workload is dominated by pickling klines, trades and the returned feature
objects, so the pool is **slower in raw throughput** than inline execution.
Its value is that the event loop keeps running while Python computes: inline
execution runs the whole batch synchronously on the loop by construction.
Four workers on 6 CPUs did not beat two - more workers is not universally
better, which supports the conservative default allocation.

## Effective-capacity detection under cgroup limits

Observed in the runs above: `--cpus 2` on a 6-CPU host reports
`effective_cpus=2.0, quota_limited=true, scanner_workers=1`;
`--cpus 4` reports `4.0, true, 2`; the unlimited host reports `6.0, false, 2`.
Worker counts followed the quota, never the host's 6 CPUs.

## Not measured here

- 8/12/16-vCPU live scaling (host capacity); covered by deterministic unit
  tests of the allocator.
- Full scanner pipeline with real market replay; the feature-bundle workload
  is representative of worker serialization, not of every scanner stage.
- Power/thermal or CPU-governor effects.
