# AITOS Latency Stability Acceptance

## Why this exists

A short post-restart improvement is not proof that latency has been fixed. AITOS
has previously shown acceptable latency immediately after restart followed by
degradation as queues, background work, memory pressure, or persistence activity
accumulated. Every latency-related implementation must therefore be validated
over time, not only at startup.

## Mandatory validation sequence

1. Capture a baseline before changing the runtime.
2. Run a **5-minute smoke test** after the candidate starts. Verify health,
   startup readiness, container state, event loss, event-loop latency, and
   persistence/scanner metrics.
3. Only after smoke passes, run a **30-minute soak test** under representative
   paper-trading workload.
4. Compare the first and last five-minute windows of the soak. Investigate any
   sustained latency, queue, or memory growth.
5. If the soak fails, identify and fix the time-dependent cause, then repeat
   the complete 5-minute smoke plus 30-minute soak. Do not restart and report
   the initial low-latency interval as a pass.
6. Extend to one hour or longer if the 30-minute trend is still inconclusive or
   the suspected failure mode has a longer accumulation period.

The executable entry point is
`scripts/paper_run_clean_soak.sh`, which invokes
`scripts/latency_stability_acceptance.py`. The script is read-only: it does
not restart containers or mutate trading state.

## Required observations

- Event-loop lag: p50, p95, p99, max, and count above 100 ms. A multi-second
  maximum is a failure even when the median p95 remains healthy; p99 and max
  must be compared between the first and last five-minute windows.
- Redis consumer read/handler/ACK latency, publisher Redis execution latency,
  decoded-event cache hit ratio, decode/copy latency, and delivery failures.
- Redis server ops/sec, connected/blocked clients, XADD/XREADGROUP/EVAL command
  execution averages, recent slowlog durations, and AOF write/fsync health.
- Gateway publisher p95/max, queue-wait p95, drain and publisher-stage
  latency, slow-operation counts, publish errors, dropped events, and freshness
  drops, stale/rejected event counters, source age, publish age, degraded
  state, and the last degradation stage (including REST fallback).
- ClickHouse table-write p95/max, pending rows, failed rows, and errors; compare
  these with container CPU/memory and the gateway's client-side timings.
- Persistence queue depth/capacity, observed batch size, batch-fill wait,
  queue wait, batch-write p95/p99, durable-completion p95, per-table repository
  insert p95, durable-inbox registration/batch-freeze/claim/projection/completion
  p95 by stage, worker count, errors, and dropped events.
- PostgreSQL durable-inbox table/index sizes, projected versus pending/batched/
  dead-letter row counts, dead tuples, autovacuum progress, and cleanup totals.
  The inbox is a delivery/recovery journal, not the permanent market-history
  store. Only fully projected rows and their completed batch metadata may be
  pruned after the 24-hour replay-retention window; pending, batched, leased,
  failed, and dead-letter rows must never be removed by retention cleanup.
- Scanner symbol/batch p95, per-stage p95/p99 (feature bundle,
  directional/liquidity scoring, multi-timeframe analysis, terminal rejection
  persistence, and depth analysis), timeout counts, and effective worker
  allocation. The generic between-stage p99 is retained to expose uninstrumented
  synchronous work rather than hiding it.
- Container CPU, memory, restart count, health state, and OOM state.
- Host per-core CPU utilization to identify a saturated core hidden by average
  host utilization.
- AITOS container per-thread CPU deltas, including the busiest thread/process
  and its last observed CPU. Thread CPU percentages are measured from per-thread
  CPU-time deltas; the last observed CPU is a locator, not a per-core time
  distribution. This separates a saturated event-loop thread from idle scanner
  worker capacity.
- Expected REST polling for Open Interest and instrument metadata must not mark
  the auxiliary Gateway degraded; REST recovery for live trade/book channels
  remains visible as a fallback.
- Stream drops, persistence drops, handler failures, DLQ growth, and unread
  trimming.

## Initial acceptance guardrails

- Median event-loop p95 across the soak must remain below 100 ms.
- Median event-loop p99 must remain below the 1,500 ms guardrail; event-loop
  maximum lag and scanner-stage p99 maximum must remain below 5,000 ms. No
  scanner timeout may be added during the soak.
- No new dropped events, handler failures, DLQ events, unread-stream trimming,
  persistence errors, container restarts, or OOM kills.
- The median of the final five-minute window must not exceed the first
  five-minute window by more than 50% and the metric-specific absolute margin.
- Persistence queue depth must not show sustained growth.
- A container must not grow by more than 25% and 256 MiB between the first and
  last five-minute windows.
- Missing scanner-stage, durable-inbox-stage, CPU-execution, or container
  per-thread telemetry, and incomplete sample windows, are failed acceptance,
  not a pass. Any degraded Gateway state is also a failed acceptance. The first
  two smoke samples may omit the three persistence histograms that have not yet
  observed a completed batch; those metrics become mandatory thereafter.

These guardrails are operational gates, not a claim that every latency path has
the same target. Scanner and persistence latencies are tracked for regression
and trend until their own path-specific SLOs are established.

## CPU execution policy

Do not pin one function to one CPU or increase every worker pool blindly.
Determine effective CPU capacity from affinity and cgroup quota, reserve enough
capacity for the event loop and operating system, and use bounded process
workers only for CPU workloads whose compute time exceeds serialization and
scheduling overhead. The current scanner benchmark showed that small feature
snapshots were faster inline than in the spawned process pool; preserve that
threshold unless new profiling disproves it. Report actual inline/process-pool
execution counts, worker compute time, executor round-trip/overhead, and
per-stage scanner latency; configured pool size is capacity, not utilization.

## Refactoring policy

- Cache candle-derived scanner features by immutable candle signature and use
  a timeframe-aware completed-candle cache shared by main-timeframe and
  multi-timeframe analysis. Do not refetch unchanged completed candles on every
  scan; refresh at the next completed-candle boundary and preserve stale-data
  rejection semantics.
- Recompute trade/order-flow, book-dependent AMT, and footprint features from
  the current live snapshot; never reuse stale dynamic features.
- Never execute synchronous SQLite, decision-ledger, candidate-outcome, or
  rejection persistence on the event-loop thread. Offload durable writes and
  batch related decision records into one transaction without weakening the
  durability/ACK contract.
- Preload inline CPU-kernel dependencies during scanner startup so the first
  live scan does not pay cold-import latency. Keep small kernels inline when
  process serialization costs more than computation.
- Freeze detached nested order-book payloads once at canonical live-state
  ingestion. Cache immutable scanner snapshots by live-state version so an
  unchanged version is not recursively copied on every scan. Keep the internal
  trade/depth matcher records mutable until attribution is complete; freeze
  their detached history only when publishing a new immutable snapshot.
- Bulk-register each coalesced Redis delivery group in one PostgreSQL transaction.
  Keep the source entry pending until the durable inbox registration, ClickHouse
  projection, and fenced inbox completion all succeed.
- Freeze batch membership with set-based SQL rather than per-event UPDATE/INSERT
  round-trips. Scale persistence drainers conservatively so short bursts can be
  coalesced instead of being split into singleton database writes.
- Keep market-data event ordering and per-symbol state ownership intact.
- Optimize JSON decoding/encoding only with wire-compatibility tests.
- Keep latency percentile sorting and health telemetry bounded so monitoring
  does not become a hot-path bottleneck.
- Prune only fully projected PostgreSQL inbox/batch metadata in small bounded
  transactions after 24 hours. Keep ClickHouse as the historical projection;
  never use inbox cleanup to delete source events that have not been durably
  projected. Yield between cleanup batches so ACK-critical workers retain pool
  and event-loop priority.
- Compare replay outputs before and after any change to AMT, OFI, CVD,
  footprint, liquidity, structure, or risk calculations. Performance changes
  must not alter trading decisions.

## Reporting

A final report must include the image digest, code commit, test results,
smoke/soak sample counts, first-window and last-window metrics, per-core CPU,
queue and memory trends, failures, and rollback image digest. A 5-minute smoke
result alone must never be described as final latency acceptance.
