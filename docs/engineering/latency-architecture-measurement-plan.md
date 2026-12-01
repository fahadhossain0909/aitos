# AITOS Latency Architecture & Measurement Plan

**Status:** Draft engineering RFC  
**Base:** `fix/market-data-latency-remediation-2026-11`  
**Scope:** Paper/staging market-data path only. Live trading and VPS deployment are excluded.

## Executive decision

Do not solve latency by indiscriminately adding threads, processes, Redis consumers, or databases. Treat AITOS as a latency-sensitive event-processing system with a deliberately small hot path and bounded background work.

The target architecture is:

1. Decode and validate market events at ingress; enforce exchange sequence correctness and source freshness.
2. Update an authoritative in-process market-state owner per symbol/partition (single writer).
3. Maintain latency-critical features incrementally (trade delta/CVD, VWAP, OFI/book state, rolling volatility, candle aggregates).
4. Evaluate a lightweight candidate/decision path against cached, timestamped context.
5. Dispatch durable history, research, graph/LLM, model fitting and analytics through bounded background queues.
6. Keep Redis as cross-service transport/recovery, PostgreSQL as OMS/financial authority, ClickHouse as historical/analytical store. No ClickHouse commit wait belongs in the signal decision path.

## Evidence and limitations

The staging audit from workflow run `46270085848` is evidence for the pre-remediation runtime, not the current PR head. The paper container was running an older image than the learning container. It must not be used as proof of the new branch's performance.

The report showed severe tail latency/contention (Redis publish/execute p95 around 330 ms, event-loop maximum scheduling lag above 4 s), growing consumer pending/lag, ClickHouse analytics write tails, and scanner diagnostics with no usable live depth and REST fallback. The report's audit/health PASS only means health gates passed; it is not a latency/freshness PASS.

PR #265's newer implementation has CI evidence and changes for transport routing, stale/future timestamp validation, bounded persistence, concurrency, and acceptance checks. It has not yet been deployed and verified on the staging VPS. Re-run exact-head deployment and soak before comparing.

## Architectural rules

### Hot path

- No database round trips.
- No per-scan REST calls for slow-changing context (funding/open interest); use TTL/versioned cache with asynchronous refresh.
- No full-window recomputation when incremental state is available.
- No unbounded queues, task creation, or unconstrained consumer concurrency.
- Preserve ordering for order-book deltas and per-symbol state mutations.
- Sequence gap, invalid book, stale source, or unknown state is fail-closed for depth-dependent features.
- Critical decision path has explicit priority/reserved resource budget.

### Background path

- Historical persistence, HMIE, graph retrieval, attribution, heavy statistical fitting, ML/RL training and LLM analysis.
- Queues are bounded and observable: enqueue delay, oldest age, depth, input/output rates, drops/retries, durable completion latency.
- Event-type-specific policy: coalesce replaceable snapshots/tickers where semantics permit; never silently drop/reorder sequenced depth deltas or durable financial events.
- Backpressure is explicit. On overload, degrade/skip optional analysis first, not data correctness or risk checks.

### Concurrency

- Prefer async I/O for network waits.
- Use single-writer ownership for mutable per-symbol order-book/market state.
- Use process pools only for measured CPU-bound kernels where IPC/serialization cost is justified; consolidate tasks that share the same input.
- Establish a process-wide concurrency budget with priority classes. Per-consumer semaphores alone do not bound aggregate work.
- Benchmark worker count; do not scale it based on intuition.

## Phase 1 — Instrument before optimizing

Use a stable event/trace identity and monotonic clocks for durations. Epoch timestamps are retained for source-age and exchange-clock comparisons only.

Measure the following boundaries with counters and bounded rolling distributions (p50/p95/p99/p99.9/max, sample count):

| Stage | Required measurement |
|---|---|
| Exchange/source | source timestamp, clock-skew estimate, source age |
| WS transport | frame receive, ping RTT, reconnect/uptime, queue drops |
| Decode/normalize | duration, error count |
| Gateway queue | enqueue→dequeue wait, depth, oldest age, drops |
| Publish | batch size, Redis execution time, timeout/retry |
| Consumer | delivery→handler start, handler duration, in-flight count, pending/lag |
| Live state | state update duration, sequence gaps/resync, valid-book age |
| Feature | feature bundle duration, incremental/full recompute marker |
| Scanner | REST/cache wait, CPU-pool queue wait, CPU compute time, decision duration, timeout |
| Persistence | queue wait, batch fill/window, table write, durable ACK, retry/DLQ |
| System | event-loop lag, process/container CPU, memory, throttling, Redis blocked clients |

Telemetry must be low overhead, bounded in memory, sampled where per-event trace retention is too expensive, and must never throw into trading code. Avoid high-cardinality metric labels (trace ID, event ID, full symbol set); IDs belong in sampled diagnostic traces/logs, not metric labels.

## Phase 2 — Ingestion/state path

- Validate public-vs-market WebSocket routes and testnet/mainnet isolation.
- Bootstrap order books from snapshot + sequenced deltas; test gap/recovery.
- Move hot market-state updates to direct in-process dispatch where safe, while retaining Redis for service boundaries and recovery.
- Profile Redis publish/consumer costs before deciding which internal hops can be bypassed.
- Track live depth coverage and source-age distribution per active candidate, not merely socket connected status.

## Phase 3 — Incremental quantitative features

Implement or validate incremental state for CVD/delta, VWAP, OFI, footprint buckets, rolling volatility, candle aggregates and liquidity/sweep signals. Recompute from history only on initialization, recovery, bounded refresh, or a model's required interval.

Cache HTF features and slow context (funding/OI) with source timestamps, TTL, version and stale policy. A stale context must be marked explicitly; it must not trigger synchronous REST fan-out.

## Phase 4 — CPU scheduling

Profile with deterministic replay. Compare:
- current CPU feature executor path;
- one consolidated executor call per symbol/bundle;
- incremental/native in-process kernels for suitable operations.

Report IPC/serialization, executor queue wait, compute duration, total latency, CPU use and throughput. Keep worker count bounded and preserve cancellation/shutdown semantics.

## Phase 5 — Persistence

Benchmark client-side bulk inserts against ClickHouse async insert per table, with durable ACK semantics unchanged. Separate replaceable snapshot persistence from append-only event persistence. Preserve idempotency, retries, DLQ, shutdown flush, and replayability. Do not tune writer count until measured queue wait and write latency show whether bottleneck is client, server, network, or CPU.

## Acceptance and test protocol

### CI/replay gates

- Correctness: event ordering, sequence gap detection, no silent loss of durable events, idempotency, fail-closed freshness.
- Deterministic replay: same input and configuration yields same feature/decision outputs.
- Performance regression checks: stage-level p95/p99/max and queue-growth bounds, comparing baseline and candidate on the same runner.
- CPU-bound work must not block the event loop beyond a declared threshold.
- Bounded queues must stay bounded; overload behavior is asserted, not just throughput.

### Staging gates (after exact-head deployment)

Use the same VPS, service limits, symbol universe, subscriptions and test window. Record immutable image digests and config hash. Run a short smoke/diagnostic first, then the planned soak.

Report separately:
- transport freshness and reconnect stability;
- depth snapshots/deltas, sequence gaps and resyncs;
- event-loop lag p50/p95/p99/max;
- gateway queue wait and publish latency;
- scanner batch timeout count and stage latency;
- REST fallback share;
- Redis pending/lag and blocked clients;
- persistence queue wait, batch-size distribution, write p95/p99, durable ACK and retry counts;
- CPU per service and throttling.

A run is not a latency PASS merely because containers are healthy or an audit workflow succeeds.

## Initial engineering targets (provisional; calibrate against measured network and feed rate)

- Local state mutation p99: <10 ms.
- Incremental feature update p99: <5 ms.
- Candidate evaluation p95: <50 ms.
- Local Redis publish p95: <10 ms (or document why direct hot-path dispatch avoids this hop).
- No unresolved sequence gaps; depth-based signals require a valid, fresh book.
- Event-loop lag p99 <20 ms and no sustained >100 ms stalls.
- Critical queues show no sustained growth and remain within configured capacity.
- Persistence must not block signal decisions; durable events still receive commit-confirmed ACKs.

These are engineering guardrails, not exchange-colocation HFT claims. Final SLOs require baseline measurements on the target VPS/network.

## Execution sequence

1. Land Phase 1 observability and tests; no behavioral optimization in that PR.
2. Run baseline replay and a staging diagnostic on the exact deployed image.
3. Pick the single dominant measured bottleneck and make one isolated change.
4. Re-run replay regression and staging smoke.
5. Continue in small, measurable PRs. Do not combine ingestion, scanner algorithms, DB schema, and concurrency changes in one giant patch.

## Deployment safety

This RFC authorizes repository design/implementation only. It does not authorize staging VPS deployment, compose changes, restarts, or live trading. Staging dispatch requires explicit approval and exact image/config validation.
