# AITOS Latency-Aware Architecture Redesign

Status: implementation plan and engineering contract  
Base: `main` after merged PRs #271 and #265  
Branch: `perf/latency-architecture-redesign-2026-12`

## Goals

Reduce avoidable internal latency and tail-latency variance without changing trading semantics, removing market calculations, weakening freshness checks, changing risk gates, or weakening durable acknowledgement.

This is not a claim that exchange/network latency can be eliminated. The objective is to bound AITOS-owned work, isolate optional workloads, preserve deterministic market state, and make queueing/overload observable.

## Non-negotiable invariants

1. No strategy feature is removed or silently approximated: AMT, liquidity, order flow, CVD, OFI, footprint, market structure, MTF, funding, OI, RL scoring, risk, and execution checks remain semantically intact.
2. A decision consumes a coherent, timestamped market-state snapshot. A stale, sequence-invalid, or incomplete required input fails closed.
3. Per-instrument order-book and trade state transitions remain ordered. Concurrency is allowed only across independent partitions or proven append-only/idempotent work.
4. Durable Redis Stream entries are ACKed only after their required durable write succeeds. Queue saturation is explicit backpressure/retry, never silent loss.
5. Optional analytics, funnel attribution, model learning, and diagnostics must not sit synchronously on the market-data ingest or trading decision critical path during normal operation. They use bounded queues with explicit overload policy and drain/recovery semantics.
6. No staging VPS mutation until exact-head CI, immutable image identity, and rollback preflight pass. Paper-only staging acceptance; live execution is out of scope.

## Target topology

```text
Binance WS / REST recovery
        |
        v
Managed transport + bounded ingress
        |
        v
Normalize / validate / sequence-check / deduplicate
        |
        v
Per-symbol canonical in-memory state
  - trades and rolling windows
  - order book and sequence
  - depth-event history
  - candle state
  - funding/OI context with independent freshness
        |
        +-----------------------------+
        |                             |
        v                             v
Trading/scanner critical path     Async distribution
  coherent snapshot                 Redis Streams
  deterministic features                |
  AMT / CVD / OFI / footprint           +--> durable batch persistence
  liquidity / MTF / RL                  +--> analytics / learning
  risk / entry / exit                   +--> audit / diagnostics
        |                               |
        v                               v
Execution handoff                  ClickHouse / SQLite / models
```

Redis remains the cross-process transport and durable replay boundary. It is not required for every same-process hot-state read. ClickHouse remains historical analytics storage, not a synchronous dependency for market calculations.

## Findings confirmed in the current main snapshot

### F-01: Redis consumer adds a second idle delay after a blocking read

`aitos/eventbus/consumer_concurrency.py` calls Redis `XREADGROUP` with `block=CONSUMER_BLOCK_MS` (100ms), then sleeps another `POLL_INTERVAL_SECONDS` (150ms) after an empty result. A real blocking Redis read already waits for the configured block interval and wakes immediately when data arrives. The extra sleep is therefore unnecessary idle latency and delays the next maintenance/read cycle. Remove only the post-empty-read sleep; retain the finite Redis block, retry backoff on errors, and idle sleep when a wildcard subscription has no known streams.

### F-02: Scanner market-data fallback remains a serialized REST path

`aitos/intelligence/scanner.py` uses live trades/book when fresh, but when one side is stale it may await REST trades and then REST order book sequentially. A per-symbol cooldown suppresses repeated attempts, and live mode fails closed. The architecture follow-up should replace repeated scanner-triggered recovery with a shared, independently scheduled recovery/cache service while preserving the live freshness gate and never treating REST snapshots as current WebSocket state.

### F-03: Scanner decision path awaits diagnostic persistence

Before redesign, `_record_funnel` performed sequential thread-pool/SQLite writes to both the directional-funnel projection and authoritative decision-outcome ledger. The new path keeps the decision-outcome ledger awaited before the scan returns, while the optional directional-funnel projection uses a bounded lifecycle-managed queue. This preserves durable decision attribution while removing one optional SQLite write from the decision path.

### F-04: Live trade acceptance awaits multiple analytics writes

Before redesign, `OpportunityScanner.accept_live_trade` awaited separate thread-pool operations for FinancialML ingestion, price observation, label reconciliation, and candidate markout reconciliation. The callback now only updates canonical live state. Research work runs in a dedicated Redis Stream consumer group, created at the live tail on first use with pending-entry recovery on restart; the consumer ACK follows successful SQLite/model processing. Event IDs make FinancialML ingestion idempotent, and per-stream event order is preserved.

### F-05: ClickHouse analytics writes include singleton insert paths

`MarketDataRepository.save_live_analytics_event` issues a one-row insert. Other domain methods may intentionally use immediate durable semantics. Inventory every caller and classify by durability/latency contract before routing eligible telemetry through a shared batch writer. Do not batch OMS, order, risk, or execution-critical durable records without a separate correctness design.

### F-06: CPU process isolation is bounded, but serialization and queue time matter

`scanner_cpu.py` uses a spawned process pool and loop-scoped semaphore. It already records slot wait, worker compute, and round-trip overhead. Future tuning must use these separate distributions; increasing worker count without CPU headroom and serialization benchmarks is not an acceptable optimization.


### Implemented in the current redesign branch

- The Redis consumer no longer adds a second application sleep after an empty `XREADGROUP BLOCK` response; the finite Redis block remains the idle wait, and Redis error backoff remains unchanged.
- `OpportunityScanner.accept_live_trade` now updates canonical live state only. FinancialML ingestion, price observation, label reconciliation, and candidate markouts run through the dedicated `scanner-financial-ml-v1` Redis consumer group. The group starts at the stream tail when first created, but `recover_pending=True` preserves pending-entry replay on restart; handler completion (including SQLite/model work) precedes Redis ACK. Shutdown cancels and awaits the consumer before closing its stores.
- Optional directional-funnel projection now uses a separate bounded, ordered queue with queue-wait and processing p50/p95/max telemetry. The authoritative decision-outcome ledger remains awaited before the scanner returns. Shutdown drains the projection queue before closing its store; queue depth, capacity, enqueued, persisted, and error counters are exposed in scanner health.
- Regression tests cover the blocking-read delay, durable research-consumer ACK semantics, live callback isolation, funnel projection decoupling, and scanner feature-cache invalidation. These changes do not alter feature values, market-state update ordering, freshness gates, risk checks, or durable Redis ACK behavior.
- When both WebSocket trades and book are unavailable in paper-mode fallback, the independent REST trades and REST order-book requests now execute concurrently. Single-feed fallback remains a single request; live-mode stale-data rejection and the one-second per-symbol fallback cooldown are unchanged. This reduces serialized network wait but does not yet replace scanner-triggered fallback with a shared recovery coordinator.
- Scanner feature bundles are now memoized by the full bounded candle/trade/book snapshot signature plus flow and feature parameters, with a per-symbol lock to coalesce concurrent identical scans. Cache hits are allowed only for `websocket_live_state`; REST fallback results always recompute and never become live-state cache entries. The cache is one entry per configured symbol and exposes hit/miss counts. Differential tests still need to establish full numeric equivalence across recorded production replay fixtures.

## Required workstreams

### P0 — Dependency and critical-path inventory
- Generate call graph from WebSocket callback to canonical state, scanner, decision, risk, and execution.
- Inventory all awaits, Redis calls, REST calls, ClickHouse/SQLite/Postgres writes, thread/process submissions, locks, serialization, and logging in those paths.
- Label each operation: required synchronous, required async, optional async, durable async.
- Map queue ownership, capacity, producer/consumer count, retry, ACK boundary, and shutdown semantics.

### P1 — Scanner and feature-state redesign
- Publish immutable, versioned per-symbol snapshots.
- Separate market-state freshness from slow context freshness.
- Cache funding/OI/klines by their own freshness cadence.
- Use a shared REST recovery coordinator rather than scanner fan-out.
- Reuse incremental feature state only where reference-equivalence tests prove correctness.
- Keep full recomputation/reconciliation for rolling-window eviction, correction, and drift detection.
- Partition CPU work by independent symbol; bound serialization, process count, and queue wait.

### P2 — Redis Event Bus
- Remove the unnecessary post-XREADGROUP idle sleep (implemented in this branch).
- Support durable tail-start subscriptions: new consumer groups begin at `# AITOS Latency-Aware Architecture Redesign

Status: implementation plan and engineering contract  
Base: `main` after merged PRs #271 and #265  
Branch: `perf/latency-architecture-redesign-2026-12`

## Goals

Reduce avoidable internal latency and tail-latency variance without changing trading semantics, removing market calculations, weakening freshness checks, changing risk gates, or weakening durable acknowledgement.

This is not a claim that exchange/network latency can be eliminated. The objective is to bound AITOS-owned work, isolate optional workloads, preserve deterministic market state, and make queueing/overload observable.

## Non-negotiable invariants

1. No strategy feature is removed or silently approximated: AMT, liquidity, order flow, CVD, OFI, footprint, market structure, MTF, funding, OI, RL scoring, risk, and execution checks remain semantically intact.
2. A decision consumes a coherent, timestamped market-state snapshot. A stale, sequence-invalid, or incomplete required input fails closed.
3. Per-instrument order-book and trade state transitions remain ordered. Concurrency is allowed only across independent partitions or proven append-only/idempotent work.
4. Durable Redis Stream entries are ACKed only after their required durable write succeeds. Queue saturation is explicit backpressure/retry, never silent loss.
5. Optional analytics, funnel attribution, model learning, and diagnostics must not sit synchronously on the market-data ingest or trading decision critical path during normal operation. They use bounded queues with explicit overload policy and drain/recovery semantics.
6. No staging VPS mutation until exact-head CI, immutable image identity, and rollback preflight pass. Paper-only staging acceptance; live execution is out of scope.

## Target topology

```text
Binance WS / REST recovery
        |
        v
Managed transport + bounded ingress
        |
        v
Normalize / validate / sequence-check / deduplicate
        |
        v
Per-symbol canonical in-memory state
  - trades and rolling windows
  - order book and sequence
  - depth-event history
  - candle state
  - funding/OI context with independent freshness
        |
        +-----------------------------+
        |                             |
        v                             v
Trading/scanner critical path     Async distribution
  coherent snapshot                 Redis Streams
  deterministic features                |
  AMT / CVD / OFI / footprint           +--> durable batch persistence
  liquidity / MTF / RL                  +--> analytics / learning
  risk / entry / exit                   +--> audit / diagnostics
        |                               |
        v                               v
Execution handoff                  ClickHouse / SQLite / models
```

Redis remains the cross-process transport and durable replay boundary. It is not required for every same-process hot-state read. ClickHouse remains historical analytics storage, not a synchronous dependency for market calculations.

## Findings confirmed in the current main snapshot

### F-01: Redis consumer adds a second idle delay after a blocking read

`aitos/eventbus/consumer_concurrency.py` calls Redis `XREADGROUP` with `block=CONSUMER_BLOCK_MS` (100ms), then sleeps another `POLL_INTERVAL_SECONDS` (150ms) after an empty result. A real blocking Redis read already waits for the configured block interval and wakes immediately when data arrives. The extra sleep is therefore unnecessary idle latency and delays the next maintenance/read cycle. Remove only the post-empty-read sleep; retain the finite Redis block, retry backoff on errors, and idle sleep when a wildcard subscription has no known streams.

### F-02: Scanner market-data fallback remains a serialized REST path

`aitos/intelligence/scanner.py` uses live trades/book when fresh, but when one side is stale it may await REST trades and then REST order book sequentially. A per-symbol cooldown suppresses repeated attempts, and live mode fails closed. The architecture follow-up should replace repeated scanner-triggered recovery with a shared, independently scheduled recovery/cache service while preserving the live freshness gate and never treating REST snapshots as current WebSocket state.

### F-03: Scanner decision path awaits diagnostic persistence

Before redesign, `_record_funnel` performed sequential thread-pool/SQLite writes to both the directional-funnel projection and authoritative decision-outcome ledger. The new path keeps the decision-outcome ledger awaited before the scan returns, while the optional directional-funnel projection uses a bounded lifecycle-managed queue. This preserves durable decision attribution while removing one optional SQLite write from the decision path.

### F-04: Live trade acceptance awaits multiple analytics writes

Before redesign, `OpportunityScanner.accept_live_trade` awaited separate thread-pool operations for FinancialML ingestion, price observation, label reconciliation, and candidate markout reconciliation. The callback now only updates canonical live state. Research work runs in a dedicated Redis Stream consumer group, created at the live tail on first use with pending-entry recovery on restart; the consumer ACK follows successful SQLite/model processing. Event IDs make FinancialML ingestion idempotent, and per-stream event order is preserved.

### F-05: ClickHouse analytics writes include singleton insert paths

`MarketDataRepository.save_live_analytics_event` issues a one-row insert. Other domain methods may intentionally use immediate durable semantics. Inventory every caller and classify by durability/latency contract before routing eligible telemetry through a shared batch writer. Do not batch OMS, order, risk, or execution-critical durable records without a separate correctness design.

### F-06: CPU process isolation is bounded, but serialization and queue time matter

`scanner_cpu.py` uses a spawned process pool and loop-scoped semaphore. It already records slot wait, worker compute, and round-trip overhead. Future tuning must use these separate distributions; increasing worker count without CPU headroom and serialization benchmarks is not an acceptable optimization.


### Implemented in the current redesign branch

- The Redis consumer no longer adds a second application sleep after an empty `XREADGROUP BLOCK` response; the finite Redis block remains the idle wait, and Redis error backoff remains unchanged.
- `OpportunityScanner.accept_live_trade` now updates canonical live state only. FinancialML ingestion, price observation, label reconciliation, and candidate markouts run through the dedicated `scanner-financial-ml-v1` Redis consumer group. The group starts at the stream tail when first created, but `recover_pending=True` preserves pending-entry replay on restart; handler completion (including SQLite/model work) precedes Redis ACK. Shutdown cancels and awaits the consumer before closing its stores.
- Optional directional-funnel projection now uses a separate bounded, ordered queue with queue-wait and processing p50/p95/max telemetry. The authoritative decision-outcome ledger remains awaited before the scanner returns. Shutdown drains the projection queue before closing its store; queue depth, capacity, enqueued, persisted, and error counters are exposed in scanner health.
- Regression tests cover the blocking-read delay, durable research-consumer ACK semantics, live callback isolation, funnel projection decoupling, and scanner feature-cache invalidation. These changes do not alter feature values, market-state update ordering, freshness gates, risk checks, or durable Redis ACK behavior.
- When both WebSocket trades and book are unavailable in paper-mode fallback, the independent REST trades and REST order-book requests now execute concurrently. Single-feed fallback remains a single request; live-mode stale-data rejection and the one-second per-symbol fallback cooldown are unchanged. This reduces serialized network wait but does not yet replace scanner-triggered fallback with a shared recovery coordinator.
- Scanner feature bundles are now memoized by the full bounded candle/trade/book snapshot signature plus flow and feature parameters, with a per-symbol lock to coalesce concurrent identical scans. Cache hits are allowed only for `websocket_live_state`; REST fallback results always recompute and never become live-state cache entries. The cache is one entry per configured symbol and exposes hit/miss counts. Differential tests still need to establish full numeric equivalence across recorded production replay fixtures.

## Required workstreams

### P0 — Dependency and critical-path inventory
- Generate call graph from WebSocket callback to canonical state, scanner, decision, risk, and execution.
- Inventory all awaits, Redis calls, REST calls, ClickHouse/SQLite/Postgres writes, thread/process submissions, locks, serialization, and logging in those paths.
- Label each operation: required synchronous, required async, optional async, durable async.
- Map queue ownership, capacity, producer/consumer count, retry, ACK boundary, and shutdown semantics.

### P1 — Scanner and feature-state redesign
- Publish immutable, versioned per-symbol snapshots.
- Separate market-state freshness from slow context freshness.
- Cache funding/OI/klines by their own freshness cadence.
- Use a shared REST recovery coordinator rather than scanner fan-out.
- Reuse incremental feature state only where reference-equivalence tests prove correctness.
- Keep full recomputation/reconciliation for rolling-window eviction, correction, and drift detection.
- Partition CPU work by independent symbol; bound serialization, process count, and queue wait.

### P2 — Redis Event Bus
, while existing groups reclaim their pending entries on restart (`recover_pending=True`). Default live-only subscriptions retain their existing skip-pending semantics.
- Keep bounded block reads and error-only exponential backoff.
- Preserve per-stream ordering for mutable state.
- Permit bounded same-stream concurrency only for idempotent append-only handlers with tests.
- Bound global in-flight work and PEL prefetch.
- Track read wait, handler, semaphore wait, ACK, pending age, stream lag, retries, and DLQ separately.

### P3 — Persistence and ClickHouse
- Classify every write path by durability and consumer.
- Bulk-write eligible market telemetry with bounded queue and size/time flush.
- Keep durable ACK after ClickHouse commit.
- Keep order/position/risk journals on their existing durable contract unless separately redesigned.
- Measure queue wait, batch fill, client round trip, server insert, async flush, merge backlog, part creation, disk I/O, and query contention.
- Benchmark batch sizes and flush windows on representative event rates.

### P4 — Market-data gateway and state
- Preserve FIFO ordering per symbol and sequence.
- Bound ingress and expose queue saturation.
- Isolate trade, depth, ticker, and slow context refresh workloads.
- Reconnect with jittered backoff and bounded recovery.
- Validate snapshot/delta sequence and recover state before marking it fresh.

### P5 — Calculation equivalence
- Build golden replay fixtures from captured/reproducible event streams.
- Compare reference and optimized values for AMT, CVD, OFI, footprint, liquidity, ATR, market structure, MTF, direction, risk, and execution constraints.
- Define numeric tolerances and exact semantic equality for discrete decisions.
- Test duplicate, late, out-of-order, gap, correction, and rolling-window eviction cases.

### P6 — Runtime isolation and acceptance
- Profile Paper, scanner, Redis, ClickHouse, learning, and maintenance CPU/memory/I/O separately.
- Measure event-loop lag, scheduler delay, process-pool queue wait, Redis RTT/server time, ClickHouse queue/write/merge latency, WebSocket ping/reconnect, and data freshness.
- Report p50/p95/p99/max and sample count; never use average alone.
- Run exact-image paper staging soak only after exact-head CI and rollback preflight.
- No live execution or unapproved VPS configuration changes.

## Acceptance gates

- No regression in golden calculation fixtures or trading decision semantics.
- No stale/sequence-invalid data reaches a trade decision.
- No durable event is ACKed before durable commit.
- Queue saturation is visible and follows the documented backpressure policy.
- Per-symbol order is preserved.
- Event-loop lag, scanner stage latency, Redis consumer lag, persistence queue wait, ClickHouse insert/merge pressure, WebSocket reconnects, and freshness all have p50/p95/p99/max evidence.
- Exact-head CI is fully green; skipped/unrun workflows are not counted as passes.
- Staging deployment image digest exactly matches the validated commit and rollback image is present.
- Paper-only soak passes all strict runtime/data/latency gates.

## Implementation status

- [x] Verify PR #271 merged into PR #265 branch and PR #265 merged into main.
- [x] Create a clean redesign branch from the main merge commit.
- [x] Remove the redundant post-blocking-read consumer sleep.
- [ ] Complete call-graph and I/O dependency inventory.
- [x] Move optional directional-funnel diagnostics behind a bounded queue while retaining synchronous durable decision-ledger writes.
- [x] Move per-trade learning/markout work to a durable Redis consumer group with ACK-after-commit.
- [ ] Centralize REST recovery and immutable market snapshots.
- [ ] Audit and batch eligible ClickHouse analytics writes.
- [ ] Complete gateway/state queue and ordering audit.
- [ ] Complete differential calculation replay suite.
- [ ] Complete CPU/I/O isolation benchmarks and exact-image staging soak.

The checklist is deliberately honest: a source change is not considered complete until tests, CI, and the relevant runtime evidence pass.
