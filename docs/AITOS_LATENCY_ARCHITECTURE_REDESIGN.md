# AITOS Latency-Aware Architecture Redesign

Status: active engineering plan; acceptance evidence is required before completion  
Base: `main` after merged PRs #271 and #265  
Branch: `perf/latency-architecture-redesign-2026-12`

## Objective

Reduce AITOS-owned latency and tail-latency variance without removing strategy calculations, weakening data freshness or sequence validation, changing risk decisions, or weakening durable acknowledgements.

Exchange/network latency cannot be eliminated. The engineering objective is to bound internal work, isolate optional workloads, preserve deterministic state, and make every queue and persistence boundary observable.

## Non-negotiable invariants

1. AMT, liquidity, order flow, CVD, OFI, footprint, market structure, MTF, funding/OI context, RL scoring, risk and execution checks retain their existing semantics.
2. Every decision consumes one coherent, timestamped per-symbol snapshot. Stale, sequence-invalid or incomplete required inputs fail closed.
3. Mutable state transitions remain ordered per instrument. Concurrency is allowed only across independent symbols or proven append-only/idempotent work.
4. Durable Redis entries are ACKed only after the required durable operation succeeds. Queue saturation is visible backpressure/retry, never silent loss.
5. Optional learning, funnel projections and diagnostics do not block market-state ingestion or strategy calculations during normal operation.
6. No production VPS deployment or live execution from this branch. Paper-only staging deployment is authorized after exact-head CI, immutable image digest and rollback preflight.

## Target topology

```text
Exchange WebSocket / REST recovery
          |
          v
Managed transport + bounded ingress
          |
          v
Normalize -> validate -> sequence-check -> deduplicate
          |
          v
Per-symbol canonical state (ordered, versioned)
  trades / rolling windows / order book / candles
  funding + OI context with independent freshness
          |
          +-------------------------------+
          |                               |
          v                               v
Trading critical path                Async distribution
coherent market snapshot                 Redis Streams
deterministic feature calculation           |
AMT / CVD / OFI / footprint                  +--> durable batch persistence
liquidity / MTF / RL                         +--> learning / analytics
risk / entry / exit                          +--> audit / diagnostics
          |                                  |
          v                                  v
Execution handoff                       ClickHouse / SQLite / models
```

Redis is the cross-process transport and durable replay boundary, not a mandatory same-process read for every market-state access. ClickHouse is historical/analytical storage, not a synchronous dependency for a market calculation.

## Code-level dependency and I/O inventory

| Stage | Main code boundary | Work that belongs here | Latency/durability rule |
|---|---|---|---|
| WebSocket receive and decode | `aitos/exchange/connect_raw_dynamic.py`, venue adapters | frame decode, normalization, source timestamps | no database or model I/O |
| Canonical gateway | `aitos/market_data/gateway.py`, `backpressure.py` | freshness checks, bounded ingress, FIFO publication | critical events cannot be silently coalesced/dropped |
| Redis transport | `aitos/eventbus/redis_bus.py`, `consumer_concurrency.py` | XADD, XREADGROUP, PEL reclaim, ACK/retry/DLQ | bounded prefetch; ACK after handler durability |
| Semantic market bus | `aitos/market_data/bus.py`, `scanner_feed.py` | typed events and canonical scanner dispatch | preserve per-symbol order |
| Live state | `aitos/intelligence/live_scanner.py`, `scanner.py` | rolling trade/book state, freshness and sequence | synchronous in-memory update only |
| Scanner | `aitos/intelligence/scanner.py`, `scanner_cpu.py` | context cache, deterministic features, gates | no synchronous ClickHouse/SQLite in feature calculation |
| CPU workers | `aitos/intelligence/scanner_cpu.py` | pure AMT/footprint/indicator calculations | bounded process pool; measure slot wait, compute and round trip separately |
| Research/learning | `aitos/statistics/financial_ml_pipeline.py`, scanner Redis consumer | bars, labels and counterfactual markouts | durable consumer; ACK after SQLite/model commit |
| Historical market persistence | `aitos/market_data/persistence_sink.py`, `aitos/data/repository.py` | bounded batching and ClickHouse writes | durable ACK after async insert flush |
| Deep order-book archive | `deep_orderbook_collector.py`, `deep_orderbook.py` | raw deltas and checkpoints | bounded micro-batches; drain on shutdown |
| Market OS telemetry | `aitos/data/market_os_persistence.py` | optional analytics projections | buffered, size/time flush |
| Risk and execution journals | trading/execution repositories | authoritative intents, positions, fills and risk records | retain existing durability; do not batch without a separate correctness proof |

### Queue and concurrency ownership

- Gateway ingress is bounded by `GatewayConfig.queue_capacity`; publication batches are bounded by `publish_batch_size` and `publish_batch_window_seconds`.
- Redis consumer reads are bounded by `max_in_flight` and a process-wide concurrency cap. A reserved critical class prevents bulk consumers from occupying every Redis processing slot.
- Scanner CPU work is bounded by a loop-scoped semaphore and a spawned process pool. Worker count is capped by CPU headroom.
- Canonical market persistence and Market OS telemetry use bounded queues and size/time batching.
- Deep order-book collection uses a bounded queue and batches homogeneous delta/checkpoint inserts.
- Every durable consumer must retain pending work until its commit succeeds. In-memory-only telemetry queues must expose their shutdown/drop policy.

## Findings and fixes

### F-01 — Redundant delay after Redis blocking read

The consumer previously waited for Redis `XREADGROUP BLOCK` and then slept again after an empty result. The extra sleep was redundant and delayed the next read. It has been removed; finite blocking reads and error-only retry backoff remain.

### F-02 — Scanner REST recovery fan-out

When both WebSocket trade and book feeds are stale in paper mode, independent REST trade and order-book calls now run concurrently. Single-feed fallback remains a single request and live mode remains fail-closed. A process-local, per-symbol/resource single-flight coordinator now coalesces concurrent requests across scanner instances and applies a shared cooldown. It never stores fallback values or promotes them into WebSocket state.

### F-03 — Scanner diagnostic persistence on the decision path

The authoritative decision-outcome ledger remains awaited before the scan returns. Optional directional-funnel projection runs on a bounded ordered queue with queue-wait/processing telemetry and graceful drain. This intentionally preserves decision audit durability.

### F-04 — Per-trade research work on the live callback

The scanner's direct live-trade callback now updates canonical in-memory state and does not run FinancialML/markout SQLite work. Research processing runs in the `scanner-financial-ml-v1` Redis consumer group. New groups start at the live tail; existing groups reclaim pending entries after restart; ACK follows successful SQLite/model work. Event IDs provide FinancialML ingestion idempotency.

### F-05 — Feature-cache identity omitted a calculation input

The scanner feature cache originally included candle, trade, book, flow and parameter signatures but omitted the previous AMT volume profile. That profile is an input to value migration classification. It is now included in the cache identity and read under the per-symbol lock. A regression test changes only the previous profile and verifies invalidation; another compares the cached bundle with the pure reference calculation on deterministic fixtures. Full recorded-replay equivalence is still required.

### F-06 — Deep order-book persistence used singleton inserts and unsafe stop

The deep collector previously inserted each delta/checkpoint individually and cancelled the writer at stop, potentially abandoning accepted queue entries. The store now supports homogeneous batch inserts with ClickHouse async-insert flush confirmation. The collector performs bounded size/time micro-batching and drains on stop; shutdown timeout/drop counts are observable. Delta and checkpoint batches are retried independently so a failure in one table does not replay an already successful other-table batch.

### F-07 — Shared Redis consumer semaphore could starve live state

All consumers previously competed for one process-wide semaphore. A slow persistence handler could occupy every permit while the canonical scanner feed waited. Consumers now have `default` and `critical` concurrency classes plus a global cap. A reserved portion of the configured budget is available to critical live-state consumers; persistence and research remain in the default class. The canonical scanner feed and live scanner subscriptions use the critical class.

### F-08 — CPU isolation is bounded but serialization still matters

The scanner uses a spawned process pool with bounded concurrency and separate slot-wait, worker-compute and round-trip measurements. The round trip includes serialization and executor scheduling; it must not be reported as pure compute. No worker-count increase is justified without representative 2-vCPU/8-GB profiling.

### F-09 — ClickHouse write-path classification is incomplete

The canonical market persistence sink and Market OS telemetry already batch eligible events. Deep order-book archival is now batched. Static call-site review classified the main writers: `capital_intelligence/storage.py`, `world_intelligence/point_in_time_storage.py` and `trading/revision_projector.py` accept bounded batches; world-intelligence cursor/run metadata is low-rate control-plane data; `intelligence/amt/persistence.py` and `historical_market_intelligence.py` are session/research writes; `journal/repository.py`, `journal/decision_repository.py` and `trading/persistent_state.py` contain authoritative trade, decision, account and execution state and remain single-write/durable. `MarketDataRepository.save_live_analytics_event` has no production call site in the current repository search. Generic batching is not safe for OMS, position, risk, execution or journal writes without a separate transaction/idempotency design.

### F-10 — Mutable live-state views and receive-time freshness

`LiveScannerCache.snapshot` exposes the mutable per-symbol cache object. The scanner previously copied the trade deque but retained the live book reference and used receive time for its local freshness decision, while the cache's own freshness API used exchange source time. The scanner now consumes a frozen, versioned snapshot and uses source timestamps consistently. The mutable cache remains internal to the state owner.

### F-11 — Slow-context TTL freshness was not visible beside live-state freshness

Funding, open-interest and candle context already use independent TTL caches, but their retained age/expiry pressure was not exposed alongside live trade/book source-age metrics. `AsyncTTLCache.snapshot` now reports entry count, in-flight requests, expired entries, p95 age and oldest age; scanner health exposes the three context caches separately. This is telemetry-only and does not change feature values or TTL behavior.

### F-12 — Stateful Redis retries must not append behind newer stream entries

The first real-Redis recovery run exposed that the consumer concurrency installer delegated failed stateful messages to the generic retry helper. That helper appends a replacement entry at the stream tail, allowing later entries to overtake the failed event. The consumer now retries the same pending entry in place, with bounded exponential delay, before advancing the serial stream reader. ACK failures retain the original PEL entry and retry the ACK without re-running a successful handler. Exhausted handler attempts are written to the DLQ before the source entry is acknowledged. The isolated-Redis tests explicitly cover handler retry ordering and ACK retry ordering; exact-head CI must pass before this is accepted.

### P0 static inventory tooling

Added `scripts/audit_latency_callgraph.py` to inventory the full `aitos` package plus the `run_paper_trading.py` and `run_live_trading.py` entrypoints. The report includes function/await inventories, class-qualified direct-call edges (including `self`/`cls` methods), paper/live root reachability, unresolved calls, external I/O candidates, and serialization/queue/logging candidates. This is a reproducible static inventory aid, not a complete dynamic call graph: runtime dispatch, decorators, injected dependencies and monkey-patching still require manual review. The generated report must be attached to the architecture audit, and reachable unresolved calls still require classification, before the P0 checklist can be marked complete.

### F-13 — Frozen snapshot envelope retained mutable nested depth payloads

The versioned `LiveMarketSnapshot` envelope and its `OrderBookSnapshot` dataclass were frozen, but nested `depth_event` mappings and the depth-attribution history still referenced mutable dictionaries/lists. A consumer could therefore mutate data visible to another consumer or to the canonical state owner despite the frozen outer dataclass. The snapshot boundary now freezes detached nested payload copies using the shared JSON-compatible `freeze_value` contract. Regression coverage asserts that nested mapping/list writes fail and that the caller-owned source book and canonical cache remain unchanged. Order-flow features and trade ticks are already frozen value objects.

### F-14 — Book snapshot sampling state advanced before durable commit

The persistence sink updated its per-symbol book-snapshot sampling timestamp before queue admission and before the ClickHouse batch had committed. If the bounded queue was full, or a later durable write failed, the Redis handler retried the source event but the sampling gate could classify that same unpersisted snapshot as already sampled and ACK it without a durable write. The sink now separates an in-flight admission marker from the last successful durable-persist timestamp. Queue rejection never reserves the sample; worker failure/cancellation clears the in-flight marker; only successful batch completion advances the sampling timestamp. Regression tests cover both queue-full retry and ClickHouse failure followed by retry.

### F-15 — Market-data reconnect backoff lacked jitter

Stream reconnects used exponential backoff but identical tasks/instances could retry at the same deterministic intervals after a shared outage. Reconnect sleeps now apply bounded ±20% jitter, cap at the configured maximum, and expose the actual selected delay in per-stream telemetry. A deterministic regression test verifies the jitter bound and reported delay. Per-venue recovery-time evidence under live exchange conditions remains a runtime acceptance gate.

### F-16 — Scanner provenance could be read from a newer mutable state version

The scanner captured an immutable live-market snapshot and its version, but later read trace/event IDs from the mutable live cache when recording feature provenance. A market event arriving during feature calculation could therefore attach a newer event's trace identity to a candidate calculated from an older snapshot version. Trace and event IDs now travel inside the immutable snapshot and the scanner reads provenance from that same snapshot. Regression coverage confirms later events cannot rewrite an earlier snapshot's identity.

### F-17 — Existing staging paper runtime is single-thread CPU-bound and is not running this PR

A read-only staging baseline found the running `aitos-paper` container on image `sha256:a465a2f98a14bfed6d00d65d076ebcb73ecc449c29df87ca0b60fced6562db3e`, not the current PR image. The container used about 103% CPU; its main `python3` thread alone used about 99.8% CPU (24 threads total). The container had a 2 GiB memory limit but no Docker CPU quota, and cgroup telemetry showed zero throttled periods/time. Host memory pressure was low and root disk usage was about 70%, so the evidence does not point to memory pressure, disk exhaustion, or CPU quota throttling.

In two short log samples, event-loop scheduling lag repeatedly reached roughly 4.6–12 seconds, Redis connection timeouts occurred across many stream consumers, one Binance trade WebSocket hit a keepalive ping timeout, and ClickHouse trade writes took about 39–41 seconds for batches of only 5–7 rows. The health/metrics HTTP ports accepted TCP connections but HTTP requests reset or timed out. This strongly indicates a CPU-bound synchronous path on the paper process's event-loop thread; Redis and ClickHouse delays may be downstream effects, not proven server-side bottlenecks.

Function-level attribution is still blocked: the running image predates the PR's faulthandler stall-stack instrumentation and acceptance parser, `py-spy` and `gdb` are absent, and host `perf_event_paranoid=4` prevents unprivileged perf sampling. The PR now emits a synchronous stack dump when an event-loop stall exceeds its configured threshold and summarizes current-thread frames in the paper acceptance report; this evidence can only be collected after the PR image is approved for staging or temporary privileged profiling is explicitly authorized. No sudo access, deployment, restart, or live-trading action was used.

### F-18 — Read-only Redis and ClickHouse server-side latency baseline

A second read-only staging sample separates server execution from the client-side stalls. Redis `INFO commandstats` deltas over a 12-second interval showed average server execution of approximately 0.0215 ms for XADD (57 calls), 0.4991 ms for XREADGROUP (55 calls), 0.0486 ms for XACK (5 calls), and 0.0185 ms for XAUTOCLAIM (13 calls). These are server-side command execution averages, not client round-trip times. In the same staging observation window, the paper logs still showed repeated 8.0–9.5 second event-loop scheduling lag and many `Timeout connecting to server` errors on XREADGROUP/pending reclaim. This strongly supports client event-loop/scheduling delay as the dominant source of the Redis timeouts; it does not prove every timeout has the same cause.

ClickHouse server-side telemetry over the last 30 minutes showed 311 completed INSERT query-log entries (p50 12 ms, p95 118.5 ms, p99 210.9 ms, max 300 ms, zero query-log exceptions). `system.asynchronous_insert_log` showed zero failed flushes across the sampled AITOS tables: market_event_versions p95 84.9 ms (114 flushes), trade_ticks 48.7 ms (79), depth_events 21.2 ms (49), order_book_snapshots 88.0 ms (48), live_analytics_events 177.2 ms (12), and portfolio_drawdown_state 171.9 ms (9). `system.part_log` showed 0 merge errors, 0 active merges at sample time, and per-table merge p95s mostly 74–135 ms (portfolio_drawdown_state 278.7 ms). This does not show a sustained merge backlog or a server-side ClickHouse outage in this sample.

The same paper log window still contained a 6.67-second client-side `save_trade_ticks` call for 8 rows and one persistence-batch warning. The client write and ClickHouse query-log records have not yet been correlated by query ID/trace ID and are not guaranteed to be the same request/window; treat the gap as a strong investigation lead, not a measured decomposition. The server metrics are a staging snapshot on the currently running older image and do not validate the PR image or a representative soak.

### F-19 — AST call-graph inventory is generated but not complete enough for P0 sign-off

The uploaded `latency-callgraph-inventory` artifact for commit `c84f2a6d62241f61456be3afda0b1ac5d00ffc6f` contains 541 modules, 4,334 functions, 2,110 await sites, 8,649 operation candidates, 4,304 direct edges, 1,089 classes and 158 queue/synchronization resource sites. Both requested roots resolve (`run_paper_trading.main`, `run_live_trading.main`); class-constructor edges increased root reachability from 79 to 209 functions. It still reports 35,965 unresolved calls and 1,470 external I/O candidates. The artifact is therefore a useful whole-repository inventory and triage aid, not a complete live/paper call graph. Attribute calls through runtime objects, factories, callbacks, decorators and dependency injection before using root reachability as proof of the hot path. P0 remains open until those unresolved hot-path edges and operation classes are reviewed and documented.

### F-20 — Queue and synchronization capacity inventory is now emitted

The updated AST artifact enumerates 158 resource sites: 11 queues, 15 semaphores, 52 locks, 79 events and one condition. It resolves module-level literal constants for six queue sites, including 50,000 entries for the legacy trade-persistence queue, 10,000 for the legacy trade-stream queue, 5,000 for the Binance order-book bootstrap queue, 20,000 for the managed-stream queue, and 4,096 each for the scanner candidate queue and local market-data dispatch queue. Several other capacities remain constructor arguments or instance-derived expressions and are not resolved statically. These values are inventory evidence, not a recommendation to increase or decrease limits: high queue capacities can hide queue-age latency and increase memory exposure. Runtime occupancy/age, owner, producer/consumer, retry/ACK and shutdown behavior still require a manual hot-path audit.

### F-21 — Synthetic ClickHouse batch/flush benchmark now runs against an isolated CI service

Market Data Contract Audit run `47995056971` (commit `a8f1b15ae09a5623b406553afbd6f41f569005d0`) ran the benchmark against isolated ClickHouse `24.12.6.70`. It swept batch sizes 100/500 and durable async flush windows 50/100 ms with two workers; all four configurations verified exactly 2,000 inserted rows in each mode. At batch size 500, client bulk insert measured 55.9–58.5k rows/s with p95 8.7–9.2 ms, while `async_insert=1, wait_for_async_insert=1` measured 13.4–13.8k rows/s with p95 68.0–68.1 ms. At batch size 100, durable async p95 was 60.6–61.3 ms; the client-bulk p95 varied substantially (11.3–438.9 ms) in this small CI sample. These results validate the benchmark harness, row-count checks and durability settings, not a production tuning choice: the payload is synthetic, the sample is small, and CI hardware is not the staging host. The downloadable `clickhouse-insert-benchmark` artifact preserves the complete report.

### F-22 — Current staging market-data persistence is stale while the paper process remains CPU-bound

A second read-only sample at ClickHouse server time 2026-12-08 08:45:19 UTC found no rows in the preceding 10 minutes for any observed market-data type. Latest persisted records were BTCUSDT book snapshot 08:33:25 (714 seconds old), BTCUSDT trade 07:55:04 (3,015 seconds old), BTCUSDT ticker 07:59:54 (2,725 seconds old), LTCUSDT ticker 08:05:23 (2,396 seconds old), and LTCUSDT kline 2026-12-07 14:09:59 (66,920 seconds old). The sampled market-event table contained 639,635 rows, including 8,463 BTCUSDT trades, 1,191 BTCUSDT book snapshots and 71 BTCUSDT tickers in the last-day query window; volume does not establish freshness.
A follow-up at 08:55:47 UTC confirmed no recovery: BTCUSDT book snapshot age had increased to 1,342 seconds, trade age to 3,642 seconds, BTC ticker age to 3,353 seconds, LTC ticker age to 3,024 seconds and LTC kline age to 67,548 seconds; every observed type still had zero rows in the preceding 10 minutes. Paper CPU was 104.10%, Redis 13.38% and ClickHouse 20.86% at that sample. The unchanged event timestamps show that persisted market data was not advancing during the recheck.

At 08:46 UTC, Docker stats showed `aitos-paper` at 99.46% CPU and 950 MiB / 2 GiB memory, while Redis was 4.05% CPU and ClickHouse 11.48% CPU. The paper log showed a 12,360 ms event-loop scheduling-lag sample, Redis connection/read timeouts across many consumer groups, and a 37,756 ms persistence batch write for two trade events. The running paper image is still `ghcr.io/fahadhossain0909/aitos@sha256:a465a2f98a14bfed6d00d65d076ebcb73ecc449c29df87ca0b60fced6562db3e`, not the PR image. These observations prove that the old staging runtime remains unhealthy/stale; they do not establish that the current PR fixes it. Do not use these stale persisted events for trading decisions or treat the read-only query as an approved deployment/soak.

### F-23 — Position-monitor context now carries immutable snapshot provenance, but freshness alignment is not yet enforced

The position-monitor `LiveStateContextProvider` now reads the immutable per-symbol snapshot and carries its version, symbol, last trade/book event IDs, trace IDs and source timestamps through `MarketContext` and composite providers. The canonical position bridge logs the triggering Event ID beside the snapshot identity. This is observability-only: snapshot metadata is deliberately excluded from `TradeLifecycle.update_price` kwargs, so it does not change exit calculations or risk decisions. A separate acceptance gate is still required to prove that the snapshot used for a position update is not newer than or stale relative to the triggering market event; until then, P1 risk/execution context migration is incomplete.

### F-24 — Manual hot-path and queue ownership inventory added; repository-wide dynamic closure remains open

Added `docs/latency-hot-path-manual-inventory.md` with explicit classifications for the principal WebSocket, gateway, Redis, scanner, position-monitor, persistence and background-work boundaries. It records source-owned queue capacities, producer/consumer ownership, overflow policy, durability/ACK rules, retry and shutdown behavior. This closes the manual classification for the reviewed boundaries only. It does not close the full P0 graph: dynamic call sites, instance-derived capacities, cross-process stateful ordering and runtime queue occupancy still need independent evidence.

### F-25 — First real persisted BTCUSDT trade-tail fixture and order-flow replay parity test

Added `tests/fixtures/market_data/binance_btcusdt_trade_tail_2026-12-08.json`, a 12-row bounded tail exported read-only from staging `aitos.trade_ticks`. The fixture records its capture window and explicitly labels itself incomplete/non-contiguous; it contains no aligned book snapshot or kline window and is not full strategy-equivalence evidence. A new test replays it through `OrderFlowEngine.ingest_many` and one-trade-at-a-time ingestion, asserting the captured CVD, delta, buy/sell volume, VWAP, imbalance and discrete direction. This is a first real-data trade-flow golden, not a complete AMT/OFI/footprint/liquidity/ATR/MTF/risk replay.

### F-26 — Captured-trade OrderFlow now has independent reference and rolling-eviction parity checks

The BTCUSDT trade-tail replay test now compares the optimized `OrderFlowEngine` against an independent straightforward aggregate reference for buy/sell volume, delta/CVD, buy ratio, aggression, imbalance, VWAP and last price, with numeric tolerances and exact direction equality. A second test feeds the same captured tail through a five-trade rolling window and verifies eviction parity against the reference. This validates OrderFlow/CVD only; it does not certify AMT, OFI, footprint, liquidity, ATR, structure, MTF, direction/risk gates or exchange sequence recovery.

### F-27 — ClickHouse server-side async-insert execution is currently fast; client/server correlation remains incomplete

A read-only ClickHouse sample at 09:02 UTC showed, over the preceding 30 minutes: `market_event_versions` 30 flushes / 146 rows / 0 failures / p50 11.5 ms / p95 63.25 ms / max 300 ms; `trade_ticks` 26 flushes / 128 rows / 0 failures / p50 7 ms / p95 36.75 ms / max 111 ms; `depth_events` p95 34.2 ms; and `order_book_snapshots` p95 50.6 ms. No active merges or long-running ClickHouse queries were present in the sampled `system.processes`; disk was 69.66% used with 58.46 GiB free. The corresponding server query-log flush records were tens of milliseconds and successful. This is evidence against ClickHouse server execution being the dominant bottleneck in that sample, not a claim that all historical insert paths are fast.

The repository currently attaches a generated `log_comment` correlation token to inserts, but the sampled `system.query_log.log_comment` values were empty. ClickHouse exposes initial and flush query IDs in `system.asynchronous_insert_log`; the client token is not yet joined to those IDs. Exact per-insert client-round-trip versus server execution attribution therefore remains open.

### F-28 — Application lifecycle roots added to the static call graph

The call-graph generator now seeds the two required paper/live CLI roots plus the production lifecycle boundaries `aitos.app.build_system`, `initialize_all`, `run_scan_and_trade_cycle` and `shutdown_all` when present in the scanned source tree. This expands root coverage into actual application orchestration without treating missing optional roots in isolated unit-test scopes as errors. It does not resolve callback/decorator/DI/monkey-patch edges; P0 remains open pending regenerated artifact review.

### F-29 — Client insert query IDs are now retained with per-insert round-trip timing

`MarketDataRepository._insert_rows` now reads the query ID from the `QuerySummary` returned by `clickhouse-connect AsyncClient.insert()` when the installed client exposes it. For each recent insert it retains the existing AITOS correlation token, returned query ID and client round-trip milliseconds in the repository latency snapshot. This creates the client-side join key for `system.asynchronous_insert_log.query_id` and its `flush_query_id` link into `system.query_log`; server-side join execution and end-to-end staging validation remain open. The insert API is still called without an unsupported `query_id` keyword, and durable async-insert settings are unchanged.

### F-30 — Position trade updates now fail closed on newer/mismatched live snapshot context

For `market.trade.*` position updates, the canonical bridge now checks the immutable snapshot symbol and `last_trade_event_id` against the triggering Event ID. If the snapshot is newer or belongs to another symbol, the price update still proceeds but order-flow/liquidity context is omitted and a bounded mismatch counter/log is recorded. This prevents a delayed trade event from being combined with later market context. It does not yet prove source-time freshness for kline-driven updates or non-live composite providers; those remain in the P1 acceptance gate.

### F-31 — ClickHouse client query-ID extraction now supports both summary API shapes

The async repository insert path previously captured a query ID only when `summary.query_id` was callable. Client versions that expose the same field as a string property would silently lose the join key while still recording client round-trip latency. Extraction now accepts either a callable or a property value, with regression coverage for both shapes. This closes a client-side compatibility gap only; joining those IDs to ClickHouse async-insert and query logs remains an open P3 acceptance item.

## Required workstreams

### P0 — Complete dependency and I/O inventory
- [x] Identify the primary WebSocket -> gateway -> Redis -> scanner-feed -> canonical state -> scanner -> decision/risk/execution boundaries.
- [x] Generate and upload a repository-wide AST inventory of functions, await sites, direct edges and I/O/queue/serialization/logging candidates.
- [ ] Resolve dynamic/runtime call edges from both live and paper entrypoints and manually classify every hot-path operation; latest artifact reaches 209 functions but still has 35,965 unresolved calls.
- [x] Manually classify the principal WebSocket/gateway/Redis/scanner/position/persistence boundaries and document queue owner, capacity, producer/consumer, retry, ACK and shutdown semantics in `docs/latency-hot-path-manual-inventory.md`.
- [ ] Extend that classification to every reachable hot-path operation after resolving dynamic calls and instance-derived capacities; the manual inventory is intentionally not claimed as repository-wide closure.
- [x] Add AST inventory for Queue, Semaphore, Lock, Event and Condition constructors with source line and capacity expression/value; resolve literal module constants where statically available.
- [ ] Resolve instance-derived capacity expressions and document each hot-path queue's owner, producers/consumers, retry, ACK and shutdown semantics.

### P1 — Scanner and feature-state redesign
- [x] Publish deeply immutable, versioned per-symbol market snapshots for scanner feature input capture, including nested depth-event/history payloads.
- [x] Carry immutable snapshot version/event/trace/source-time provenance into position-monitor context and bridge logs without changing exit calculations.
- [x] For trade-driven position updates, require snapshot symbol and last-trade event ID to match the triggering Event; mismatches keep the price update but omit newer order-flow/liquidity context.
- [x] Enforce source-time provenance/alignment for kline-driven updates and non-live composite providers; omit feature context when timestamps are missing, incomplete or newer than the triggering event. Maximum-age policy for older context remains an explicit runtime/product acceptance item and is not inferred.
- [x] Carry the WebSocket snapshot version and matching trace/event identity into scanner candidates and rejection/audit metadata; REST fallback candidates do not claim a live snapshot version.
- [x] Keep live trade/book source-age separate from funding/OI/kline TTL-cache age and expose context-cache p95/oldest age, expired-entry and in-flight metrics.
- [x] Centralize REST recovery per symbol/resource, coalesce concurrent requests and keep REST values out of canonical live state.
- [x] Add content-addressed feature-bundle caching for identical WebSocket snapshots and include previous AMT profile in the cache identity.
- [ ] Add golden replay equivalence for AMT, CVD, OFI, footprint, liquidity, ATR, market structure, MTF, direction and risk.
- [ ] Preserve full recomputation/reconciliation for rolling-window eviction, corrections, sequence gaps and drift.

### P2 — Redis Event Bus
- [x] Remove the redundant post-XREADGROUP sleep.
- [x] Support live-tail creation with pending-entry recovery for existing durable consumer groups.
- [x] Reserve processing capacity for critical live-state consumers while keeping a global concurrency cap.
- [x] Verify serial-consumer retry/ACK ordering and pending-before-live reclaim ordering with real Redis tests.
- [x] Add a deterministic pending-reclaim regression proving the consumer does not fetch another reclaim page before ACKing the current page.
- [x] Verify single-stream FIFO across pending recovery, retry, ACK failure and live-tail ordering with real Redis tests; verify WebSocket reconnect invalidation and depth sequence resynchronization with managed-stream tests.
- [x] Enforce one active fenced owner per stream/group across processes with monotonic lease epochs, exact-epoch capture in handler context, stale-owner rejection at canonical state mutations, and optional group-wide serialization for multi-stream subscriptions. Real-Redis multi-process contention, forced expiry and takeover evidence remain a runtime acceptance gate.
- [x] Expose bounded unread/PEL count and age snapshots; read, semaphore-wait, handler and ACK latency summaries include p50/p95/p99/max, with retry/DLQ counters.

### P3 — Persistence and ClickHouse
- [x] Preserve ACK-after-ClickHouse-flush for canonical market persistence.
- [x] Batch Market OS telemetry and canonical market persistence using existing bounded writers.
- [x] Batch deep order-book delta/checkpoint inserts and drain on graceful shutdown.
- [x] Inventory the principal ClickHouse insert call sites and classify them by durability before moving additional writers.
- [x] Collect read-only server-side Redis commandstats and ClickHouse query/async-flush/part-log/active-merge snapshots; sampled Redis command execution and ClickHouse flush/merge latency are sub-second with zero recorded server-side failures.
- [x] Collect ClickHouse server-side async-insert flush p50/p95/max/failure counts, query-log flush durations, active merge/process state and disk headroom from staging.
- [x] Retain the ClickHouse query ID returned by `AsyncClient.insert()` alongside the AITOS correlation token and per-insert client round-trip timing.
- [x] Implement and unit-test joining client query IDs to `system.asynchronous_insert_log.query_id`, `flush_query_id` and `system.query_log` durations; the `log_comment` token is absent from the observed server query log.
- [ ] Validate the query-ID join against a representative staging insert window and retain the resulting client/server correlation evidence.
- [x] Build a synthetic BTC/LTC mixed trade/depth benchmark sweep across batch sizes and durable async-insert flush windows, with exact row-count verification.
- [x] Add `scripts/replay_clickhouse_capture.py` to replay complete captured BTC/LTC trade/depth/kline events into isolated scratch MergeTree tables, compare durable bulk and async inserts, correlate flush-query IDs, force/measure merges, verify exact row counts and record disk headroom with a configurable safety floor.
- [ ] Run the captured-event replay on staging and retain query/flush/merge/part/disk evidence. The script refuses incomplete captures and never writes production tables.

### P4 — Market-data gateway and state
- [x] Retain bounded ingress, freshness checks, sequence-aware event policy and publication batching in the gateway.
- [x] Isolate critical scanner feed consumers from default/bulk Redis consumers.
- [x] Verify managed order-book reconnect invalidation/reseed before publish, depth sequence-gap resnapshot, reconnect-marker preservation and gateway FIFO across concurrent drain batches in adapter/gateway tests.

- [x] Add bounded reconnect jitter to stream retry backoff and expose the selected delay in telemetry.
- [x] Add per-stream reconnect-to-first-accepted-event recovery timing with bounded p50/p95/max samples to the canonical runtime stream telemetry.
- [x] Add Binance/Bybit/OKX adapter recovery diagnostics; generic JSON WebSocket book streams fail closed after connect/reconnect until a fresh book snapshot arrives, and count sequence-resync successes/failures plus recovery-time percentiles.
- [ ] Collect recovery-time and sequence-resynchronization evidence for every active venue/market adapter under representative exchange conditions. Instrumentation and deterministic reconnect tests are not a substitute for exchange-condition evidence.

### P5 — Calculation equivalence
- [x] Add cache invalidation tests for candle, trade, book and previous AMT profile changes.
- [x] Compare the cached scanner bundle with the pure reference calculation on deterministic fixture data.
- [x] Add one bounded real persisted BTCUSDT trade-tail fixture and assert batch-vs-incremental OrderFlow/CVD replay parity; fixture limitations are documented.
- [ ] Build complete, time-aligned real trade/book/kline replay windows for the full feature and strategy-equivalence suite.
- [x] Compare optimized OrderFlow/CVD with an independent reference on the captured trade tail within numeric tolerances; require exact direction equality for this feature.
- [ ] Extend reference equivalence to AMT, OFI, footprint, liquidity, ATR, market structure, MTF, complete direction gates and risk decisions.
- [x] Verify OrderFlow rolling-window eviction against the independent reference on the captured trade tail.
- [ ] Complete duplicate, late, out-of-order, sequence-gap and correction replay cases across all relevant market-state features.

### P6 — Runtime isolation and acceptance
- [x] Expose scanner process-pool slot wait, compute and round-trip timing.
- [x] Collect a read-only staging baseline for paper CPU/thread usage, cgroup throttling, event-loop lag, Redis timeouts, ClickHouse write latency, and health-endpoint responsiveness; the baseline is on an older image, not the PR image.
- [x] Add stall-triggered faulthandler stack dumps and acceptance parsing of current-thread frames; runtime evidence awaits the approved PR image.
- [ ] Attribute the hot Python thread to an exact function and profile Paper, scanner, Redis, ClickHouse, learning and maintenance CPU/memory/I/O separately.
- [ ] Measure event-loop lag, scheduler delay, Redis RTT vs server execution, ClickHouse insert/merge pressure, WebSocket reconnect and data freshness.
- [ ] Report p50/p95/p99/max with sample count under a representative paper workload.
- [ ] Run exact-head CI and paper-only staging soak with exact immutable image SHA and rollback proof.

## Acceptance gates

- No regression in golden calculation fixtures or discrete trading decisions.
- No stale/sequence-invalid data reaches a decision.
- No durable event is ACKed before its required durable commit.
- Queue saturation and shutdown drops are visible; accepted durable work is drained or remains recoverable.
- Per-symbol state order is preserved.
- Event-loop, scanner, Redis, persistence, ClickHouse and WebSocket metrics have p50/p95/p99/max evidence.
- Exact-head CI is fully green; skipped/unrun workflows are not passes.
- Staging image digest matches the validated commit and a rollback image is available.
- Paper-only soak passes strict runtime/data/latency gates. Live execution is out of scope.

## Implementation updates — 2026-12-08

The following incremental changes were added after the previous audit; they do not close the remaining runtime acceptance gates by themselves.

- `scripts/audit_latency_callgraph.py` now resolves side-effect-free arithmetic expressions used by module-level and `self` queue-capacity assignments (addition, subtraction, multiplication, division, floor division, modulo and unary signs). Regression tests cover computed module and instance capacities. Environment/config-derived capacities remain unresolved until their runtime configuration is observed; the inventory must not substitute a default for an actual runtime value. It also reports paper/live root reachability separately and counts unresolved calls, external I/O candidates, dynamic dispatch candidates and unresolved resource capacities only within the reachable set.
- `scripts/capture_latency_replay.py` now validates that captured trade, depth and kline timestamps are within the requested window, verifies contiguous kline intervals (including calendar-month intervals), and records kline gaps and source-time misalignment as replay blockers.
- Regression coverage was added for kline gaps, out-of-window source rows and calendar-month interval boundaries.
- The four Black formatting issues in the runtime callgraph, replay capture and paper acceptance files were corrected. The next observed formatting workflow then passed Black but failed isort in `tests/test_paper_runtime_acceptance.py` and `tests/test_scanner.py`; both import-order corrections have since been committed. The latest formatting workflow also exposed an isort ordering issue in `tests/test_scanner.py`; its standard-library and local import order has now been corrected. A fresh exact-head CI result is still required.

The remaining unchecked P0–P6 items below stay open until their code, regression tests and required runtime evidence are independently verified. Paper-only staging deployment is authorized by the user, but remains gated on exact-head CI, immutable image digest and rollback preflight. Production deployment and live execution remain out of scope.

### Execution update — 2026-12-08 follow-up

- **F-32 — Recorded kline capture source corrected.** The staging `aitos.market_ohlcv` table has no BTCUSDT/LTCUSDT rows, while `market_event_versions` contains websocket kline payloads with OHLCV, taker-volume, trade-count and closed-candle fields. `scripts/capture_latency_replay.py` now reads closed websocket kline events from the versioned event table rather than assuming the analytical OHLCV projection is populated. The ClickHouse 24.3 query shape was smoke-tested read-only against staging, and the capture unit tests pass. This makes capture possible when source windows are complete; it does not make the current staging history complete.
- **F-33 — Current staging history cannot satisfy full recorded-market replay.** Read-only counts show BTCUSDT has 234,751 persisted trade ticks and 48,210 depth events, but its closed 1m websocket klines are sparse. The longest contiguous closed-kline segment is 273 bars before the depth-event history begins; after depth history starts, the longest contiguous closed-kline segment is only 13 bars. The 273-bar segment has no matching depth events. LTCUSDT has 7,144 trade ticks but only 28 depth events and 28 book snapshots. No time-aligned BTC/LTC trade+book+kline window suitable for full AMT/OFI/footprint/liquidity/ATR/structure/MTF/risk equivalence was found. Partial tails must not be promoted to full replay evidence.
- **F-34 — Latest read-only paper runtime sample remains on an older image.** Staging `aitos-paper` still runs image digest `sha256:a465a2f98a14bfed6d00d65d076ebcb73ecc449c29df87ca0b60fced6562db3e`, not this PR. Two Docker-stat snapshots showed approximately 100–103% CPU and 1,009 MiB / 2 GiB memory. Recent logs showed event-loop scheduling lag around 13.2–13.4 seconds, widespread Redis XREADGROUP/pending-reclaim connection timeouts, ClickHouse connection timeouts, and scanner ingestion stages reporting zero symbols. This is a baseline of the old staging image only; it is not evidence about this PR. No deployment, restart or live execution was performed.
- **F-35 — Latest static call-graph artifact still leaves P0 open.** The regenerated inventory covers 4,344 functions, 2,116 await sites and 4,311 direct edges. Across the paper/live reachable set it reports 209 functions, 15 dynamic-dispatch candidates, 2,724 unresolved calls, 144 external-I/O candidates, 36 resource sites and 5 unresolved resource capacities. These counts require classification and runtime corroboration; they are not a closed runtime dependency inventory.
- **P5 source-capture progress.** The depth warmup alignment correction and versioned-kline source correction are implemented with regression coverage. P5 remains unchecked until a complete time-aligned recorded window is available and numerical plus discrete decision equivalence passes.
- **P0, P1, P2, P3, P4 and P6 acceptance gates remain open.** No staging deployment or live execution is authorized by this plan.

### Execution update — 2026-12-08 source-time and persistence follow-up

- **F-36 — ClickHouse client/server query-ID correlation implemented and unit-tested.** `MarketDataRepository._insert_rows` retains the `AsyncClient.insert()` query ID and client round-trip sample. `insert_server_latency_snapshot()` now joins client query IDs to `system.query_log`, `system.asynchronous_insert_log.query_id`, `flush_query_id` and the flush query's `system.query_log` duration. `tests/data/test_repository_live_persistence.py` contains a deterministic three-query correlation test. The staging correlation window is still required before P3 runtime acceptance.
- **F-37 — Kline-driven position context now fails closed on unaligned or unprovenanced context.** `MarketContext` carries a `source_time_complete` contract. Live-state context marks it complete only when both trade and book source timestamps exist; composite contexts mark it incomplete if any feature-bearing provider lacks source-time provenance. The position bridge parses the triggering kline source time and refuses to pass contextual features when timestamps are absent, incomplete or later than the triggering event. The price update itself remains available. Regression tests cover newer snapshots, unknown composite provenance and valid aligned timestamps. This does not yet establish a maximum-age policy for older context; no threshold was invented.
- **P0/P6 runtime tracing instrumentation is present in code.** `aitos/forensics/runtime_callgraph.py` provides opt-in bounded runtime call-edge capture and `cProfile` output; the paper/live entrypoints can launch through the profiling wrapper. The runtime traces and CPU profiles still need to be collected from the exact PR image under a representative paper workload.
- **Exact-head CI and staging validation remain mandatory.** Connector-created commits have not yet produced a workflow run visible for the new head. No deployment has been performed; staging continues to run its previously deployed image until exact-head CI and immutable-image/rollback preflight are verified.

### Execution update — 2026-12-08 P0 runtime inventory implementation

- **F-38 — Paper/live runtime call-edge tracing now records execution context.** The opt-in `RuntimeCallGraph` captures actual caller/callee edges from the Python runtime, including dynamic callback/factory/DI dispatch that static AST edges cannot resolve. Each edge is attributed to thread ID/name and asyncio task name; edge collection is bounded and the prior Python/thread profiling hooks are restored on shutdown. Both paper and live CLI entrypoints already route through `run_profiled` and accept `AITOS_RUNTIME_CALLGRAPH_PATH`; CPU profiling is independently enabled by `AITOS_CPU_PROFILE_PATH`.
- **F-39 — Runtime queue capacity inventory is implemented.** During an opt-in trace, queue and semaphore constructor arguments are recorded without replacing their types; at shutdown a bounded GC snapshot records live asyncio/stdlib queue capacities, occupancy, semaphore configured capacity/available permits/waiters and best-effort owning attribute candidates. This resolves environment/config-derived values at the point objects are constructed, rather than substituting static defaults. Runtime owner candidates are not considered authoritative when ambiguous; producer/consumer/retry/ACK/shutdown semantics remain source-reviewed.
- **F-40 — Reachable unresolved static calls are now classified per root.** The AST report now emits paper/live-root reachable unresolved call lists with explicit heuristic operation classes for I/O/network, serialization, synchronization, logging, dynamic dispatch or unresolved external/injected calls. Every heuristic carries an explicit low-confidence marker requiring source review; it is not silently promoted to a resolved edge.
- **P0 remains open pending runtime evidence.** These changes complete the tracing and inventory mechanisms, not the runtime discovery itself. A bounded paper-only trace must run on the exact validated immutable PR image with representative market-data traffic. A safe live-entrypoint dry-run with order submission disabled must separately validate live-root edges. The runtime call-edge, CPU profile and queue-resource artifacts must be attached; every reachable edge and capacity must be reconciled with `docs/latency-hot-path-manual-inventory.md`. No production/live trading run is permitted for this audit.


### Execution update — 2026-12-09 captured-workload and venue-recovery instrumentation

- Added `scripts/replay_clickhouse_capture.py`. It requires a complete BTCUSDT+LTCUSDT capture with trade, depth, closed-kline and seed evidence for both symbols; replays the captured payloads in event-time order into uniquely named scratch MergeTree tables; benchmarks durable bulk and async inserts; joins source query IDs to async flush IDs and flush query-log durations; verifies exact rows; measures forced-merge duration/parts and records disk headroom. A configurable free-disk safety floor blocks the run before accepting a low-headroom result. Scratch tables are dropped in a finally block.
- Added replay unit tests for both symbols, all event classes, chronological ordering, partial/incomplete capture rejection and batch-tail accounting.
- Added runtime stream recovery metrics from failure to first accepted WebSocket event, including venue/market identity and bounded p50/p95/max samples.
- Added generic JSON WebSocket adapter recovery metrics for Bybit/OKX-style adapters and bounded per-symbol recovery percentiles for Binance managed order books. Book streams discard deltas until a fresh snapshot is observed after each connection/reconnection; telemetry records snapshot resynchronization success/failure and reconnect recovery latency. Adapter diagnostics are surfaced through the canonical runtime health snapshot.
- Added deterministic tests proving delta frames are not released before a post-reconnect snapshot and that recovery percentiles are populated.
- Added `scripts/collect_venue_recovery_evidence.py` to poll one read-only health endpoint per active venue (Binance, Bybit and OKX), retain time-series snapshots, report per-symbol/per-stream recovery percentiles, and fail closed unless each venue has an observed reconnect recovery and a post-reconnect snapshot resync. Startup snapshots do not count as reconnect evidence.
- Staging execution sequence:
  ```bash
  python scripts/capture_latency_replay.py --start 2026-12-09T08:00:00Z --end 2026-12-09T09:00:00Z --output /tmp/aitos-btc-ltc-capture.json
  CLICKHOUSE_HOST=127.0.0.1 CLICKHOUSE_PORT=8123 python scripts/replay_clickhouse_capture.py --capture /tmp/aitos-btc-ltc-capture.json --allow-ddl --output /tmp/aitos-clickhouse-replay.json
  python scripts/collect_venue_recovery_evidence.py --target binance=https://BINANCE-HEALTH/health --target bybit=https://BYBIT-HEALTH/health --target okx=https://OKX-HEALTH/health --output /tmp/aitos-venue-recovery.json
  ```
  Replace the health URLs with the three paper/staging adapter endpoints. The recovery collector defaults to a 15-minute observation window and requires at least one reconnect and one post-reconnect snapshot resync per venue.
- **Still open:** run the captured replay and query-ID join against a representative staging window; collect actual per-active-adapter exchange reconnect and sequence-resync samples; verify the exact deployed PR image; and retain insert/merge/disk-pressure evidence. The current staging history gaps remain a hard blocker for claiming representative BTC/LTC replay. Do not synthesize or infer missing market events.

### Execution update — staging deployment preflight and acceptance wiring

- **Staging soak outcome wiring corrected.** The staging audit gate and rollback condition previously referenced `steps.staging_soak.outcome`, but the actual step ID is `staging_observation`. Both references now use the declared step ID; a regression test prevents this mismatch from returning.
- **VPS resource budget bounded.** Staging now requires at least 7 GiB RAM and 2 online vCPUs before any deployment mutation. Explicit container ceilings total 6.25 GiB across Redis, ClickHouse, Neo4j, Paper, Learning, archive, retention and storage maintenance, leaving host/Docker/filesystem headroom. Redis is capped at 1 GiB maxmemory with a 1.25 GiB container limit; Neo4j heap and page cache are each 512 MiB.
- **Runtime image identity hardened.** All AITOS runtime services now resolve to the same AITOS_RUNTIME_IMAGE digest. The normalized Compose policy validator rejects worker image drift instead of checking only Paper/Live parity.
- **Paper-only guard coverage extended.** Staging deployment tests assert AITOS_MODE=paper, both live-execution switches disabled, blank Binance credentials, and the simulated paper executor.
- **Still required:** run these changes through exact-head CI; the connector-created commits do not yet have a confirmed CI result. The Python 3.12 native segmentation fault from the prior merge-head run also remains unresolved. No staging deployment has been performed from this branch.

- **Application-owned subscription shutdown hardened.** `shutdown_all()` now delegates to transport `unsubscribe()` when available; otherwise it cancels and awaits the underlying task within the configured grace window. Handles are cleared to make repeated shutdown idempotent. A real InProcessBus regression verifies all three application-owned consumer tasks are complete before shutdown returns. This closes an independent lifecycle race; it does not by itself prove the prior Python 3.12 segmentation fault is fixed.

- **Formatting CI cancellation policy corrected.** The formatting/lint workflow previously used `cancel-in-progress: true`, so every rapid PR update could cancel the active exact-head quality run. It now preserves in-progress validation, and the workflow is included in the concurrency-policy regression matrix.

- **PR validation no longer self-cancels.** Backtest and three-store recovery CI now preserve active runs across branch updates; both were added to the concurrency regression matrix. The two remote VPS diagnostic workflows (Binance transport and order-book forensics) are now manual-dispatch-only, so enabling the staging VPS does not silently start remote probes on every PR update.

- **Staging runtime liveness gap found and guarded.** The currently deployed staging image (`staging-sha-5ca825…`) exposes no independent probe listener: port 8092 refuses connections, while the main 8090 health handler can stall. Its Docker healthcheck only inspected `/proc/1/cmdline`, so it reported `healthy` despite the HTTP endpoints being unresponsive. The current branch already implements the independent thread-backed probe; Compose now checks `http://127.0.0.1:8092/live` for Paper and Live, and regression coverage rejects the old process-only check. The old staging image remains unverified until the new branch is deployed.


### F-41 — Managed trade queue saturation preserves FIFO

- Trade/funding/kline managed streams no longer clear their bounded queue when it fills. They apply producer-side backpressure, preserve event order, and expose overflow count plus backpressure wait count/total/max/p95 telemetry. Queue wait remains measured from original frame admission time, so time spent blocked at the producer boundary remains visible in end-to-end queue age.
- Order-book overflow remains a distinct recovery policy: buffered depth diffs are discarded only with an ordered reconnect/resnapshot marker before the newest diff, because the incremental sequence is no longer trustworthy.
- Regression coverage now asserts that a saturated trade queue delivers every event in FIFO order with zero drops, while order-book saturation emits a resnapshot marker and retains only the newest diff.
- This closes the intentional local trade-queue discard path. It does not prove zero trade loss across a WebSocket disconnect or kernel/library receive-buffer overflow; exchange trade-ID gap detection and recovery remain separate runtime acceptance requirements.

### F-42 — Equal-time AMT trade ordering and OrderFlow replay edge cases

- AMT previously sorted trade inputs by source timestamp only. Exchanges can emit multiple trades with identical millisecond timestamps, so stable-sort behavior could make the opening trade/session state depend on delivery order. AMT now uses `(timestamp, trade_id)` as its canonical order.
- Added a deterministic regression that shuffles equal-timestamp trades and requires the full AMT context and opening price to remain identical.
- Expanded captured-trade OrderFlow replay tests for exact duplicate delivery, conflicting duplicate IDs, late/out-of-order batches, retransmission deduplication, and conflicting replay corrections.
- **Scope limitation:** this closes deterministic ordering cases for AMT and OrderFlow only. It does not close full cross-feature replay equivalence for OFI, footprint, liquidity, ATR, market structure, MTF, direction gates or risk decisions; the P5 acceptance items remain open until those reference comparisons exist on complete aligned trade/book/kline captures.
