# AITOS latency hot-path manual inventory

Scope: manually reviewed hot-path boundaries and their queue/ACK semantics for the latency redesign. This supplements `scripts/audit_latency_callgraph.py`; it does not claim to resolve all dynamic calls in the repository. Function names below are fully qualified within their source module.

## Classification

- **Critical synchronous** — must remain short and non-blocking on the event-loop thread.
- **Critical async** — required for market-state continuity or the next trading decision; awaits I/O or bounded coordination.
- **Durable async** — required to complete a durable write/ACK contract; may run outside the decision thread, but cannot be discarded.
- **Optional async** — research, diagnostics or best-effort acceleration; must not block the authoritative path.

## WebSocket through decision path

| Boundary / function | Class | Owner and operation | Backpressure / failure / ordering contract |
|---|---|---|---|
| `aitos.exchange.connect_raw_dynamic.connect_raw_dynamic` | Critical async | Exchange adapter owns WebSocket connection, subscription changes, decode and receive timestamps | Reconnect loop owns retry/backoff; stream close/reconnect is surfaced to managed stream consumers. Network wait is async; decode/normalization cost must be measured separately. |
| `aitos.exchange.managed_streams.ManagedStreamSet._run` | Critical async | One managed producer owns the bounded raw-frame queue (`MANAGED_STREAM_QUEUE_SIZE`) | Queue depth/wait/overflow are measured. Order-book reconnect marker clears pre-reconnect buffered diffs and is preserved in order; overflow must not silently bridge sequence continuity. |
| `aitos.exchange.managed_streams.ManagedOrderBookStream._bootstrap_book` / `__anext__` | Critical async | Managed order-book stream owns REST bootstrap, diff bridge, sequence validation and resynchronization | Reconnect/gap invalidates the book and requires authoritative REST reseed before publishing subsequent deltas. |
| `aitos.market_data.gateway.MarketDataGateway.accept` / `_accept_latest` | Critical synchronous | Gateway is the single bounded in-process admission point; default queue capacity 8,192 | No blocking await on ingress. Replace/coalesce only replaceable ticker/trade data; never evict an older sequence-critical book event. Rejecting a book delta degrades state and requires resynchronization. |
| `aitos.market_data.gateway.MarketDataGateway.drain_once` / `_drain_once_locked` | Critical async | Gateway drain lock serializes publication batches | Preserve FIFO across concurrent drain callers; failed publish batch is requeued ahead of newer events. Publish latency is distinct from queue wait and batch-fill delay. |
| `aitos.market_data.bus.MarketDataBus.publish` / `publish_many` | Critical async | Canonical semantic bus serializes MarketEvent and writes Redis Streams | Redis acceptance is the durable transport boundary; local dispatch is only acceleration. Do not ACK source events based only on local fast-path delivery. |
| `aitos.market_data.bus.MarketDataBus._queue_local_dispatch` / `_run_local_dispatch_worker` | Optional async | Local fast-path queue capacity 4,096; one in-process worker | Queue full/error increments skipped/error counters; durable Redis consumer is fallback. Shutdown drains for a bounded grace period. |
| `aitos.market_data.scanner_feed.CanonicalScannerFeed._on_trade` / `_on_book` | Critical async | Canonical scanner feed forwards normalized events to the live state owner | Source freshness and event identity must be retained; feed shutdown waits/cancels owned subscriptions. |
| `aitos.intelligence.live_scanner.LiveScannerCache._on_trade_event_impl` / `_on_book_event_impl` | Critical synchronous state mutation (called through async handlers) | Per-symbol live state owner updates trade/order-book/flow state and versioned immutable snapshots | Single event-loop owner serializes state mutation. Duplicate, stale and sequence-invalid events are rejected; snapshot includes source/receive timestamps and trace/event IDs. |
| `aitos.intelligence.scanner.OpportunityScanner.scan_symbol` / `_compute_feature_bundle` | Critical async | Scanner consumes a coherent live snapshot and cached slow context; CPU bundle is offloaded through bounded scanner CPU slots | Snapshot cache key includes relevant feature inputs. REST fallback does not masquerade as live state. CPU slot wait, compute and round-trip are separate metrics. |
| `aitos.trading.market_context.LiveStateContextProvider.get_context` / `handle_position_market_event` | Critical synchronous context capture + critical async lifecycle update | Position monitor reads immutable per-symbol snapshot and supplies order-flow/liquidity context to `TradeLifecycle.update_price` | Trade-driven updates require matching symbol and last-trade Event ID. Kline-driven updates require complete source-time provenance and reject feature context newer than the triggering kline; missing/unknown provenance omits contextual features while retaining the price update. Maximum-age policy for older context remains intentionally unspecified pending evidence. |

## Durable and optional consumers

| Boundary / function | Class | Queue / owner | Backpressure, retry, ACK and shutdown semantics |
|---|---|---|---|
| `aitos.eventbus.consumer_concurrency._consume_loop` / `_process_message` | Critical async transport; handler class determines durability | Per-stream consumer task; process-wide and critical/default reserved semaphores; Redis lease manager keyed by stream/group | A Redis lease with a monotonic fencing epoch elects one active owner per stream/group across processes. Each handler captures its lease epoch and validates it before fenced state mutations; lease loss cancels in-flight stream workers. Single-active-group mode shares one lease and serial handler semaphore across streams when explicitly requested. Real-Redis multi-process failover/ordering tests remain required before scaling stateful groups. |
| `aitos.market_data.persistence_sink.CanonicalMarketDataPersistenceSink._persist_before_ack` / `_worker` / `_persist_batch` | Durable async | Bounded queue capacity 10,000; worker batches by event type | Redis handler waits for each event's completion future. Queue full or write failure raises to the handler, so source event is not ACKed. ACK follows successful required ClickHouse writes. Graceful shutdown drains the writer; timeout/drop counters are exposed. |
| `aitos.market_data.deep_orderbook_collector.DeepOrderBookCollector._produce` / `_write` | Durable async | Bounded queue capacity 20,000; homogeneous table batches up to configured batch size (default 250) | Failed table group retries independently; already committed groups are not replayed. Stop drains within configured shutdown timeout and counts any remaining drops. |
| `aitos.intelligence.scanner.OpportunityScanner._record_funnel` / `_run_funnel_persistence` | Authoritative ledger: durable async; optional funnel projection: optional async | Funnel projection queue capacity 4,096; SQLite work moved to thread | The authoritative decision-outcome ledger is still awaited before returning; only the secondary directional-funnel projection is queued. Queue occupancy, wait, processing and errors are exposed. |
| `aitos.intelligence.scanner.OpportunityScanner._evaluate_adl_shadow` and research/learning consumers | Optional async | Separate Redis consumer groups / bounded background workers | Must not occupy reserved critical consumer capacity or delay market-state updates; durable learning writes retain their own retry/commit contract. |

## Known synchronization/resource inventory

| Resource | Capacity / scope | Owner and producer → consumer | Contract |
|---|---|---|---|
| Managed raw WebSocket queue | `MANAGED_STREAM_QUEUE_SIZE` (source constant; AST report resolves the literal) | `ManagedStreamSet._run` → `ManagedStreamSet.__anext__` | Bounded; overflow and queue wait counted; reconnect marker preserves order-book invalidation. |
| Gateway queue | 8,192 default | Adapter callbacks → gateway drain worker(s) | Bounded indexed deque; replace only replaceable events; sequence-critical events are not silently evicted. |
| MarketDataBus local dispatch | 4,096 | Redis-accepted publisher → local dispatch worker | Best effort; queue overflow falls back to Redis durable consumer. |
| Canonical persistence queue | 10,000 default | Redis market-data handler → persistence worker | Durable completion future gates ACK; full queue rejects source handler for retry. |
| Deep order-book queue | 20,000 default | Exchange delta producer → ClickHouse batch writer | Durable retries, table-isolated commits, bounded drain at shutdown. |
| Scanner candidate semaphore | `min(expensive_analysis_concurrency, cpu_worker_budget)` | Candidate batch scheduler → per-symbol scan tasks | Bounds expensive scan fan-out; wait latency is measured. |
| Scanner CPU process slots | `_SCANNER_CPU_WORKERS` from runtime budget | Scanner feature bundle → process executor | Bounded process work; slot wait, compute and round-trip measured. |
| Scanner funnel projection queue | 4,096 | Decision callback → SQLite projection worker | Secondary projection only; bounded wait and errors exposed. |
| Redis consumer semaphores | Process-wide cap plus critical/default reserved budgets | All Redis consumer tasks → handlers | Critical reservation prevents bulk consumers taking every slot; this is per-process only. |
| Scanner feature-cache locks | Per-symbol `asyncio.Lock` | Concurrent scan requests → feature-bundle calculation | Coalesces duplicate same-symbol work; lock map cardinality/eviction still needs runtime churn measurement. |

## Explicitly unresolved

1. AST inventory still has tens of thousands of unresolved call expressions. Dynamic dispatch, callbacks, decorators, monkey-patching, factories and dependency injection need root-specific review; this table is not a claim that every operation is classified.
2. Redis consumer concurrency now uses a Redis-backed single-active lease and monotonic fencing epoch per stream/group. The handler captures its exact epoch so a stale task cannot adopt a successor token; live-state writers validate that captured epoch before mutation. The protocol is covered by deterministic lease-loss/fencing regressions, but real-Redis multi-process contention, forced lease expiry and successor takeover still require runtime evidence before horizontal scaling.
3. Queue capacities above are source defaults. Runtime occupancy, oldest age, producer/consumer rates, retry pressure, memory cost and shutdown recovery must be sampled under a representative workload before changing limits.
4. The currently running staging paper image is older than this PR and has severe event-loop lag and stale persisted market data. It cannot validate this inventory or a PR-image soak.
5. Captured real exchange events with continuous trade/book/kline coverage are not yet available as a contiguous golden replay. Synthetic fixtures and CI benchmark payloads are not production-equivalence evidence.


## Runtime evidence instrumentation (P0 follow-up)

The paper and live CLI entrypoints call `aitos.forensics.runtime_callgraph.run_profiled`. Enable it for a bounded acceptance run with:

- `AITOS_RUNTIME_CALLGRAPH_PATH=/artifacts/paper-runtime-callgraph.json`
- `AITOS_CPU_PROFILE_PATH=/artifacts/paper-runtime.prof`

Use corresponding `live-runtime` filenames only in an explicitly approved non-trading/dry-run harness; do not enable live order submission to collect a call graph. The call-edge artifact records caller/callee, thread identity and asyncio task name, and is bounded by a maximum unique-edge count. The CPU profile is a separate cProfile artifact. Both are opt-in because profiling changes runtime overhead.

At trace shutdown the resource snapshot records live asyncio/stdlib queue and synchronization objects, actual configured queue maxsize and semaphore constructor capacity, current queue size/available permits/waiters, and best-effort owner-attribute candidates. The owner candidate is not treated as authoritative if no direct owning attribute can be proven. Constructor instrumentation is restored at trace shutdown. It does not infer producers, consumers, retry/ACK or shutdown policy from object identity; those contracts remain source-reviewed in the tables above.

The AST report now emits paper/live-root reachable unresolved calls with heuristic operation classes (I/O/network, serialization, synchronization, logging, dynamic dispatch or unresolved external/injected). Every heuristic label includes `classification_confidence=name_heuristic_requires_source_review`; this is triage, not proof. The runtime edge artifact is the evidence used to resolve actual callback/factory/DI dispatch under the selected workload.

## P0 closure protocol

1. Run the static inventory on the exact tested commit and retain the JSON artifact.
2. Run a bounded paper-only trace on the exact immutable image, with representative market-data traffic; retain runtime call edges, CPU profile and runtime resource snapshot.
3. Join runtime edges back to the static report. Every reachable runtime edge absent from static direct edges must be classified by source review. Every reachable unresolved call must be either resolved by observed runtime edges or explicitly documented as a non-hot-path/dead/optional path with evidence.
4. Compare the runtime resource snapshot with this queue table and runtime configuration. Every hot-path queue/semaphore must have a concrete capacity, owner, producer, consumer, backpressure, retry, ACK and shutdown contract. Any owner candidate ambiguity remains open.
5. Repeat in a safe live-entrypoint dry-run harness with order submission disabled. A production/live trading run is not an acceptable P0 discovery method.
6. P0 is closed only when the paper and safe live-entrypoint traces have no unexplained hot-path call edges or resource capacities, and all evidence artifacts are attached to the PR.


## Complete source-level inventory of the 11 in-package queue sites

This table expands the previously summarized queue list. Capacities are constructor/config values from source; the opt-in runtime resource snapshot must confirm the actual instantiated value and owner for each exercised site.

| Queue site / configured capacity | Producer → consumer / owner | Backpressure, retry and durability | Shutdown |
|---|---|---|---|
| `aitos.exchange.managed_streams.ManagedStreamSet._queue` / 20,000 | Managed WebSocket pump → `ManagedStreamSet.__anext__`; owned by one ManagedStreamSet | Bounded raw-frame ingress; overflow counted and reconnect/order-book invalidation preserved; network source reconnects, no Redis ACK at this local queue | Managed stream closes producer and wakes/cancels consumer; queued frames are transient and are not a durable archive |
| `aitos.exchange.binance.BinanceExchange` bootstrap queue / 5,000 | Raw depth-stream producer → bootstrap/reconstruction loop; scoped to one bootstrap call | `put_nowait`; on full, queued diffs are cleared and latest diff retained; book is seeded from REST and sequence bridge validated, so dropped pre-seed diffs are not treated as durable | Producer task cancelled/gathered on exit; queue is local to bootstrap |
| `aitos.data.ingestion_legacy` trade-stream queue / 10,000 | Exchange trade-stream producer → serial batch reader / `_process_trade_batch` | Producer awaits bounded `put` (backpressure, not drop); consumer batches up to 64 or 10 ms and preserves wire order; on idle/error reconnect, recent-trade REST recovery is attempted; this is transient, not a Redis durable ACK boundary | Producer is cancelled/gathered on idle, error or cancellation; remaining in-memory queue is discarded and recovery covers recent trades |
| `aitos.data.ingestion_legacy` trade-persistence queue / 50,000 | No producer call site found in the current source; compatibility worker `_run_trade_persistence` is the consumer | The worker awaits queue items and publishes to the event bus under a 16-slot sink semaphore. Since repository search finds no enqueue site, this is currently an inactive/dead queue, not an active durable path; do not count it as active capacity or infer ACK guarantees | The legacy worker task is cancelled with its owner; no producer-owned accepted items were found. Keep under static regression search until removed or reconnected |
| `aitos.market_data.backpressure.BoundedMarketQueue._queue` / constructor capacity (gateway default 8,192) | Adapter callbacks → gateway drain/publish worker; wrapper owns indexed deque and coalescing index | Nonblocking put; only replaceable keyed items can be coalesced/evicted; sequence-critical book events are rejected and force resynchronization; failed publish is requeued at front. Durability is delegated to Redis publish, not the in-memory queue | Gateway drain stops under ownership and reports/reconciles rejected or remaining events; no local queue item is itself a durable ACK |
| `aitos.market_data.bus.MarketDataBus._local_dispatch_queue` / 4,096 | Redis-accepted publisher → one local dispatch worker | Best-effort acceleration only; full/error increments skipped/error counters and durable Redis consumer remains fallback; no ACK is issued on behalf of Redis from local dispatch | Worker drains for bounded grace and reports remaining/skipped work |
| `aitos.eventbus.inprocess_bus.InProcessBus.subscribe` per-subscription queue / configured `queue_limit` (default 1,024) | `InProcessBus.publish` → each subscription's serial consumer task | Bounded `await put` propagates backpressure to publisher; consumer batches up to `max_in_flight`, calls handler and `task_done`; this bus is process-local and not durable/Redis-ACKed | Bus shutdown waits for subscription queue joins up to grace period, then closes/cancels subscriptions |
| `aitos.market_data.persistence_sink.CanonicalMarketDataPersistenceSink._queue` / 10,000 default | Redis market-data handler → persistence worker(s) | Per-event completion future; queue full/write failure fails handler so Redis source remains pending; batch retry; source ACK only after required ClickHouse durable flush completes | Stop rejects new admission and drains writer(s) within configured timeout; timeout/drop telemetry retained |
| `aitos.market_data.deep_orderbook_collector.DeepOrderBookCollector._queue` / 20,000 default | Adapter delta producer → homogeneous ClickHouse batch writer | Bounded admission; delta/checkpoint table groups retry independently; accepted events are durable work and failures are not silently ACKed | Stop drains within configured timeout; remaining drops are counted |
| `aitos.intelligence.scanner.OpportunityScanner._funnel_queue` / 4,096 | Decision callback → ordered SQLite projection worker | Optional directional-funnel projection only; queue full/error is visible and does not replace the awaited authoritative decision-outcome ledger | Graceful bounded drain; projection loss is observable and does not weaken authoritative ledger |
| `aitos.markets.shadow_consumer.CrossMarketShadowConsumer._queue` / 2,048 default (runtime constructor configurable) | Market-event subscriptions → shadow analytics worker | `put_nowait`; stale/overload events rejected and counted; processing exceptions isolated from market-data/trading; optional shadow analytics, no trading-path ACK | Cancels subscriptions, optionally drains via `queue.join`, or explicitly discards/counts queued work when drain=false |

The source-level 11-site count includes the currently inactive 50,000-entry legacy trade-persistence queue. It must remain explicitly labelled inactive until a producer is added or the dead queue/worker is removed. Runtime inventory must report actual queue instances, not merely source constructor sites; the same class may create multiple per-symbol/per-subscription instances.


## P0 capacity-expression resolution

The static inventory's five root-reachable unresolved capacity expressions have now been source-reviewed against constructor defaults, the tuning model, the staging container environment, and the call sites. These are source/configuration values; the runtime profiler must still confirm which objects were actually instantiated and their observed occupancy.

| Resource site | Source expression / constructor default | Effective staging value | Runtime status |
|---|---|---:|---|
| `OnDemandHistoricalIntelligence._semaphore` | `HistoricalIntelligenceConfig.max_concurrency`, default `2`; `StagedScanner` constructs the config without an override | `2` | Lazy service; actual instance/occupancy still needs runtime trace |
| `HigherTimeframeCandleCache._semaphore` | `ScannerTuning.htf_fetch_concurrency`, default `4`; no staging env override found | `4` | Constructed by `OpportunityScanner`; runtime occupancy still needs trace |
| `OpportunityScanner._analysis_semaphore` | `min(analysis.expensive_analysis_concurrency, hardware.cpu_worker_budget)` | `min(1, 1) = 1` | Staging container explicitly sets both tuning values to `1` |
| `DeepOrderBookCollector._queue` | Constructor default `queue_capacity=20000`; ingestion call site does not override | `20000` if enabled | Not instantiated in staging: `AITOS_ENABLE_DEEP_HISTORY` is unset and defaults to false |
| `CanonicalMarketDataPersistenceSink._queue` | Constructor default `queue_capacity=10000`; ingestion call site does not override | `10000` | Persistence sink is wired by ingestion when the ClickHouse repository is present; runtime object/occupancy still needs trace |

Additional effective settings observed in the existing staging paper container (read-only inspection): `AITOS_MODE=paper`, tuning profile defaults to `balanced`, `AITOS_TUNING_ANALYSIS_EXPENSIVE_ANALYSIS_CONCURRENCY=1`, `AITOS_TUNING_HARDWARE_CPU_WORKER_BUDGET=1`; no override was present for `HTF_FETCH_CONCURRENCY` or deep-history enablement. These observations describe the old staging image's environment and must be rechecked against the exact PR image after deployment.

The callgraph audit now resolves queue capacities supplied through constructor parameter defaults (for example `queue_capacity=20000`) rather than reporting them as unknown names. Instance-derived expressions that depend on injected tuning/configuration remain explicitly unresolved until the runtime snapshot confirms their concrete values.
