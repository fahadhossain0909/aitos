# Latency Remediation and Acceptance Report (2026-12-22)

Base commit: `9fa17b19` (`main`, `fahadhossain0909/aitos`) in an isolated
worktree. Paper mode only; no live orders or credentials were used.

## Method

- Immutable image built from the checkout (`aitos-audit:9fa17b1`).
- Documented local paper stack (`docker compose`, service `aitos-paper`).
- 11 one-minute samples per soak (10 minutes): `/health`, `/metrics`, Redis
  `INFO`/stream state, `docker stats`, ClickHouse `system.query_log`, host
  load/memory and per-thread CPU.
- 20-second `py-spy record --gil` profile on the baseline.
- Baseline soak and a post-change soak were compared with
  `compare_soaks.py`; the post-change soak was repeated after clearing
  `stream:market.*` so both runs started without inherited backlog.

## Changes

### Phase 1 - ticker amplification and freeze cost

- `aitos/core/immutable.py`: exact-type fast paths in `freeze_value`,
  `FrozenDict.__init__` and `FrozenList.__init__`; scalars no longer run ABC
  `Mapping` checks. Measured: ticker freeze 19.0us -> 4.7us p50, 100-level book
  freeze 601us -> 188us p50.
- `aitos/market_data/auxiliary_runtime.py`: all-market tickers are delivered to
  an in-process snapshot handler; only symbols durable consumers need are
  accepted into the gateway (`ticker_routing` in the runtime snapshot).
- `aitos/intelligence/universe_market_context.py`: HMIE state is authoritative
  in memory; Redis is mirrored by a batched pipeline flush (default 1s), with a
  bounded pending set. The per-ticker `HSET` round-trip is gone.
- `aitos/data/ingestion.py`: wires HMIE in-process and restricts Redis ticker
  publication to `DEEP_HISTORICAL_SYMBOLS`.

### Phase 2 - bounded, truthful streams

- `aitos/eventbus/redis_bus.py`: `queue_pressure_snapshot()` now reports
  `oldest_available_age_seconds`, `trimmed_ahead_groups` and `trimmed_streams`
  by comparing the oldest remaining entry with each group cursor, so a capped
  stream cannot silently discard undelivered entries while reporting a
  constant lag.
- `queue_lag_seconds()` serves a 2-second cached sample; it was re-querying up
  to 8 groups with XINFO/XRANGE/XPENDING on the trading loop per scanner batch.

### Phase 3 - persistence

- `aitos/market_data/persistence_sink.py`: independent table writes for one
  batch run concurrently (`asyncio.gather`), each table still serialized by
  its own insert lock, and every write completes before the durable
  completion futures resolve (ACK after durability is preserved). Queue-depth
  telemetry is recorded once per batch instead of once per event.

### Phase 4 - observability and health

- `aitos/logging_setup.py`: JSON formatting and stdout writes run on a
  `QueueListener` thread; the event loop only enqueues records.
- `aitos/health_server.py`: routine module health at DEBUG (WARNING on
  degradation transitions and at most once a minute while persistent),
  per-request health logging at DEBUG, and a 2s `/metrics` cache.
- `aitos/forensics/pipeline_stage_telemetry.py`,
  `runtime_contention_telemetry.py`, `end_to_end_telemetry.py`: repeated
  websocket/event-loop lag warnings are throttled per key with a suppressed
  count.
- `aitos/forensics/data_flow_registry.py`: one clock read per trace sample.

### Phase 5 - scanner

- `aitos/intelligence/scanner.py`: the spawn-based CPU process pool is warmed
  during `initialize()` via the existing `warm_scanner_cpu_executor()` (it was
  previously only called by tests), so first scans no longer pay spawn/import
  cost against the 5s analysis deadline. The timeout and stale-book policies
  were intentionally not relaxed.

## Measured results (10-minute soak, baseline -> fixed)

| Metric | Baseline | Fixed |
| --- | --- | --- |
| E2E event-loop max lag | 27,283 ms | 1,654 ms |
| Publisher total p95 / max | 1,402 / 30,895 ms | 850 / 3,332 ms |
| Publisher Redis p95 | 1,328 ms | 834 ms |
| Consumer handler p95 / max | 1,050 / 7,090 ms | 409 / 2,422 ms |
| Consumer semaphore p95 / max | 1,337 / 7,084 ms | 688 / 1,995 ms |
| Consumer ACK p95 / max | 682 / 3,419 ms | 338 / 1,604 ms |
| Canonical gateway state | degraded | connected |
| Canonical queue wait p50 / p95 | 223 / 4,106 ms | 89 / 598 ms |
| Auxiliary queue wait p50 / p95 | 715 / 2,223 ms | 97 / 1,418 ms |
| Auxiliary queue depth | 180 | 34 |
| Persistence batch write p50 / max | 652 / 47,082 ms | 353 / 5,972 ms |
| Persistence durable p95 / max | 3,007 / 47,228 ms | 2,369 / 6,121 ms |
| Persistence events processed | 1,162 | 1,932 |
| Scanner completed / timeouts | 7 / 8 | 10 / 6 |
| Scanner execution p50 / p95 | 5,254 / 6,536 ms | 4,071 / 5,619 ms |
| HMIE ticker events (10 min) | 717 | 233,949 (0 errors) |
| Paper memory | 756 MiB | 634 MiB |

## Acceptance gates

Met: no ticker backlog (ticker stream now carries only tracked symbols;
`114 -> 994` entries with persistence lag `9`), HMIE reflects the market at full
rate, persistence max latency below 10s, canonical gateway connected, scanner
timeouts reduced and p95 below the 5s deadline only partially (5.6s > 5s).

Not met:

- Main-thread CPU remains ~92% of one core; paper CPU rose to p50 138% /
  max 193% because the scanner now advances and expands trade subscriptions.
- `market.trade` and `market.book.snapshot` still reach their caps. Trade
  consumers read ~41k entries each in 10 minutes but ingress is higher once
  TOP_50 tracking is active. Durable consumers can still fall behind during
  scanner expansion.
- `/health` returned 503 in 4 of 11 soak samples (fail-closed probes timing
  out under overload); health HTTP p95 rose from 364 ms to 1,133 ms.

## Remaining risks and limits

- The baseline soak inherited stream backlog from earlier runs and could not
  be repeated from a clean stream state without rebuilding the baseline image;
  the comparison is directional, supported by unit-level and structural
  evidence (freeze benchmarks, profile attribution).
- Per-symbol fan-out for trade/book channels is the next bottleneck: the same
  entry is decoded and frozen independently by each consumer group. Filtering
  before decode requires a symbol-aware envelope or per-symbol topics.
- ClickHouse server execution stayed short (~20-40 ms average); client-side
  waits were dominated by event-loop scheduling, so ClickHouse tuning remains
  secondary.
- Book-snapshot entries are large (~36 KB each), so a capped stream is also a
  memory and replay-cost concern.

## Test evidence

- Targeted suites (market_data, intelligence, forensics, core, eventbus
  pressure, persistence, health): pass.
- Full suite with mainnet environment overrides: 3917 passed, 63 skipped,
  13 failed. Of the failures, 8 are `tests/test_app_wiring.py` cases that fail
  identically on the pristine commit, and 5 are integration tests that require
  live Redis/Neo4j/ClickHouse services. No new non-integration failure.
- Known pre-existing flakes under host load: multiprocess SQLite reservation
  test and sleep-based runtime restart test.

## Addendum - CPU-aware scheduling and Redis durability visibility (2026-12-23)

Continuation work on the same PR branch. See also
`engineering/CPU_LATENCY_BASELINE.md`,
`engineering/CPU_AWARE_SCHEDULER_DESIGN.md`,
`engineering/CPU_SCALING_BENCHMARKS.md` and
`engineering/STAGING_READINESS_REPORT.md`.

### Implemented

- `aitos/compute/cpu_allocation.py`: effective-capacity allocation with a
  loop reserve, bounded scanner/background worker counts and per-class worker
  limits. `scanner_cpu` now sizes its process pool from cgroup quota/affinity
  instead of `os.cpu_count()`, and the adaptive gates start at those bounds.
- `resource_governor.detect_cpu_throttling()`: cgroup v1/v2 CPU throttling
  counters; exported with the allocation in scanner health.
- EventBus health now reports Redis AOF/RDB/loading status and degrades when
  persistence is failing; `queue_lag_seconds()` returns unknown (and counts
  the event) when a capped stream discarded unread entries instead of
  reporting a zero backlog.
- HMIE defers ticker JSON serialization to the 1 Hz Redis flush; the log queue
  is bounded (100k records) with a dropped-record counter.
- `benchmarks/cpu_scaling_benchmark.py`: CPU-bound kernel scales 2.4x/4.4x at
  2/4 workers; scanner feature bundle is serialization-bound and the pool's
  value is event-loop protection, not raw throughput.

### Retry deduplication and Redis consumer fan-out follow-up

- The canonical persistence sink now derives stable per-table retry tokens from
  source event IDs and passes them through to ClickHouse async inserts. The
  repository enables `async_insert_deduplicate` and per-chunk
  `insert_deduplication_token` settings when a token is supplied.
- Freshly created legacy market tables (`trade_ticks`, `depth_events`,
  `order_book_snapshots`) now request a bounded
  `non_replicated_deduplication_window = 10000`. `CREATE TABLE IF NOT EXISTS`
  does not retrofit an existing table. Existing staging tables must be checked
  with `SHOW CREATE TABLE` and require an explicitly approved ALTER/migration
  before this protection can be relied on there.
- This is bounded, best-effort retry deduplication, not crash-safe exactly-once:
  the server window can expire, and a retried event can be coalesced into a
  different batch (therefore a different token). Canonical
  `market_event_versions` uses `ReplacingMergeTree(event_revision)` keyed by
  instrument/event ID, but physical duplicates may remain until merges and
  readers requiring uniqueness must use an appropriate FINAL/versioned view.
  A durable event-level ledger or migration to event-keyed deduplicating
  projections is still required for a full guarantee.
- Redis consumer fan-out now reuses a TTL-/size-bounded decoded event cache
  across consumer groups while returning isolated payload copies. It avoids
  repeated JSON parsing/Event construction, but deep-copy cost remains and
  no handler execution or ACK is shared. Consumer batches remain bounded by
  `CONSUMER_BATCH_SIZE` and each handler's configured `max_in_flight`. Pending
  reclaim now shares that same global batch budget across wildcard streams and
  rotates the first stream inspected to reduce starvation by a perpetually busy
  symbol; XAUTOCLAIM receives only the remaining budget, avoiding over-claiming
  entries that cannot be handled in the current pass.
- No live schema migration, Redis mutation, or VPS deployment was performed.

### Historical findings - status after the 2026-12-24 follow-up

- The Market OS persistence ACK path has since been changed to wait for the
  corresponding ClickHouse flush. The earlier statement that it ACKed before
  durability is superseded. The separate canonical market-data persistence
  sink also waits for durable completion, but a partially successful multi-table
  batch can still be retried as a whole and duplicate rows.
- Per-table insert locks still serialize writes to the same table. Independent
  tables in one batch run concurrently; same-table async-insert coalescing and
  part-count impact still need measurement before changing this ordering.
- The local scanner-cache dispatch path and Redis consumers still both exist.
  Whether a given event is duplicated depends on the subscriber wiring; do not
  remove either path until runtime traces prove which consumers receive both.
- Health/metrics caching and log throttling reduce repeated work, but the
  health payload remains large and overload probe cost is still measurable.
- Staging remains NO-GO: Redis AOF corruption, non-durable tmpfs data paths and
  missing verified backup/restore evidence are independent blockers.

## Follow-up - persistence ACK and bounded-memory hardening (2026-12-24)

- `MarketOSPersistence` now keeps each Redis handler pending until the corresponding ClickHouse insert returns successfully. Failed or cancelled flushes put the exact rows, event IDs and waiter objects back at the front of that table's buffer; per-table flush locks preserve order.
- Same-process redelivery reuses a pending waiter or is suppressed by a bounded 100,000-ID per-table cache after a successful insert. This is deliberately **not** described as crash-safe exactly-once delivery.
- Per-table capacity now counts both buffered and in-flight rows. When the combined count reaches the configured limit, the handler fails so Redis retains the event for retry. Health exposes buffered plus in-flight counts by table.
- Regression coverage includes ACK-after-flush, failed-flush redelivery, cancellation/requeue, per-table serialization, successful redelivery suppression, outage backpressure and in-flight capacity.

### Still not proven / blocked

- A process crash after ClickHouse accepted an insert but before Redis ACK can still cause duplicate rows on redelivery. The current Market OS tables use `MergeTree`; the process-local cache cannot close that crash window. A durable deduplication design needs an explicitly reviewed ClickHouse engine/settings migration or a new canonical projection with query semantics and backfill/rollback plan. No production/staging schema was changed.
- Market-data trade/book stream caps and per-consumer decode/freeze fan-out remain measured bottlenecks; no symbol-aware routing redesign has been accepted or validated yet.
- The 10-minute soak still showed main-thread CPU near 92% of one core and `/health` 503 in 4/11 samples under overload. The latter is fail-closed readiness evidence, not a reason to weaken health checks. `/live` is the liveness endpoint.
- The documented 10-minute results are local paper-stack measurements, not proof for the current VPS image. No deployment or VPS mutation was performed as part of this follow-up.


## Follow-up - durable inbox foundation and fan-out acceptance (2026-12-24)

### Added to PR #285

- PostgreSQL migration 8 adds an append-only-identity inbox keyed by `(stream_key, consumer_group, entry_id)` with a second uniqueness constraint on `(stream_key, consumer_group, event_id)`. Conflicting identity reuse or payload mutation fails closed.
- Batch headers and ordered batch-item membership are stored transactionally; the batch is not reconstructed from a retry's current in-memory grouping.
- Batch claims carry an owner, monotonic fence and expiry. A successor can reclaim an expired batch with a higher fence; stale owners cannot mark the batch projected. The integration test exercises caller-ACK loss, process adapter restart, duplicate publication, fixed batch membership and two concurrent takeover contenders.
- EventBus health now reports separate decode and isolated-handler-copy latency distributions in addition to shared-cache hit/miss counters. The paper runtime acceptance evaluator can require measured cache hits, decode/copy samples, and scanner symbol-execution p50/p95/p99/max against the configured 5-second analysis deadline. The paper audit invokes the shared-decode requirement.

### Explicitly not accepted yet

- The PostgreSQL inbox APIs are a durable foundation, **not yet wired into** `CanonicalMarketDataPersistenceSink` or the Redis delivery context. Therefore they do not yet close the live crash window and must not be described as end-to-end crash-safe exactly-once.
- The ClickHouse projector still needs to consume persisted batch membership, use the PostgreSQL fence for takeover, and mark completion only after every required projection succeeds. Canonical logical reads must deduplicate by event identity while allowing physical ClickHouse duplicates to remain.
- Runtime acceptance still requires a reproducible CI paper-mode soak with resource samples (including container CPU), queue-depth trend, Redis RTT, durable persistence latency and HTTP health over the complete window. The existing staging audit is not a substitute for this CI soak.
- No PostgreSQL migration was executed against a deployed database; no Redis mutation, ClickHouse mutation, VPS deployment or live order was performed.
