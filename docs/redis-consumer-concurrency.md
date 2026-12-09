# Redis consumer concurrency

`REDIS_CONSUMER_CONCURRENCY` controls bounded application-side concurrency for Redis Stream consumers. The production default is 8, with a hard ceiling of 32.

This is intentionally separate from the Redis connection pool (`REDIS_MAX_CONNECTIONS`, currently 256). Increasing the pool does not make a single sequential event handler concurrent.

## Ordering model

The EventBus creates **one stream worker per discovered Redis Stream per EventBus subscription process**. With `max_in_flight=1` (the default), that worker processes one entry at a time and preserves handler completion order for that stream. Different streams may progress concurrently. Stateful per-symbol market-state handlers must keep `max_in_flight=1`; increasing it allows same-stream entries to execute concurrently and is appropriate only for handlers whose writes are append-only/idempotent and do not depend on event order.

Subscriptions explicitly marked `single_active_group=True` use one Redis-backed single-active-process lease shared by every stream subscribed under that logical group on an EventBus instance. Redis consumer groups are technically stream-scoped, but this opt-in group lease prevents related stateful streams (for example, trade and book snapshots) from being split across replicas. Other subscriptions retain per-stream leases and their existing bounded concurrency. `LiveScannerCache` opts both its trade and book subscriptions into this mode. The current stateful opt-ins also cover `CanonicalScannerFeed`, `TradeStatePersistence`, `TradeLifecycle` price/cost routes, `JournalSystem` and its decision journal, `KnowledgeGraphWriter`, `LearningExperienceRecorder`, and `SpotMarketState`. Acquisition atomically increments a monotonic fence counter and writes the lease owner with a TTL. Only the lease holder may run any stream reader in that group; renewal uses compare-and-expire, and release uses compare-and-delete, so a stale process cannot renew or release a successor's lease. A failed renewal cancels every stream worker attached to that group before it can continue processing or ACKing. The lease is deliberately fail-closed: if Redis Lua/eval is unavailable, the group does not start consuming.

The fence is also bound to the handler task. `current_consumer_fence()` exposes `(stream, group, owner, token)` and `assert_current_consumer_fence()` lets stateful handlers check ownership immediately before durable state mutations. The EventBus checks the fence before handler invocation, after handler completion, and before ACK/DLQ transitions. Stateful handlers must still use `max_in_flight=1` to preserve each stream's FIFO order. Ordinary per-stream leases do not serialize tasks inside one process; the opt-in stateful group semaphore does so across all streams in that group. Independent groups remain concurrent.

For opted-in stateful groups, the lease prevents two healthy consumer instances from completing work concurrently across any streams sharing the same logical group name. If a process is paused beyond the lease TTL, its fencing token becomes stale; durable state writers that can be reached by a stale task must call `assert_current_consumer_fence()` immediately before committing. Redis PEL reclaim/retry remains at-least-once and is performed only by the current lease holder. The opt-in stateful group lease also supplies a group-wide handler semaphore that allows only one handler at a time across those streams, so state mutations cannot overlap across trade/book subscriptions. Per-stream FIFO is preserved when `max_in_flight=1`; separate Redis streams still have no shared source sequence, so this guarantees serialized completion in reader scheduling order, not a total source-time ordering between independent stream clocks.

Concurrency is bounded by `REDIS_CONSUMER_CONCURRENCY` with class-reserved and process-wide semaphores. Pending-message reclamation uses the same bound for durable consumers; live-only subscriptions continue to skip pending reclaim.

## Tuning

Start with the default of 8. Before increasing it, compare handler throughput, latency, pending-entry growth, Redis connection usage, and downstream database pressure. Increasing concurrency is useful only when the downstream handler has independent work to execute; it must not be used to hide an overloaded ClickHouse/Neo4j or other shared bottleneck.

For market data, correctness takes priority over raw throughput: an older event must not be allowed to overwrite newer state merely because it completed later.
