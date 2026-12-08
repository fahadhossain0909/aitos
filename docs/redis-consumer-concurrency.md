# Redis consumer concurrency

`REDIS_CONSUMER_CONCURRENCY` controls bounded application-side concurrency for Redis Stream consumers. The production default is 8, with a hard ceiling of 32.

This is intentionally separate from the Redis connection pool (`REDIS_MAX_CONNECTIONS`, currently 256). Increasing the pool does not make a single sequential event handler concurrent.

## Ordering model

The EventBus creates **one stream worker per discovered Redis Stream per EventBus subscription process**. With `max_in_flight=1` (the default), that worker processes one entry at a time and preserves handler completion order for that stream. Different streams may progress concurrently. Stateful per-symbol market-state handlers must keep `max_in_flight=1`; increasing it allows same-stream entries to execute concurrently and is appropriate only for handlers whose writes are append-only/idempotent and do not depend on event order.

This is a process-local guarantee, not a distributed lock. If multiple application processes subscribe to the same Redis consumer group, Redis may distribute entries to different consumer identities and their handlers can complete out of order. Do not run multiple active replicas for an order-sensitive group until a single-active-consumer lease, deterministic symbol partitioning, or an equivalent distributed sequencing contract is implemented and tested. Redis PEL reclaim/retry ordering protects a single worker's delivery sequence; it does not create cross-process completion ordering.

Concurrency is bounded by `REDIS_CONSUMER_CONCURRENCY` with class-reserved and process-wide semaphores. Pending-message reclamation uses the same bound for durable consumers; live-only subscriptions continue to skip pending reclaim.

## Tuning

Start with the default of 8. Before increasing it, compare handler throughput, latency, pending-entry growth, Redis connection usage, and downstream database pressure. Increasing concurrency is useful only when the downstream handler has independent work to execute; it must not be used to hide an overloaded ClickHouse/Neo4j or other shared bottleneck.

For market data, correctness takes priority over raw throughput: an older event must not be allowed to overwrite newer state merely because it completed later.
