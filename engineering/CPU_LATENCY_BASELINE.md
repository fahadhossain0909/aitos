# CPU and Latency Baseline (2026-12-23)

Read-only baseline for the consolidated latency/CPU mission. Repository:
`/tmp/opencode/aitos-audit` at `f2dea907` (PR #285 head, base `9fa17b19`).
VPS inspection was read-only; nothing in this document required a VPS change.

## Repository state

- Branch `perf/latency-remediation-2026-12-22`, PR #285 open against `main`,
  mergeable, base `9fa17b19`.
- Working tree changes from this mission are uncommitted at the time of
  writing (CPU allocation, persistence/health fixes, tests, benchmark).
- The running Paper container uses image `aitos-audit:9fa17b1`, built from
  this branch's source, so the deployed image matches PR #285 rather than a
  floating `latest`.

## VPS baseline (read-only)

| Item | Observed |
| --- | --- |
| CPUs | 6 logical (affinity 0-5), no cgroup CPU quota on the host shell |
| Memory | 11 GiB total, ~10 GiB used, ~1.6 GiB available, **no swap** |
| PSI CPU | `some avg10≈20%`, full 0% |
| Load | ~5.3 on 6 CPUs |
| `/tmp` | **tmpfs 5.9G, 100% full** |
| `/` | ext4 193G, 181G free |
| Data root | `/tmp/opencode/aitos-audit/data` on tmpfs: eventbus 4.2G, databases 519M |
| Containers | paper up (healthy), neo4j up, clickhouse up (16 restarts), **redis crash-looping (1210 restarts)** |
| Missing compose services | `aitos-learning`, `aitos-storage-maintenance`, `redis-dlq-retention`, `redis-stream-archive` |
| Docker images | `aitos-audit:9fa17b1`, redis 7.2-alpine, clickhouse 24.3-alpine, neo4j 5.19 |
| OS updates | pending apt upgrades on the host |
| Backups | no cron/timer backup job for AITOS data |

### Redis incident

`Bad file format reading the append only file appendonly.aof.369.incr.aof`
sent Redis into a restart loop. tmpfs is full, so RDB saves also fail with
`No space left on device`, which puts Redis into `MISCONF` and refuses writes.
No repair, deletion, or restart was performed: that requires a verified
backup and explicit authorization. `scripts/redis_forensic_snapshot.sh` and
`docs/REDIS_ARCHIVE_STABILITY.md` are the existing non-destructive aids.

## CPU workload map

- **Critical latency (main loop):** websocket callbacks, gateway
  validate/accept/drain, event-bus consumer decode/handler/ACK, risk and
  execution coordination, health probes.
- **CPU-heavy:** scanner feature bundle (indicators, order flow, AMT,
  footprint, regime, structure), multi-timeframe analysis, Hawkes fits.
- **I/O-heavy:** Redis publish/consume, ClickHouse inserts/queries, SQLite
  journals, Binance REST/WS.
- **Background:** learning worker, drift scheduler, funnel persistence,
  telemetry, archive/retention.

### Pools and bounds (defaults)

| Mechanism | Where | Size |
| --- | --- | --- |
| Scanner process pool (spawn) | `aitos/intelligence/scanner_cpu.py` | `AITOS_SCANNER_CPU_WORKERS` 1-4, default 2, now capped by effective CPUs minus one loop core |
| Scanner CPU slot semaphore | same | equals pool workers, per loop |
| Scan semaphore | `scanner.py` | `min(expensive_analysis_concurrency=2, cpu_worker_budget=4)` |
| Event-bus consumer | `consumer_concurrency.py` | global 8, critical 2, default 6 |
| HTF fetch | `htf_cache.py` | 4 |
| Lightweight analysis | `tuning.py` | 8 |
| Persistence sink | `persistence_sink.py` | queue 10k, 1 worker, batch 100, in-flight 8, 4 workers configured in ingestion |
| Local dispatch | `market_data/bus.py` | queue 4096, 1 worker |
| Managed streams / exchange | `managed_streams.py`, `binance.py` | queues 20000 / 5000 |
| Default thread executor | CPython | `min(32, cpu_count+4)` - **not AITOS-bounded**, shared by all `asyncio.to_thread` |

## Single-core bottlenecks

- Main Python thread consistently ~93-98% of one core in the baseline soak.
- py-spy attribution (baseline): auxiliary ticker path 33.6%, recursive
  freezing 26%, event-bus consumer 12.3%, `DataFlowRegistry` 11.1%,
  Redis/async connection 4.9%, canonical order book 2.1%, scanner 0.8%.
- Oversubscription on 2 vCPU: >20 runnable slots across pools and semaphores.

## Latency bottlenecks (baseline soak)

- Event-loop lag p95 1,082 ms, p99 1,975 ms, max 26 s.
- Publisher p95 1,402 ms, max 30.9 s; consumer handler p95 1,050 ms.
- Canonical gateway queue wait p50/p95 223/4,106 ms; auxiliary 715/2,223 ms.
- Persistence batch write p50 652 ms, max 47 s; batches of 1-8 rows.
- Scanner: 7 completed / 8 timeouts; p50 5.25 s against a 5 s deadline.
- `/health` p95 364 ms; `/ready` intermittently 503.

## Missing tests / evidence

- No full recorded-market replay equivalence for the scanner bundle.
- No fault-injection tests for partial ClickHouse failure, duplicate insertion,
  or ACK loss (persistence audit).
- Lease expiry tests delete the key instead of waiting the TTL.
- No end-to-end CPU scaling benchmark before this mission (now added at
  `benchmarks/cpu_scaling_benchmark.py`).
- No automated Redis AOF/RDB recovery or backup verification test.

## Prioritized backlog

1. Persistence integrity: partial-batch retries can duplicate rows; Market OS
   ACKs before durability (`market_os_persistence.py:486-495`).
2. Redis durability visibility and operator runbook; AOF corruption handling.
3. Stream retention truthfulness and per-symbol fan-out on trade/book channels.
4. CPU-aware allocation across configurations (implemented in this mission).
5. Scanner repeated feature work (MTF frame evidence, snapshot copies).
6. Staging storage migration off tmpfs (requires authorization).
7. Health payload compaction and probe cost.
