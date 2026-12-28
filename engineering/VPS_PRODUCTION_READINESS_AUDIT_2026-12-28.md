# AITOS VPS & PR #285 — Initial Production-Readiness Audit (2026-12-28)

Status: Phase 0 baseline, before any mutation. Evidence gathered live on `vmi3789467`.
All CI checks on PR #285 HEAD were SUCCESS at audit time; no secrets are recorded here.

## 1. GitHub / PR state (confirmed)

| Item | Value |
| --- | --- |
| Repository | `fahadhossain0909/aitos` |
| PR | #285 — `perf(market-data): cut event-loop latency across ticker, persistence and telemetry paths` |
| State | OPEN, MERGEABLE, `mergeStateStatus=CLEAN` |
| Head / Base | `733b3afed2472210f99f0bac51da21fd16c1230f` / `main` |
| Changed files | 84 (+5,840 / -407) |
| CI checks | 21/21 SUCCESS (last run `52274048474`, completed 10:23:43Z) |
| Open PR review threads | 2 automated Codex P2 comments (`aitos/data/ingestion.py:348`, `aitos/eventbus/redis_bus.py`) — reviewed commit `f2dea907b7`, predates several later fixes |
| Branch protection | None on `main` or PR branch |
| Deployed image | `aitos:15005c1f` = `sha256:95e3b5ed535b75a7be95535ae1b0379b19da3806f991d22dd94637e275266b1b` |
| Image ↔ HEAD parity | Confirmed: `/app/aitos/eventbus/redis_bus.py` byte-identical to HEAD. Historical "one rate-limiter test file" delta resolved. |

## 2. VPS infrastructure (confirmed)

| Item | Value |
| --- | --- |
| Host / OS / Kernel | `vmi3789467`, Ubuntu 26.04.1 LTS, Linux 7.0.0-44-generic, KVM |
| CPU | 6 vCPU AMD EPYC (6 cores, 1 thread/core), no cgroup quota, no throttling |
| Memory | 11 GiB total, 5.0 GiB used, 6.6 GiB available, **0 swap** |
| Disk | `/` 193G (31G used, 162G free), `/tmp` tmpfs 5.9G (77M used, 2%) |
| SSH | port 22, 0.0.0.0; multiple established sessions. Sudo requires interactive auth (no passwordless root). |
| Docker | 9 running containers (1 `aitos:15005c1f` app + 4 `aitos-paper-run-*` + 4 `aitos-local-*`) + 1 exited init |

### Container resource snapshot (live)

| Container | CPU% | Mem | Notes |
| --- | --- | --- | --- |
| `aitos-paper-run` | 118% | 882MiB / 2GiB | Main Python process ~1 core of 6 |
| `aitos-paper-run-redis` | 13.5% | 176MiB / 1GiB | AOF yes, `everysec`, `noeviction` |
| `aitos-paper-run-clickhouse` | 61.6% | 727MiB / 1.5GiB | |
| `aitos-paper-run-neo4j` | 4.0% | 737MiB / 1GiB | |
| `aitos-local-pg` | 0.0% | 27MiB / 768MiB | CI stack, volume `/home/aitos/aitos-local-pg-data` |
| `aitos-local-neo4j` | 6.3% | 411MiB | CI stack, anonymous docker volume |
| `aitos-local-ch` | 31.1% | 471MiB | CI stack, anonymous docker volume |
| `aitos-local-redis` | 0.3% | 4MiB | CI stack, anonymous docker volume |

## 3. Confirmed findings

| ID | Severity | Finding | Evidence | Dependencies | Proposed remediation | Acceptance criteria |
| --- | --- | --- | --- | --- | --- | --- |
| SEC-01 | **CRITICAL** | Five database ports published on `0.0.0.0` by the `aitos-local-*` CI stack: 6379 Redis, 7474 Neo4j HTTP, 7687 Neo4j Bolt, 8123 ClickHouse HTTP, 15432 PostgreSQL | `ss -tulpn`, `docker ps`; Redis log shows 3 Cross-Protocol Scripting attack attempts from public IPs on 2026-12-27/28 | None (Docker group access available) | Rebind host port publications to `127.0.0.1` preserving volumes/env; add compose-policy regression test; document UFW deny rules requiring root | `ss -tulpn` shows no 0.0.0.0 database listeners; local CI integration tests still pass; SSH unaffected |
| SEC-02 | HIGH | `aitos-local-pg` pg_hba has `trust` for local/127.0.0.1, but `scram-sha-256` for all other hosts; CI-only credentials | `pg_hba.conf`, container env keys | SEC-01 | Keep bound to loopback; confirm credentials are CI-only | No non-loopback path to PG |
| SEC-03 | MEDIUM | No sudo passwordless firewall management; UFW/iptables state unverified | `sudo -n ufw status` → interactive auth required | Owner provides sudo or Docker-level binding used | Verify UFW once root access is available; record rules | Firewall ruleset documented, SSH preserved |
| PERF-01 | HIGH | Event loop p95 286 ms, p99 1,733 ms, max 27.2 s; 1,598/9,978 samples >100 ms | `health-trading-now.json` `runtime_contention.event_loop` | CPU/latency profiling | Identify blocking calls and offload/bound them; re-measure | Event-loop p95 <100 ms under comparable load |
| PERF-02 | HIGH | Consumer semaphore wait p95 856 ms / p99 2,709 ms; publisher Redis execute p95 153 ms; consumer read p95 256 ms | `health-trading-now.json` `event-bus.consumer` / `publisher` | PERF-01 | Rebalance consumer concurrency/fairness and publication batching | Consumer semaphore p95 <100 ms, publish p95 <100 ms |
| PERF-03 | MEDIUM | Scanner 17 timeouts in 176 batches; symbol execution p95 4,734 ms, max 34.2 s (`scanner_depth_and_liquidity_analysis` 9, `scanner_multi_timeframe_analysis` 6) | `health-trading-now.json` `opportunity-scanner.scan_runtime` | CPU allocation review | Profile scanner stages and bound/parallelize work within CPU budget | Zero or near-zero timeouts; p95 <4,500 ms |
| CPU-01 | HIGH | Main process uses ~118% of 1 core; scanner workers = 2, background workers = 3; 5 cores underutilized, cgroup throttling 0 | `docker stats`, `cpu_allocation.health_snapshot` | PERF-01/03 | Measure per-core utilization and workload separation before raising worker counts | Balanced per-core distribution, lower end-to-end latency, no GIL contention regression |
| DATA-01 | HIGH | Durable inbox implemented in PostgreSQL migrations but **not wired** into `CanonicalMarketDataPersistenceSink` / Redis delivery + ClickHouse projector | `BASELINE_PROGRESS.md`, `aitos/storage/postgres_migrations.py` | Review of sink/eventbus | Wire event-id dedup + ACK-after-durability; crash-point tests | All 6 crash points pass with zero lost/duplicated financial state |
| DATA-02 | MEDIUM | Redis AOF healthy today (`aof_last_write_status=ok`, `rdb_last_bgsave_status=ok`, loading=0); historical AOF corruption caused 1210 restart loop | `health-trading-now.json` `redis_persistence`, `STAGING_READINESS_REPORT.md` | Backup verification | Scheduled verified backups + AOF/RDB integrity check on copies | Automated backup + successful restore test |
| TRAD-01 | HIGH | 32,770 decisions: 4,872 resolved, 26,829 explicitly expired, **1,069 genuinely pending**; 0 closed trades; 0 executed-trade attribution | `health-trading-now.json` `decision_outcome_ledger`, `trade-lifecycle` | At horizon >900s, pending count should decay | Recheck current pending set, verify expiry logic and outcome linkage | No indefinitely pending decisions; every executed trade has entry/exit outcomes |
| TRAD-02 | HIGH | Capital objective rejects all candidates (historically 64/64); no paper trades; profitability unproven | `BASELINE_PROGRESS.md`, strategy funnel telemetry | Requires out-of-sample evidence + owner approval for any calibration | Diagnose feature freshness/alignment and funnel without weakening filters | Documented root cause; no filter weakening |
| SEC-04 | HIGH | No authenticated Binance Testnet drill evidence; production credentials not used | `BASELINE_PROGRESS.md` | Testnet API credentials from owner | Implement and test signed testnet connectivity/order lifecycle | Testnet drill passes with no real orders |
| QA-01 | MEDIUM | No evidence of replay-live exact equality for AMT/OFI/footprint/decisions; multi-store fault injection not yet run in VPS staging | Repository audit | Determinism fixes | Add replay-equivalence and fault-injection tests | Exact equality for discrete decisions; crash recovery verified |
| OPS-01 | MEDIUM | `main` branch unprotected; no recorded rollback image digest workflow | GitHub API | Owner decision / CI | Record image SHA + rollback SHA per deployment | Documented immutable deploy + rollback |

## 4. Historical findings requiring revalidation

- Previously observed 101% CPU on core 1 / 0 throttling: revalidated as 118% CPU with 6 effective CPUs, no throttling (PERF/CPU-01).
- Previous latency baseline (publisher p95 101.19 ms, consumer read 166.46 ms, semaphore wait 272.99 ms, persistence 353.95 ms, ClickHouse book write 393.32 ms, event-loop max 27,639 ms): current values in PERF-01/02 show semaphore wait and event-loop lag remain problematic; persistence table write p95 314 ms, p99 666 ms.
- Previous attribution 1,069 / 958 unresolved: current genuinely pending = 1,069 (with 26,829 explicitly expired with reason).
- Previous rate-limiter test file difference between PR head and deployed image: resolved (image parity confirmed).
- Previous tmpfs full / Redis AOF crash-loop / no backups: `/tmp` now 2%, Redis persistence healthy, verified 992M backup exists at `/home/aitos/aitos-backup-20261227/`; **scheduled recurring backups and restore test still unverified**.

## 5. Immediate actions (authorized, reversible)

1. **SEC-01**: Rebind `aitos-local-*` published ports to `127.0.0.1` (preserve all volumes, env, networks, container names) and verify local CI integration still works.
2. Add regression test enforcing loopback-only database port publishing in `docker-compose.yml` and deployment policy.
3. Establish scheduled backup + integrity verification + non-destructive restore test on a copy.
4. Profile current event loop / consumer / scanner bottlenecks and implement smallest correct changes with tests.
