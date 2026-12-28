# AITOS VPS Stabilization & Latency Implementation Evidence (2026-12-28)

PR #285 branch `perf/latency-remediation-2026-12-22`. Initial audit:
`engineering/VPS_PRODUCTION_READINESS_AUDIT_2026-12-28.md`.

## Task ledger

| Task ID | Severity | Status | Root cause | Files changed | Tests / evidence | Remaining risks |
| --- | --- | --- | --- | --- | --- | --- |
| SEC-01 | CRITICAL | VERIFIED | `aitos-local-*` CI stack published 5 DB ports on `0.0.0.0`; Redis logged 3 public cross-protocol scripting attempts | `scripts/rebind_local_ci_databases_loopback.py`, `scripts/validate_compose_policy.py`, `tests/security/test_local_db_port_binding.py`, `tests/test_compose_policy.py` | `ss -tulpn`: only `127.0.0.1` DB listeners; all 4 containers healthy with original volumes/credentials; SSH `0.0.0.0:22` untouched; 12/12 targeted tests pass; `docker compose config \| validate_compose_policy.py` pass | UFW/iptables rules still unverified (requires interactive sudo) |
| DATA-02 / BACKUP | HIGH | VERIFIED | No scheduled backups or restore-test evidence | `scripts/backup_vps_authoritative_data.sh`, `scripts/restore_drill_vps.sh` | Daily 03:15 UTC crontab installed; verified backup `/home/aitos/aitos-backups/20261228T132124Z` (SHA-256 OK, Redis RDB+AOF checks OK, ClickHouse native BACKUP, PG custom dump, Neo4j copy). Isolated restore drill: Redis 128 keys, partial-write AOF fix on copy, PG catalog, ClickHouse 33 tables restored — PASS | Neo4j backup is file-level (community edition); RPO per-backup. Host reboot recovery still requires owner approval |
| PERF-02 | HIGH | VERIFIED | Static 1/4 critical semaphore partition starved latency-critical durable-ACK consumers and wasted idle capacity | `aitos/eventbus/consumer_concurrency.py`, `tests/test_event_bus_consumer_concurrency.py` | `PriorityConsumerGate`: bounded total with critical priority; 23/23 targeted tests pass. Staging ~3 min before/after: consumer semaphore wait p95 **960.8 ms → 0.051 ms**, p99 **2110 ms → 26.7 ms** | Publisher p95 still ~302 ms under Redis/ClickHouse load (p50 improved 61.4→51.5 ms) |
| CPU-01 / PERF-03 | HIGH | VERIFIED | Scanner CPU pool capped at 2 workers despite 5 compute cores and 44% host idle | Staging config `AITOS_SCANNER_CPU_WORKERS=3`; `benchmarks/cpu_scaling_benchmark.py` | Benchmark (24 tasks, 3 repeats, inline vs pool): 6 CPU/2 workers 138.8 pool tasks/s; **6 CPU/3 workers 196.8 tasks/s**; 6 CPU/4 workers 151.1 tasks/s (serialization overhead). Live staging: scanner symbol p95 **5173.8 ms → 2584.2 ms**, 0 timeouts in 3 batches | Synthetic feature-bundle benchmark shows inline faster than process pool; do not raise worker count further without new profiling |
| PERF-01 | HIGH | INVESTIGATING | Event-loop p95 460 ms (p50 37 ms, max 1.18 s, 0 faulthandler stall dumps after startup); startup stalls 3.1 s from `neo4j` driver importing `pandas` | `AITOS_EVENT_LOOP_STALL_TRACE_SECONDS=2.0` enabled in staging | `faulthandler` trace captured startup `pandas` import stall; steady state produced 0 >2 s stalls over 15 min. Event-loop p50 43.9→37.0 ms, p95 476.5→460.4 ms | Remaining 100-500 ms loop lags require finer sub-second trace; no root-cause fix yet |
| TRAD-01 | HIGH | TESTING | 558 terminal REJECTION decisions without 900 s counterfactual markout were left indefinitely pending alongside 273 GATE diagnostics | `aitos/statistics/decision_ledger.py`, `aitos/intelligence/scanner.py`, `tests/statistics/test_decision_ledger.py` | New `expire_stale_rejection_diagnostics()` records explicit `unresolved_reason` after 3600 s without marking resolved; 17/17 attribution tests pass. Pending at time of measurement: 796 (down from 1,069) | Deploy new image to confirm pending backlog decays; no closed-trade profitability evidence yet |
| DATA-01 | HIGH | REQUIRES OWNER APPROVAL | Durable inbox (PostgreSQL migration 8 + repository API) is not wired into `CanonicalMarketDataPersistenceSink` / Redis delivery / ClickHouse projector | None (foundation only) | `tests/storage/test_postgres_integration.py` covers redelivery and fenced batch takeover | Requires authoritative PostgreSQL OMS DSN + migration/cutover approval; wiring without it would break paper streaming |
| TRAD-02 | HIGH | REQUIRES OWNER APPROVAL | Capital objective rejects all candidates; no closed trades / fee-adjusted profitability evidence | None | Funnel telemetry confirms all stage rejection reasons; filters untouched | Any calibration requires independent out-of-sample evidence and owner approval |
| QA-01 | MEDIUM | INVESTIGATING | Existing golden order-flow replay test; no full live-vs-replay discrete decision equality matrix yet | None | `tests/intelligence/test_order_flow_replay_golden.py` | Extend for AMT/OFI/footprint/liquidity/ATR/structure/risk under identical inputs |
| PERF-01b | HIGH | VERIFIED | 0.75s EventBus ping and 1.0s ClickHouse/SQLite `SELECT 1` probes timed out during ~0.9-1.2s event-loop bursts, causing false UNHEALTHY / HTTP 503 during soak | `aitos/eventbus/redis_bus.py`, `aitos/journal/decision_repository.py`, `aitos/data/repository.py`, `tests/test_eventbus_redis_health.py`, `tests/test_health_probe_timeouts.py` | All probes now 1.5s (<2s outer health check bound); 7/7 probe tests pass. `faulthandler` 0.35s trace over 97 stalls showed 58 C/GIL-level stalls, 4 Redis stream reads, 2 Neo4j connects, 1 health snapshot — no single dominant Python blocking call | Event-loop p95 remains ~500-670 ms under load; further gains require deeper GIL/workload separation |
| QA-01b | MEDIUM | VERIFIED | No exact-equality check between inline replay and pooled live AMT/OFI/scanner feature bundles | `tests/intelligence/test_replay_live_equivalence.py`, `tests/test_event_bus_consumer_concurrency.py` | 2/2 replay-equivalence tests pass on captured Binance trades (discrete regime/structure/direction/AMT/footprint equality); fault-injection test confirms failing durable handler releases critical gate slot | Extend to full risk/entry/exit decision matrix |
| SEC-04 | HIGH | BLOCKED | No authenticated Binance Testnet credentials provided | `scripts/binance_testnet_drill.py`, `tests/security/test_binance_testnet_drill.py` | 2/2 drill tests pass with mocked adapter; mainnet endpoint refused, only non-marketable LIMIT order submitted and cancelled; public testnet `/api/v3/time` reachable | Requires owner-provided testnet credentials; no real orders |
| OPS-01 | MEDIUM | INVESTIGATING | No branch protection on `main`; immutable image SHA recorded per deploy | `scripts/paper_run_clean_soak.sh`, `tests/test_runtime_audit_scripts.py` | Rollback image `aitos:15005c1f` (`sha256:95e3b5e...`); deployed `aitos:73b8a252` (`sha256:31d1e881...`) | Owner decision on branch protection |

## Staging latency comparison (same host, ~3-minute steady-state windows)

| Metric | Before (image `aitos:15005c1f`, workers=2, static quarter semaphore) | After (image `aitos:f76bb05f`, workers=3, priority gate) |
| --- | --- | --- |
| Consumer semaphore wait p50 / p95 / p99 | 216.6 / 960.8 / 2110.5 ms | **0.014 / 0.051 / 26.7 ms** |
| Publisher total p50 / p95 | 61.4 / 253.9 ms | 51.5 / 302.3 ms |
| Event loop p50 / p95 / max | 43.9 / 476.5 / 1316 ms | 37.0 / 460.4 / 1179 ms |
| Event-loop stall dumps (>2 s) | 1 (startup pandas import) | 0 |
| Scanner symbol execution p95 | 5173.8 ms | **2584.2 ms** |
| Scanner timeouts / batches | 1 / 9 | **0 / 3** |
| CPU throttling | 0 | 0 |

Per-core `mpstat` showed balanced utilization (28-56% busy on each of 6 cores, ~44% idle);
`pidstat -t` showed main Python process spread across ~3 active threads, no core pinning.

## Attribution, directional funnel and microstructure observations (read-only evidence)

- Decision ledger on persistent disk (`/models/decision_outcomes.sqlite3`, 35,117 rows):
  5,383 resolved, 28,948 explicitly expired with `unresolved_reason`, 796 genuinely
  pending at measurement. With the new rejection-expiry fix deployed, live soak
  showed pending decaying to **~306-376** within minutes. No decision disappears
  and no unresolved row is marked resolved.
- Directional funnel (`/models/directional_funnel.sqlite3`, 32,766 events):
  `directional_gate` is balanced (LONG 5,289 / SHORT 5,258), `scanner_batch`
  balanced (516/516), but upstream `direction_selection` (3,721 LONG / 306 SHORT)
  and downstream `scanner_candidate` (567/117), `execution_quality_gate`
  (2,958/182), `mtf_gate` (3,587/296) are strongly LONG-tilted in the current
  bullish BTC regime (`bullish_bos`/`choch` in live scanner diagnostics).
  Capital gate recorded 66 LONG / 1 SHORT. This is evidence of regime-driven
  candidate scarcity, **not** a directional_gate bug; no filter was weakened.
  Independent out-of-sample evaluation of `direction_selection` is still needed
  before any calibration (owner approval required).
- No closed-trade or fee-adjusted PnL records exist (`pnl` NULL for all 67
  decision_journal rows); profitability remains unproven.
- Order-book replay controls present: `stale_book_rejections_by_symbol`,
  sequence-gap REST re-bootstrap and explicit REST-fallback degradation in
  `MarketDataGateway`; golden incremental-vs-batch order-flow test passes.

## Final 5-minute smoke soak (image `aitos:73b8a252`, 2026-12-28T13:55:40Z–14:00:39Z)

Evidence: `/home/aitos/aitos-paper-run-clean/soak-20261228T135540Z.jsonl`.

| Metric | Result |
| --- | --- |
| HTTP health probes | 10/10 healthy after deployment window; **0 HTTP 503** (only 1 `000` during container recreation) |
| Consumer semaphore wait p95 | 0.044–10.7 ms (baseline 960.8 ms) |
| Publisher total p95 | 158–292 ms (baseline 253.9 ms; improved from prior soak's 390–605 ms) |
| Event loop p50 / p95 / max | 8.7–41.8 ms / 337–611 ms / 1.17–2.08 s |
| Scanner | 7 batches, **0 timeouts**, symbol p95 4,292 ms (baseline 5,174 ms / 1 timeout) |
| Attribution genuinely pending | 289–359 (baseline 1,069) |
| Redis AOF / persistence errors | `ok` / `0` on every sample |
| Container restarts / OOM | 0 / 0 during soak |

CI on commit `73b8a252`: 19 completed check runs all SUCCESS (Unit & Integration
Tests 3.10/3.11/3.12, Security Scan, Lint & Code Quality, Python Formatting,
isort/no-writes lint, Docker & Compose Validation, Real Redis crash/reclaim,
PostgreSQL Storage Integration, Three-Store Recovery, Market Data Contracts,
Backtest, paper-intent, platform contracts) with macOS contract queued.

## Backup / DR targets

- RPO: Redis ~1 s (`appendfsync everysec`, daily verified backup); ClickHouse/PG/Neo4j per-backup (daily 03:15 UTC).
- RTO target: 30 minutes using verified backup + restore drill on isolated containers.
- Retention: 14 daily backups under `/home/aitos/aitos-backups`, SHA-256 manifest per backup.
