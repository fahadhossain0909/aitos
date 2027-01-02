# AITOS Production Readiness — Baseline Audit

- **Date:** 2026-12-30 (UTC)
- **Scope:** AITOS staging VPS, paper-first deployment, PR #285
- **Mode:** PAPER ONLY (no live trading enabled or attempted)

## 1. Identity and Git Discipline

| Item | Value |
| --- | --- |
| Repository | `https://github.com/fahadhossain0909/aitos` |
| Primary PR | #285 (`perf/latency-remediation-2026-12-22` → `main`, state `OPEN`, `MERGEABLE`) |
| GitHub PR #285 head SHA | `8ab8f5990c2af143f095224c02fbe09b91d056d2` |
| VPS working checkout | `/home/aitos/aitos-pr285` |
| VPS Git HEAD SHA | `8ab8f5990c2af143f095224c02fbe09b91d056d2` |
| Working tree status | clean (`## perf/latency-remediation-2026-12-22...origin/perf/latency-remediation-2026-12-22`) |
| Remote `origin` | `https://github.com/fahadhossain0909/aitos.git` |
| Remote branch head | `8ab8f5990c2af143f095224c02fbe09b91d056d2` (in sync) |

**Preservation note:** `/home/aitos/aitos-work` is a separate, older checkout (HEAD `71464e0f`, 133 commits behind PR head) with 20 uncommitted modified files from prior work. It is deliberately left untouched and is not part of the PR #285 integration target. `/home/aitos/aitos-pr285-clean`, `/home/aitos/aitos-paper-run-clean`, `/home/aitos/aitos-local-pg-data` and `/home/aitos/aitos-backups` are also left untouched.

## 2. Container / Image Baseline (P0 mismatch confirmed)

| Item | Value |
| --- | --- |
| Running Paper image tag | `aitos:pr285-2bc39c2e` |
| Running Paper image ID | `sha256:343aed58c8c2f102703c9f9aa2d38340cdf038cfb12e211b8db44a439d76e3de` |
| Latest locally built image | `aitos:pr285-8ab8f599` |
| Latest image ID | `sha256:365d65907c526acc7fc1c7de7765db5d16db4ab6b03afc55ff90e18eb2f6f8f3` |
| Compose override in use | `/tmp/aitos-pr285-2bc39c2e-image-override.yml` (`services.aitos-paper.image: aitos:pr285-2bc39c2e`) |
| Unused override present | `/tmp/aitos-pr285-8ab8f599-image-override.yml` |
| Rollback state files | `.aitos-pr285-*-rollback-state` (non-secret image SHA records) in `/home/aitos` |

**Finding:** The build for `8ab8f599` succeeded and recorded rollback state, but a compose override file with the older `2bc39c2e` tag remained the active override when `aitos-paper` was last recreated (`2026-12-30T05:07:10Z`). The deployment state therefore disagreed with runtime state by 133 commits of optimizations and fixes.

## 3. Docker Compose and Service Topology

| Container | Image | State | Compose project | Notes |
| --- | --- | --- | --- | --- |
| `aitos-paper-run` | `aitos:pr285-2bc39c2e` | Up 2 hours (healthy) | `aitos-paper-run` | compose files: `docker-compose.yml` + `/tmp/aitos-pr285-2bc39c2e-image-override.yml` |
| `aitos-paper-run-postgres` | `postgres:16-alpine` | Up 16 hours (healthy) | `aitos-paper-run` | `max_connections=80`, 768 MiB limit, 1.0 CPU |
| `aitos-paper-run-redis` | `redis:7.2-alpine` | Up 3 days (healthy) | `aitos-audit` | AOF `everysec`, `noeviction`, 1 GiB limit |
| `aitos-paper-run-clickhouse` | `clickhouse/clickhouse-server:24.3-alpine` | Up 3 days (healthy) | `aitos-audit` | 1.5 GiB limit |
| `aitos-paper-run-neo4j` | `neo4j:5.19-community` | Up 3 days (healthy) | `aitos-audit` | 1 GiB limit, 86% memory usage |

All infrastructure services share the external docker network `aitos-audit_default` despite three distinct compose project labels (`aitos-paper-run`, `aitos-audit`). Separation appears historical/organizational rather than functional: names, network, env file and volume paths are shared. No blind project merge is performed.

## 4. Host Resources

- Ubuntu VPS, **6 logical CPUs**, **11 GiB total RAM** (5.2 GiB used at baseline, 6.5 GiB available), **193 GB storage** (41 GB used, 153 GB free).
- Load average at baseline: `6.22, 4.13, 3.16`; `iostat`: `%user 20.8–26.9`, `%system 9.1–12.8`, `%iowait 0.66–0.89`, disk `%util 5–9.6%`.
- Container resource snapshot (`docker stats --no-stream`):

| Container | CPU % | Memory / Limit | PIDs |
| --- | --- | --- | --- |
| `aitos-paper-run` | **105.60%** | 1015 MiB / 2 GiB (49.6%) | 61 |
| `aitos-paper-run-postgres` | 9.64% | 169 MiB / 768 MiB | 9 |
| `aitos-paper-run-redis` | 20.41% | 204 MiB / 1 GiB | 7 |
| `aitos-paper-run-clickhouse` | 33.08% | 667 MiB / 1.5 GiB | 195 |
| `aitos-paper-run-neo4j` | 2.69% | 883 MiB / 1 GiB (86.2%) | 74 |

## 5. Application Health, Metrics and Dependency Status

- `GET /health` (port 18090 → container 8090): **HTTP 200**, `"status": "healthy"`, 22 modules, `snapshot_age_seconds=1.34`, `startup_ready=true`.
- `GET /health/live`, `GET /health/ready` on port 18090: **HTTP 404** (endpoints exist at `/live` and `/ready` on 8090 and at `/live`, `/health`, `/ready` on the independent probe port 8092 → host 18092 where `/live` returns 200).
- `GET /metrics`: HTTP 200, Prometheus text format (34,827 bytes).
- PostgreSQL: healthy; `aitos_schema_migrations=8`, `aitos_market_event_inbox=199537`, `aitos_market_event_batches=186655`, `aitos_market_event_batch_items=199184`; OMS tables currently empty (no durable OMS financial rows on this stack).
- Redis: healthy; AOF enabled, `aof_last_write_status=ok`, `loading=0`, 84.5 MB AOF.
- ClickHouse: healthy; `paper_closed_trade_ledger` has 2 rows, `order_execution_ledger` has 2 rows.
- Neo4j: healthy (HTTP probe).
- `/models` SQLite authorities present: `decision_outcomes.sqlite3` (182 MB), `directional_funnel.sqlite3` (103 MB), `financial_ml.sqlite3` (507 MB), `candidate_outcomes.sqlite3` (11.6 MB).

## 6. Paper Trading State and Execution Evidence

- `trade-lifecycle`: `open_trades=0`, `closed_trades=2`, `unresolved_execution=false`, `execution_faults=0`, `live_submissions=0`, `exit_intelligence=true`.
- Two genuine paper executions exist in ClickHouse `paper_closed_trade_ledger` / `order_execution_ledger` (both `BTCUSDT` LONG, Dec 28 2026):
  - `445a0e51c00cd84f294c62da`: entry 48645.2, exit 48407.6, PnL `-0.9333 USD`, exit `POSITION_MONITOR:exit_candidate ... thesis_invalidated`.
  - `86c1ea478369d222cd1bfdde`: entry 48626.3, exit 48666.0, PnL `+0.1559 USD`, exit `emergency_risk_limit`.
- No live submissions and no live credentials were used.

## 7. Scanner Performance Baseline

From `opportunity-scanner.scan_runtime` (`docs/audit/evidence/baseline-health.json`):

| Metric | Baseline |
| --- | --- |
| `symbols_tracked` | 49 |
| `configured_timeout_seconds` | 5.0 |
| `configured_concurrency` | 2 |
| `scanner_workers` | 3 (`worker_pool_size=3`) |
| `completed_symbols` | 397 |
| `batches` | 203 |
| `timeouts` | 9 (`scanner_multi_timeframe_analysis=5`, `scanner_depth_and_liquidity_analysis=3`, `scanner_directional_and_liquidity_scoring=1`) |
| `symbol_execution` p50/p95/p99/max (ms) | 1484.7 / 4383.3 / 5379.3 / 5642.5 |
| `batch_execution` p50/p95/p99/max (ms) | 1638.5 / 4659.5 / 6105.0 / 6199.3 |
| `semaphore_wait` p95 (ms) | 0.021 |
| `feature_bundle_cache` | entries 2, hits 0, misses 358 |
| `last_candidate_count` | 0 |
| `cpu_allocation` | 6 logical, 6.0 effective, quota_limited=false, 1.0 loop reserved, 5.0 compute, scanner_workers=3, background_workers=2, throttled_fraction=0.0 |

Context caches (`funding`, `open_interest`, `klines`) each have only 2 entries and are all expired (`p95_age_seconds` 32.5 / 32.5 / 34.5 vs TTL 30 / 15 / 1 s). `rest_recovery.requests=64, errors=0`. `funnel_persistence.queue_wait` p95 179.1 ms, processing p95 117.9 ms.

## 8. Complete Trading Funnel Baseline (`directional_funnel`)

`events_retained=85577`. Per-stage counts (cumulative telemetry since process data creation, LONG / SHORT):

| Stage | Events | LONG acc / rej | SHORT acc / rej | Dominant rejection reasons |
| --- | --- | --- | --- | --- |
| `scanner_batch` | 1842 | 0 / 921 | 0 / 921 | `scan_timeout` (921 each) |
| `scanner_candidate` | 2073 | 1713 / 0 | 360 / 0 | — |
| `scanner_score_gate` | 2056 | 1697 / 2 | 250 / 107 | `composite_score_below_threshold` |
| `direction_selection` | 13456 | 9817 / 0 | 839 / 0 | `UNKNOWN:no_directional_setup` 2800 |
| `directional_gate` | 27106 | 9901 / 3679 | 840 / 12686 | `cvd_below_directional_threshold`, `higher_structure_bias_conflict`, `structure_not_confirmed` |
| `mtf_gate` | 10406 | 7803 / 1783 | 489 / 331 | `countertrend_without_confirmed_reversal`, `ltf_quality_below_neutral_floor` |
| `liquidity_depth_gate` | 3440 | 1761 / 1223 | 373 / 83 | `liquidity_quality_below_floor` (1216 LONG, 83 SHORT) |
| `execution_quality_gate` | 8237 | 3007 / 4742 | 463 / 25 | `adverse_flow_without_price_progress` (4742 LONG) |
| `ranking_gate` | 1947 | 1697 / 0 | 250 / 0 | — |
| `historical_intelligence` | 1947 | 1697 / 0 | 250 / 0 | evidence available 1389 L / 250 S |
| `capital_gate` | 177 | **2 / 174** | **0 / 1** | `loss_probability_above_limit` 97 L + 31 + 26 combos; `net_edge_below_minimum`; `expected_return_below_minimum`; `opportunity not allocated` 6 |
| `risk_gate` | 177 | 176 / 0 | 1 / 0 | 0 rejections |
| `lifecycle_open` | 2 | 2 / 0 | 0 / 0 | — |
| `scanner_terminal` | 10921 | 0 / 7703 | 0 / 434 | 2784 `UNKNOWN:no_direction_selected` |

**Key funnel observation:** Risk Gate accepted all 177 opportunities that reached it. The binding constraint on position creation is the **Capital Acceptance Gate** (2/177 authorized, all LONG; 1 SHORT candidate rejected on `loss_probability_above_limit`). Upstream, `scanner_batch` recorded 921 LONG + 921 SHORT `scan_timeout` outcomes.

`decision_outcome_ledger`: `decisions_total=94902`, `resolved_total=18477`, `explicitly_unresolved_total=76081` (`expired_intermediate_gate_diagnostic=75528`), `unresolved_total=344`.
`candidate_outcomes`: `rejections_persisted=4201`, `markouts_recorded=12590`, horizon 900s `missed_opportunity_rate=0.2425`, `correct_rejection_rate=0.2982`, mean signed return `-0.0246%`.

## 9. Live Order-Book Baseline

- `live_book_symbols`: `["BTCUSDT", "FXSUSDT"]` out of 49 tracked symbols; `live_book_age_ms` 450.2 / 422.2 ms; `depth_event_history_by_symbol` 102 / 103.
- `stale_book_rejections_by_symbol`: `BTCUSDT=15978`, `FXSUSDT=12408`.
- WebSocket transport: `subscription_mode=managed_dynamic`; `current_url` has 5 `@kline_1m` streams; `streams` lists only `fxsusdt@depth@100ms`, `btcusdt@depth@100ms`; 6 successful handshakes, 0 closes, 1,019,539 frames, 0 managed queue overflows/drops.
- `canonical_market_data.health`: `state=degraded`, `rejected_events=860` (`stale_events=860`, `stale_event_ratio_60s=0.1318`), `freshness_drops=54`, `publish_errors=62`, `trade_downstream_errors=62`, `last_error="source age 15.016s exceeded limit"`, `last_error_stage="stale_websocket"`, `max_ping_rtt_ms=15120.16`.
- `publisher.total_latency` p50/p95/p99 = 45.4 / 263.5 / 1135.8 ms; `consumer.read_latency` p50/p95/p99 = 137.1 / 213.0 / 249.0 ms; `consumer.handler_latency` p95/p99/max = 674.4 / 3251.2 / 20707.2 ms; `ack_latency` p95/p99 = 200.5 / 581.3 ms; `market_data_e2e.event_loop.max_lag_ms=7188.686`, `last_lag_ms=5.701`.
- `market-os-persistence`: `events_persisted=224`, `errors=0`, `pending_rows=0`, `table_write_latency.live_analytics_events` p95=373.6 ms, p99=1851.5 ms.

## 10. Baseline Issue Register

| ID | Priority | Issue | Evidence |
| --- | --- | --- | --- |
| P0-1 | P0 | Running image `2bc39c2e` ≠ PR head `8ab8f599`; stale compose override controls recreation | Section 2 |
| P0-2 | P0 | Scanner symbol p95 4383 ms / batch p95 4660 ms, 9 timeouts, expired context caches, 0 bundle cache hits | Section 7 |
| P0-3 | P0 | Capital Gate authorizes 2/177; 175 rejections dominated by `loss_probability_above_limit` | Section 8 |
| P1-1 | P1 | Only 2/49 symbols have live order books; 28,386 stale-book rejections; WS degraded | Section 9 |
| P1-2 | P1 | Paper container 105.6% CPU on 6 CPUs, event-loop max lag 7188 ms | Sections 4, 9 |
| P1-3 | P1 | Redis publish p95 263 ms / consumer read p95 213 ms, handler p99 3251 ms, 62 downstream errors | Section 9 |
| P1-4 | P1 | Compose project label split (`aitos-paper-run` vs `aitos-audit`) | Section 3 |
| P2-1 | P2 | `/health/live` and `/health/ready` 404 on main endpoint; readiness semantics undocumented | Section 5 |

## 11. Immutable Evidence

- `docs/audit/evidence/baseline-health.json` — full `/health` snapshot at baseline.
- `docs/audit/evidence/baseline-metrics.json` — full `/metrics` scrape at baseline.
