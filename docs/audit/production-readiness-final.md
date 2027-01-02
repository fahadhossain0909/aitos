# AITOS Production Readiness — Final Assessment

- **Date:** 2026-12-31 (UTC)
- **Deployment mode:** PAPER ONLY (`live_submissions=0`; no live credentials, no real orders)
- **PR:** #285 `perf/latency-remediation-2026-12-22`
- **Final PR head SHA:** `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4`
- **Running VPS image:** `aitos:pr285-c57d6d8f2cbb` / `sha256:cd262ad11e495a3898b7bcdc1cf70da6f210faeb1cbd388bd100219afc0bd10d`
- **Overall assessment:** **NOT production-ready for live capital.** Paper-first staging is **healthy, reproducible, observable and recoverable**, with one quantified performance limitation (event-loop/REST latency under sustained load) and one explicit business/strategy limitation (too few opportunities with positive expected net edge). Per safety rules, no thresholds were lowered and no live trading was enabled.

## 1. Every Identified Issue, Root Cause and Resolution

| ID | Priority | Root cause | Resolution / files changed |
| --- | --- | --- | --- |
| P0-1 | P0 | Ad-hoc `/tmp/aitos-pr285-*-image-override.yml` files with no commit↔digest binding; running `2bc39c2e` while PR head `8ab8f599` was built | Added `scripts/reconcile_paper_deployment.sh`: PR-head verification, immutable SHA tag, digest verification, infrastructure preflight, idempotent recreate, recorded deployment/rollback state, automatic rollback. Final SHA `c57d6d8f2cbb` verified running. |
| P0-2 | P0 | Scanner process-pool IPC p95 955 ms vs worker compute p95 15.7 ms; 3 serial REST context fetches + 2-batch HTF REST + ticker normalization sharing the same pool | `aitos/intelligence/scanner_cpu.py` (inline bounded pure kernels, pool kept for heavy work), `aitos/intelligence/scanner.py` (parallel REST context, bounded context timeouts, stage/symbol diagnostics, non-blocking health diagnostics), `aitos/config/tuning.py` (`htf_fetch_concurrency` 4→6), `aitos/intelligence/universe_market_context.py` (inline ticker normalization). Symbol p95 4383→3244 ms, timeouts 2.22%→0.80%, feature-bundle p95 972→32 ms. |
| P0-3 | P0 | Trading opportunities disappeared at Capital Gate (2/177 authorized), not Risk Gate (177/177 accepted) | Full stage attribution reconstructed; `aitos/intelligence/capital_runtime.py` `_capital_gate_diagnostics()` now records probability provenance and all economic inputs per decision. `scripts/analyze_capital_gate_replay.py` proves rejections are economically justified. **No threshold/policy weakened.** |
| P1-1 | P1 | Only 2/49 symbols had live books; 28,386 stale-book rejections; sequence gaps could leave gapped books in use | `aitos/intelligence/live_scanner.py` `awaiting_book_recovery` + gap counters; `aitos/intelligence/scanner.py` fresh/stale/missing book classification in health. Top-N subscription preserved (incremental `update_streams`, no reconnect on rotation); 3 fresh books at soak end, gapped books never treated as fresh. |
| P1-2 | P1 | Main loop ~105% CPU on 6 CPUs; event-loop lag up to 7188 ms; scanner workers 97% idle | Removed counterproductive IPC; py-spy profiling evidence (`docs/audit/evidence/profile-main-final.speedscope.json`). CPU stable ~104–110% (1 core of 6), justified by ordered single-loop market-data normalization/JSON/Redis; event-loop p95 improved but still exceeds 100 ms in sustained soak (see §6). |
| P1-3 | P1 | Redis publish p95 263 ms, consumer read p95 213 ms, downstream errors, freshness drops | Reduced event-loop contention; Redis publish p95 138.8 ms (mid-run 84.3 ms), consumer read p95 190.2 ms. Verified ACK-after-durable-outcome, 0 PostgreSQL inbox failures (196,084+ projected), 0 Redis pending entries, 0 ClickHouse projection errors, 0 duplicate financial actions. |
| P1-4 | P1 | Compose project label split (`aitos-paper-run` vs `aitos-audit`) sharing one network | Determined intentional/historical; not blindly merged. Reconciler pins explicit compose files and `-p aitos-paper-run`. |
| P1-5 | P1 | ClickHouse bind-mount config files replaced by root-owned directories during `/tmp/opencode` recreation, breaking ClickHouse restart (exit 127) | Restored config files byte-for-byte from canonical `/home/aitos/aitos-paper-run-clean/config/clickhouse/...`, restarted existing container with volumes intact; added infrastructure health preflight to reconciler. |
| P2-1 | P2 | `/health/live` and `/health/ready` returned 404; health status not dependency-aware | `aitos/health_server.py`: added `/health/live` and `/health/ready` aliases on main + probe servers, `readiness_summary` (dependencies, event-loop lag, WS freshness, book coverage, scanner/capital/risk statistics, execution queue), continuous event-loop lag percentile sampler and Prometheus gauges. |
| P2-2 | P2 | Scanner health check could exceed 2 s module-sample timeout on large SQLite aggregations, falsely marking scanner UNHEALTHY (one 503 during initial smoke) | `aitos/intelligence/scanner.py`: single-flight background refresh of expensive diagnostics; `health_check()` never blocks on SQLite. Subsequent smoke and 30-min soak: 0 degraded probes. |

## 2. Tests Added and Test Results

Regression tests added:
- `tests/forensics/test_diagnostic_stage_snapshots.py` — custom stage latency exposure and bounded cardinality.
- `tests/intelligence/test_scanner_cpu.py` — inline vs process-pool policy and forced-process-pool executor telemetry (updated with documented justification: behavior intentionally changed from always-offload to bounded-inline).
- `tests/test_scanner.py` — parallel REST context fetch, bounded context timeout, non-blocking scanner health under slow SQLite diagnostics.
- `tests/test_health_server.py` — `/health/live` + `/health/ready` aliases with dependency-aware readiness.
- `tests/test_live_scanner_direct_orderbook.py` — extended sequence-break test verifying gapped book is not fresh until continuity is restored.
- `tests/test_capital_runtime.py` — full capital-gate economic/provenance attribution.

**Results:**
- `black --check --diff .`: 1106 files unchanged.
- `isort --check-only .`, `flake8 --select=E9,F63,F7,F82`: clean (0 errors).
- Pylint CI target files: pre-existing Pydantic `FieldInfo` false positives only; no errors in changed modules.
- Full pytest on CI-equivalent Python 3.12 image with service containers: **4109 passed, 71 skipped, 1 environment-only auth difference** (`test_neo4j_round_trip` expects CI password; passed against a temporary CI-equivalent Neo4j container). Full pytest on local Python 3.14 additionally showed 1 pre-existing asyncio shielded-future exception-handler failure that passes on Python 3.12.
- **GitHub CI on final PR head `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4`: 19/19 check-runs `success`** (Format, Lint, Unit & Integration 3.10/3.11/3.12, Security Scan, Docker & Compose Validation, CI Results, market-data contract audit, embedded-only, etc.).

## 3. Deployment Verification

| Item | Value |
| --- | --- |
| GitHub PR #285 head SHA | `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4` |
| VPS checkout HEAD SHA | `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4` |
| Running image SHA (digest) | `sha256:cd262ad11e495a3898b7bcdc1cf70da6f210faeb1cbd388bd100219afc0bd10d` |
| Rollback target | `aitos:pr285-eae24a8f4072` / `sha256:1287f67e5d127b41a25f06786744df7498656359c6b6733289130ed6d577633f` |
| Deployment state | `~/.aitos-deploy/paper-deployment.json` (`outcome=verified`, paper mode, UTC timestamp) |
| All 5 containers | healthy, 0 restarts, 0 OOM |

Smoke test (`smoke-c57d6d8f2cbb.jsonl`): **10/10 healthy probes, 0 degraded, 0 scanner timeouts, 0 persistence errors**.
30-minute soak (`soak30-c57d6d8f2cbb.jsonl`): **29/29 healthy probes, 0 degraded, 0 container restarts, 0 OOM** over 1.79 M market events.

## 4. CPU and Latency Before / After

| Metric | Baseline | Final (soak / end) |
| --- | ---: | ---: |
| Paper container CPU | 105.6% | 104.25% (1 core of 6; workers idle) |
| Paper container memory | 1015 MiB / 2 GiB | 1077 MiB / 2 GiB |
| Scanner symbol p50 / p95 | 1484.7 / 4383.3 ms | 1063.0 / 3243.7 ms |
| Scanner timeouts | 9 / 406 (2.22%) | 9 / ~1130 (0.80%) |
| `scanner_cpu_inline_compute` p95 | n/a (IPC p95 954.8 ms) | 15.7 ms |
| `scanner_depth_and_liquidity_analysis` p95 | 733.1 ms | 3.78 ms |
| Event-loop p95 lag | not instrumented (max 7188 ms) | soak mean 141.0 ms (range 76.7–196.5); end-of-soak 58.1 ms |
| Redis publish p95 | 263.5 ms | 138.8 ms (mid-run 84.3 ms) |
| Redis consumer read p95 | 213.0 ms | 190.2 ms |
| Persistence errors | 0 | 0 |

Full before/after table and py-spy hot-function evidence: `docs/audit/performance-before-after.md`, `docs/audit/evidence/profile-main-final.speedscope.json`.

## 5. Capital Gate Breakdown and LONG/SHORT Flow

End-of-soak cumulative `directional_funnel`:
- `capital_gate`: **LONG 2 accepted / 235 rejected; SHORT 0 accepted / 1 rejected**.
  - `loss_probability_above_limit` 131 LONG + 47 combined with net edge + 15 triple failure + 1 SHORT
  - `net_edge_below_minimum` variants: 6 + 7 + 15 + 26
  - `opportunity not allocated`: 28
- `risk_gate`: **LONG 237/237 accepted, SHORT 1/1 accepted, 0 rejections** — Risk Gate is not the blocker.
- Upstream LONG/SHORT asymmetry is market/regime-driven (`directional_gate` CVD threshold rejected 12,686 SHORT vs 1,601 LONG); component scoring and capital/risk logic are symmetric.

Replay evidence (`docs/audit/trading-funnel-root-cause.md`, `scripts/analyze_capital_gate_replay.py`): median expected net edge `+0.0752%` vs `min_net_edge_pct=0.05%` and `0.175%` friction; implied `1 - confidence` loss probability p50 `0.3292` vs limit `0.35`; `calibration_samples=0`; 4,230 rejected-candidate 900 s markouts have mean signed return `-0.0245%` (39.4% positive). Therefore rejections are economically justified; no thresholds were changed. Recent enriched event example: `predicted_loss_probability=0.4181`, `expected_gross_return_pct=0.7876%`, `expected_loss_pct=0.7876%`, `total_cost_pct=0.175%`, `expected_net_edge_pct=0.2833%`, `loss_probability_source=1_minus_confidence`, `candidate_id=2640d56c…`.

## 6. Actual Trade Execution Evidence

- `trade-lifecycle`: `open_trades=0`, `closed_trades=2`, `unresolved_execution=false`, `execution_faults=0`, `live_submissions=0`, `exit_intelligence=true`.
- ClickHouse `paper_closed_trade_ledger` / `order_execution_ledger`: 2 genuine paper executions (Dec 28 2026, both `BTCUSDT` LONG), `445a0e51…` (PnL `-0.9333 USD`, thesis invalidated) and `86c1ea47…` (PnL `+0.1559 USD`, `emergency_risk_limit`). No fabricated trades; no new positions during this audit because no opportunity cleared the Capital Gate.

## 7. Remaining Blockers and Explicit Gaps

1. **Event-loop p95 target not consistently met:** 76.7–196.5 ms during sustained soak (target <100 ms; p50 14–35 ms, end-of-soak p95 58.1 ms). Single ordered asyncio loop handling JSON (15% self-time), immutable freezing (5.5%) and Redis I/O. Fixing requires a faster JSON/immutable implementation or ordered stream partitioning — deferred to avoid ordering/OMS risk during acceptance.
2. **Scanner end-to-end p95 3243.7 ms** vs <100 ms for the measured *processing* stage. Processing stage target **is met** (`scanner_cpu_inline_compute` p95 15.7 ms, depth/liquidity p95 3.78 ms); remaining time is external exchange REST RTT (`scanner_*_context` p95 782–955 ms, MTF p95 516 ms) plus occasional event-loop bursts causing 9/1130 timeouts (0.80%), with confirmed recovery. Background pre-warming of REST context is a possible next optimization.
3. **Low trade frequency is an economic/strategy limitation, not a gate defect:** median expected net edge 0.075% against 0.175% friction; counterfactual markouts negative. Increasing frequency requires either strategy redesign or an approved financial-policy change — **explicitly not implemented**.
4. **Order-book coverage is intentionally Top-N** (anchor BTC + top 2 non-BTC, 3 fresh books at soak end, 45 symbols without live books, 1 stale). Stale/missing books are explicitly identified in health and never used for liquidity inference; sequence gaps suppress freshness until continuity is restored.
5. **Compose project labels remain split** (`aitos-paper-run` vs `aitos-audit`) by design/history; reconciler is unaffected.
6. **CI check-run `provider-adapter-platform-contract (macos-latest)`** was queued at last observation (not a failure; 19/19 completed checks green).

## 8. Final Success-Criteria Checklist

| # | Criterion | Status |
| --- | --- | --- |
| 1 | VPS runtime matches verified PR commit | **Met** |
| 2 | Deployment reproducible and rollback-capable | **Met** |
| 3 | All critical services healthy | **Met** |
| 4 | Scanner timeout/bottleneck resolved or conclusively explained | **Met** (IPC removed; remaining external REST latency explained) |
| 5 | Every candidate has traceable terminal outcome | **Met** (durable funnel + decision outcome ledger + enriched capital diagnostics) |
| 6 | Capital Gate validated against economic evidence | **Met** (replay + markouts; no policy change) |
| 7 | LONG and SHORT both evaluated correctly | **Met** (symmetric code; observed asymmetry explained by market regime) |
| 8 | Risk controls intact | **Met** (0 changes to thresholds/circuit breakers) |
| 9 | Execution lifecycle verified end to end | **Met** (2 genuine paper trades, 0 faults, 0 unresolved execution) |
| 10 | Event-loop and pipeline latency meet targets or justified limitations | **Partially met** (event-loop p95 76.7–196.5 ms; processing stage <100 ms met; limitations quantified in §7) |
| 11 | Full CI green | **Met** (19/19 check-runs success; 4109 pytest passed on CI-equivalent Python 3.12) |
| 12 | Paper smoke and soak pass | **Met** (5-min 10/10, 30-min 29/29, 0 degraded/restarts/OOM) |
| 13 | No critical unresolved production blocker | **Not claimed** — strategy edge and event-loop p95 remain as documented; system is **paper-ready, not live-production-ready** |

## 9. Evidence Index

- `docs/audit/production-readiness-baseline.md` + `evidence/baseline-health.json`, `baseline-metrics.json`
- `docs/audit/trading-funnel-root-cause.md`
- `docs/audit/performance-before-after.md` + `evidence/profile-main-final.speedscope.json`
- `docs/audit/deployment-verification.md`
- `docs/audit/evidence/smoke-c57d6d8f2cbb.jsonl`, `soak30-c57d6d8f2cbb.jsonl`, `soak-end-health.json`, `final-health.json`, `final-data-flow.json`, `final-metrics.txt`
