# AITOS Trading Funnel — Root Cause Analysis

- **Date:** 2026-12-30 (UTC)
- **Evidence:** `docs/audit/evidence/baseline-health.json`, live `/health` and `directional_funnel.sqlite3`, `candidate_outcomes.sqlite3`, `scripts/analyze_capital_gate_replay.py`

## 1. Trace Topology (source-verified)

```
Market Data (CanonicalMarketDataRuntime / Binance WS)
  → Redis stream (market.trade, market.book.snapshot, ...)
  → LiveScannerCache (websocket-only freshness gate)
  → OpportunityScanner.iter_candidate_batches() / scan_symbol()
      ├─ scanner_batch (timeout / exception)
      ├─ scanner_candidate → scanner_score_gate → ranking_gate
      ├─ direction_selection → directional_gate
      ├─ mtf_gate
      ├─ execution_quality_gate
      ├─ liquidity_depth_gate
      └─ scanner_terminal (reason for every rejected candidate)
  → capital_runtime.install_capital_guard(TradeLifecycle.submit_opportunity)
      ├─ risk_gate (hard limits)
      ├─ capital_gate (CapitalGateway: age/decay, circuit breaker,
      │                CapitalObjective, CapitalAllocator,
      │                PortfolioProtection, reservation)
      └─ lifecycle_open → TradeLifecycle → execution intent → simulated fill
```

Stage attribution is written durably to `DirectionalFunnelStore` (`aitos/intelligence/opportunity_outcomes.py`) and to `DecisionOutcomeLedger` (`aitos/statistics/decision_ledger.py`) before the optional async funnel projection queue.

## 2. Stage-by-Stage Event Counts (baseline cumulative)

| Stage | Events | LONG A / R | SHORT A / R | Dominant rejection |
| --- | ---: | ---: | ---: | --- |
| `scanner_batch` | 1842 | 0 / 921 | 0 / 921 | `scan_timeout` (1842 total) |
| `scanner_candidate` | 2073 | 1713 / 0 | 360 / 0 | — |
| `scanner_score_gate` | 2056 | 1697 / 2 | 250 / 107 | `composite_score_below_threshold` |
| `direction_selection` | 13456 | 9817 / 0 | 839 / 0 | `UNKNOWN:no_directional_setup` 2800 |
| `directional_gate` | 27106 | 9901 / 3679 | 840 / 12686 | `cvd_below_directional_threshold`, `higher_structure_bias_conflict` |
| `mtf_gate` | 10406 | 7803 / 1783 | 489 / 331 | `countertrend_without_confirmed_reversal` |
| `liquidity_depth_gate` | 3440 | 1761 / 1223 | 373 / 83 | `liquidity_quality_below_floor` |
| `execution_quality_gate` | 8237 | 3007 / 4742 | 463 / 25 | `adverse_flow_without_price_progress` |
| `ranking_gate` | 1947 | 1697 / 0 | 250 / 0 | — |
| `historical_intelligence` | 1947 | 1697 / 0 | 250 / 0 | evidence-only |
| `capital_gate` | 177 | **2 / 174** | **0 / 1** | `loss_probability_above_limit` etc. |
| `risk_gate` | 177 | 176 / 0 | 1 / 0 | **0 rejections** |
| `lifecycle_open` | 2 | 2 / 0 | 0 / 0 | — |
| `scanner_terminal` | 10921 | 0 / 7703 | 0 / 434 | `adverse_flow_without_price_progress`, `mtf_rejected`, `no_direction_selected` |

**Exact point where opportunities disappear:** `capital_gate` (175 of 177 rejected; Risk Gate accepted 100% of what reached it). Upstream, `scanner_batch` timeouts (1842 synthetic LONG+SHORT rejections) prevented candidates from being generated when scan duration exceeded 5 s; this was remediated in Phase C (0 timeouts after deployment of `612a890e`).

## 3. Capital Acceptance Gate — Economic Evidence

`scripts/analyze_capital_gate_replay.py` on authoritative SQLite copies:

- 182 `capital_gate` events: 179 LONG rejected, 1 SHORT rejected, 2 LONG authorized.
- Rejection reasons:
  - `loss_probability_above_limit`: 102
  - `net_edge_below_minimum; loss_probability_above_limit`: 31
  - `net_edge_below_minimum; expected_return_below_minimum; loss_probability_above_limit`: 26
  - `net_edge_below_minimum; expected_return_below_minimum`: 9
  - `opportunity not allocated`: 7 (concurrency/concentration)
  - `net_edge_below_minimum`: 5
  - `capital_authorized`: 2
- `expected_net_edge_pct`: p10 `-0.0172%`, p50 `+0.0752%`, p90 `+0.1784%` vs `min_net_edge_pct=0.05%`.
- `total_cost_pct`: `0.175%` uniformly (fee 10 bps + liquidity/volatility-adjusted slippage 7.5 bps).
- Matched scanner `composite_score`: p10 `63.76`, p50 `67.16`, p90 `70.44` → implied `1 - score/100` loss probability p50 `0.3292` vs `max_loss_probability=0.35`.
- Counterfactual markouts of 4,230 rejected candidates (`candidate_outcomes.sqlite3`):
  - 60 s: mean signed return `-0.01618%`, positive rate `38.8%`
  - 300 s: mean signed return `-0.01698%`, positive rate `39.2%`
  - 900 s: mean signed return `-0.02453%`, positive rate `39.4%`

**Conclusion:** The Capital Gate is enforcing capital protection against opportunities whose first-TP gross return (~0.3%) barely exceeds 0.175% friction plus expected stop loss (~0.3% × ~0.33 = 0.1%), leaving median net edge 0.075%. Counterfactual markouts confirm rejected candidates have negative mean forward returns. **No threshold was lowered and no protection was disabled.**

### Verified implementation observations (not policy defects)

1. `raw_loss_probability` defaults to `1 - confidence` where `confidence = scanner_composite_score / 100` (`scanner.py:to_opportunity`, `capital_runtime.py:453-458`). This is an uncalibrated heuristic proxy; `ProbabilityCalibrator` has 0 observations because only 2 closed trades exist (`calibration_min_samples=50`). A properly calibrated downside probability from `statistical_forecast` (~0.53 in executed trades) is *higher*, so correcting this would tighten rather than loosen decisions. We therefore did **not** change the probability model, and instead added full provenance and economic diagnostics to every capital-gate funnel event (`loss_probability_source`, `predicted_loss_probability`, `calibration_samples`, gross return, expected loss, fee/slippage/funding, composite/growth/protection scores, candidate ID).
2. `execution_cost_bps` clamps `volatility_score` to `[0, 1]`. `_portfolio_consensus` normalizes `volatility_percentile / 100` when available; if absent, `agent_consensus["volatility_score"]` (0–10 scale) clamps to 1.0 → conservative maximum slippage (2×), which can only prevent trades, never admit unsafe ones. Documented as a conservative fallback.
3. LONG/SHORT component scoring is symmetric (`scanner.py:2409-2515`). The observed SHORT scarcity originates upstream in `directional_gate` (`cvd_below_directional_threshold` 12,686 SHORT vs 1,601 LONG) in a rising market, plus `scanner_score_gate` (107/357 SHORT rejected vs 2/1699 LONG). Both sides are evaluated by the same capital and risk logic.

## 4. Execution Lifecycle Evidence

Two genuine paper executions (both `BTCUSDT` LONG, Dec 28 2026) exist in ClickHouse `paper_closed_trade_ledger` and `order_execution_ledger`:
- `445a0e51c00cd84f294c62da`: entry 48645.2 → exit 48407.6, PnL `-0.9333 USD`, exit `POSITION_MONITOR:exit_candidate ... thesis_invalidated`.
- `86c1ea478369d222cd1bfdde`: entry 48626.3 → exit 48666.0, PnL `+0.1559 USD`, exit `emergency_risk_limit`.

`trade-lifecycle`: `open_trades=0`, `closed_trades=2`, `unresolved_execution=false`, `execution_faults=0`, `live_submissions=0`. No execution intents are stuck; PostgreSQL `aitos_oms_execution_intents` is empty on this stack because paper execution uses the process-local ledger and ClickHouse projection, not the optional Postgres OMS backend.

## 5. Instrumentation Added

- `aitos/intelligence/capital_runtime.py`: `_capital_gate_diagnostics()` enriches every `capital_gate` funnel event with full economic inputs and probability provenance (observational only).
- `aitos/intelligence/scanner.py`: bounded `last_symbol_diagnostics` (symbol, status, latency, timeout stage, last completed stage) in `scan_runtime`, and timed instrumentation of `scanner_cpu_feature_bundle`, `scanner_multi_timeframe_analysis`, `scanner_depth_and_liquidity_analysis` for accurate timeout attribution.
- `tests/test_capital_runtime.py::test_capital_gate_records_full_economic_diagnostics` verifies attribution.

## 6. Remaining Business Limitation

The strategy currently generates too few opportunities with positive expected net edge to trade frequently. This is an **economic/strategy-quality limitation**, not a gate defect: median expected net edge is 0.075% against 0.175% friction, and rejected-candidate markouts are negative. Increasing trade frequency would require either a strategy redesign (better entry edge / wider first target) or a deliberate financial-policy change (e.g. fee/slippage assumptions or thresholds). Per the safety directive, **neither was implemented without approval**; this is recorded as an explicit remaining blocker in the final report.


## 7. 2027-01-01 — Short-horizon opportunity selection remediation

The repeat-symbol investigation found that the live scanner did discover and analyse many symbols, but the live-universe score still assigned 35% to 24h quote liquidity and the staged path reserved a deep-analysis slot for the market reference. The reference symbol is now fetched independently for market context and is not forced into Top-50 or Top-2.

The revised opportunity score is short-horizon first: 1m/5m momentum (45%) and short-range/volatility fit (25%) are primary; spread (20%) remains an execution-quality input; 24h quote liquidity (5%) and 24h trade-count activity (5%) are capped secondary context. A cold-start penalty is applied until the ticker history has enough observations for the 1m and 5m baselines. The candidate rotation now distributes both deep-analysis slots across the live Top-10 cohort, rather than pinning BTC and rotating only one challenger.

After short-horizon discovery, promoted candidates continue through multi-timeframe historical enrichment. The default HMIE timeframes are 5m, 15m, 1h and 4h; 1h/4h are therefore confirmation/context evidence after promotion, not expensive all-universe polling. Ranking and deep-cohort symbols/scores are now emitted in structured logs so the full funnel can be compared with Capital Gate events.

Regression coverage now checks that a lower-volume current mover outranks a dormant 24h volume leader, cold-start symbols are penalized, a low-ranked reference does not consume a tradable slot, and both deep-analysis slots rotate through the Top-10 cohort. CI must still execute on this updated PR head before deployment; the staging runtime remains on an older image and must not be treated as validation of these changes.


### Remaining acceptance blockers

- Gateway's server-level Backups with restore tests add-on remains disabled. A fresh local backup was created at `/home/aitos/aitos-backups/20270101T104204Z` (1.9 GB), including the PostgreSQL OMS dump. SHA256 verification and an isolated restore drill passed: Redis restored 136 keys, PostgreSQL restored 15 tables, ClickHouse restored 37 tables, and Neo4j's `neo4j` and `system` databases both passed isolated recovery and consistency checks. This local backup does not replace off-server snapshots; the account owner still needs to enable/configure the Gateway backup add-on.
- Neo4j's online file-level snapshot was successfully recovered in an isolated copy and consistency-checked. This is evidence of recoverability for this snapshot, not a substitute for a transaction-aware, off-server backup policy.
- The current staging Paper image remains older than this PR branch (runtime commit `32b65685`). A post-backup runtime recheck found `/live` HTTP 200 but `/ready` HTTP 503 and `/health` degraded; the last 10-minute log window contained 37 chronology rejections and 37 handler-failure events. Paper CPU was about 105% and Redis about 40% at the sampled instant. No Paper restart was performed during this remediation; Docker lifecycle events show no Paper start/die event during the last six hours and no OOM record. Deploying the new immutable image still requires an approved maintenance/restart window and a verified rollback path.
- The latest scanner/compose/backup changes have passed the full market-data and backend regression suites; the final PR CI matrix is still being rerun after the Neo4j restore-drill enhancement. Staging smoke and 30-minute soak remain pending deployment approval.
