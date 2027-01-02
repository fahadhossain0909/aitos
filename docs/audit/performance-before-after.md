# AITOS Performance — Before / After Evidence

- **Baseline runtime image:** `aitos:pr285-2bc39c2e` (`sha256:343aed58…`)
- **Final PR head / deployed image:** `c57d6d8f2cbb207ae089218cdbbfd37517a8bce4` / `aitos:pr285-c57d6d8f2cbb` (`sha256:cd262ad11e495a3898b7bcdc1cf70da6f210faeb1cbd388bd100219afc0bd10d`)
- **Evidence:** `docs/audit/evidence/baseline-health.json`, `final-health.json`, `final-data-flow.json`, `smoke-c57d6d8f2cbb.jsonl`, `soak30-c57d6d8f2cbb.jsonl`, `profile-main-20261230.speedscope.json`, `profile-main-afterC.speedscope.json`

## 1. Root-Cause Profile Evidence

`py-spy` speedscope capture of the main Python process (30 s @ 100 Hz, attached via an isolated `--pid=container:aitos-paper-run --cap-add=SYS_PTRACE` debug container, no modification to the running container):

- **Top self-time functions before:** `asyncio._SelectorSocketTransport._write_sendmsg` 4.9%, `freeze_scalar_mapping_sequence.<locals>.<genexpr>` (`aitos/core/immutable.py:130`) 4.7%, `JSONEncoder.iterencode` 2.2%, `JSONDecoder.raw_decode` 2.1%, `MarketDataGateway._latency_summary` 1.6%, `websockets.extensions.permessage_deflate.decode` 1.3%, `_WSReceiveProxy._record_message` 1.1%.
- **Top total-time call stacks:** `CanonicalMarketDataRuntime._run` 19.4%, `asyncio.wait_for` 16.3%, `redis.Retry.call_with_retry` 15.5%, `Redis.execute_command` 13.1%, `consumer_concurrency._consume_stream_owned` 11.4%.
- **Final main-thread profile** (`docs/audit/evidence/profile-main-final.speedscope.json`, 20 s @ 40 Hz): `JSONDecoder.raw_decode` 10.34%, `freeze_scalar_mapping_sequence` 4.73% + 0.77%, `JSONEncoder.iterencode` 4.60%, `_SelectorSocketTransport._write_sendmsg` 4.47%, `MarketDataGateway._latency_summary` 2.81%, `uuid4` 0.77%.
- **Scanner CPU worker profile:** 96.8% of samples in `multiprocessing.Queue.get` / `SemLock.__enter__` (idle), confirming the process pool was not CPU-starved — IPC was the bottleneck.
- **Scanner stage telemetry (initial post-instrumentation):** `scanner_cpu_worker_compute` p50 3.7 ms / p95 15.7 ms vs `scanner_cpu_executor_overhead` p50 33.7 ms / p95 954.8 ms. Local benchmark of `compute_scanner_feature_bundle` (100 klines, 500 trades, 100-level book) = **4.49 ms inline**.

**Conclusion:** Process-pool offload for small pure feature kernels was net negative (~200× IPC overhead vs compute). REST context fetches (3 × ~250 ms) + MTF REST (2 batches of ~250 ms due to `htf_fetch_concurrency=4` vs 6 required timeframes) + ticker-batch normalization sharing the same process pool caused the 4–5 s symbol p95.

## 2. Measured Improvements

| Metric | Baseline (`2bc39c2e`) | Final (`c57d6d8f2cbb`) | Change |
| --- | ---: | ---: | --- |
| Scanner symbol execution p50 | 1484.7 ms | 1067.8 ms | -28% |
| Scanner symbol execution p95 | 4383.3 ms | 3125.0 ms | -29% |
| Scanner symbol execution max | 5642.5 ms | 14131.9 ms (single outlier under sustained load) | see note |
| Scanner batch execution p95 | 4659.5 ms | 3771.7 ms | -19% |
| Scanner timeouts / scanned symbols | 9 / 406 (2.22%) | 7 → 9 over 1022 → ~1130 symbols (0.68% → 0.80%) | -64% to -69% timeout rate |
| `scanner_cpu_feature_bundle` p95 | 972.1 ms (process IPC) | 32.1 ms (inline, p50 12.6 ms) | -97% |
| `scanner_cpu_inline_compute` p95 | n/a | 15.7 ms | processing-stage target met |
| `scanner_depth_and_liquidity_analysis` p95 | 733.1 ms | 3.78 ms | -99.5% |
| `scanner_multi_timeframe_analysis` p50 / p95 | 401.6 / 514.8 ms | 289.8 / 516.3 ms | -28% p50 |
| Redis publish p95 | 263.5 ms | 138.8 ms | -47% |
| Redis consumer read p95 | 213.0 ms | 190.2 ms | -11% |
| Redis consumer ACK p95 | 200.5 ms | ~85 ms (mid-run) | -58% |
| Event-loop max lag | 7188.7 ms | 2377.1 ms | -67% |
| Event-loop p95 lag | not instrumented | 76.7–196.5 ms (soak mean 141.0 ms; smoke max 101.4 ms) | target not consistently met |
| Paper container CPU | 105.6% | ~110% (1 core of 6) | stable, justified |
| Paper container memory | 1015 MiB / 2 GiB | 1069 MiB / 2 GiB | stable |

Intermediate measurement after Phase C (before sustained soak): symbol p50 828.3 ms, p95 1364.2 ms, 0 timeouts over 8 symbols; `scanner_cpu_feature_bundle` p95 11.42 ms; `scanner_depth_and_liquidity_analysis` p95 1.37 ms; Redis publish p95 84.3 ms; event-loop max lag 645.0 ms. Sustained soak (1.6 M events, 1022 symbol scans) shows rest of the latency is exchange REST network RTT + event-loop bursts.

## 3. CPU Distribution

| Container | Baseline CPU | Final CPU | Baseline Mem | Final Mem |
| --- | ---: | ---: | ---: | ---: |
| `aitos-paper-run` | 105.6% | 110.4% | 1015 MiB | 1069 MiB |
| `aitos-paper-run-postgres` | 9.6% | 9.6% | 169 MiB | 184 MiB |
| `aitos-paper-run-redis` | 20.4% | 26.3% | 205 MiB | 220 MiB |
| `aitos-paper-run-clickhouse` | 33.1% | 49.7% | 667 MiB | 889 MiB |
| `aitos-paper-run-neo4j` | 2.7% | 2.3% | 883 MiB | 654 MiB |

Six logical CPUs, cgroup quota unlimited, `cpu_throttled_fraction=0.0`. The main asyncio loop uses ~1 core continuously to order, normalize, freeze, JSON-serialize and publish ~10k market events/s. Scanner workers are now idle (no IPC waste); small feature kernels execute inline in ~4–16 ms. Offloading JSON/serialization to extra processes was rejected because measured IPC cost exceeds compute and would break event ordering/idempotency guarantees.

## 4. Remaining Limitations (quantified)

1. **Scanner end-to-end p95 3125 ms vs <100 ms target for measured processing stage:** Processing stage achieved (`scanner_cpu_inline_compute` p95 15.7 ms, `scanner_depth_and_liquidity_analysis` p95 3.78 ms). Remaining latency is external network I/O: `scanner_kline_context` p95 781.8 ms, `scanner_funding_context` p95 951.3 ms, `scanner_open_interest_context` p95 955.2 ms, `scanner_multi_timeframe_analysis` p95 516.3 ms. Background pre-warming of REST context caches could further reduce end-to-end latency but was not introduced during acceptance to avoid new staleness/determinism risk.
2. **Event-loop p95 lag exceeds 100 ms under sustained soak** (soak range 76.7–196.5 ms, mean 141.0 ms; p50 14.4–34.7 ms; historical max 12,083.7 ms): attributed to JSON decode/encode (15% combined self-time), immutable freezing (5.5%) and Redis I/O on the single ordered event loop. **Acceptance criterion 10 is only partially met** for event-loop p95; further progress requires either a faster JSON/immutable-freeze implementation (e.g. orjson / Rust extension) or partitioning market-data streams, which risks ordering/OMS correctness.
3. **7 → 9 scanner timeouts** during 30-minute soak (`scanner_between_stages`, `scanner_multi_timeframe_analysis`): caused by exchange REST latency spikes up to 2.6 s; recovery is confirmed — subsequent scans complete normally and generate candidates, with no permanent stop.
4. **WebSocket freshness:** 7 `freshness_drops` / 6 `publish_errors` over 1.61 M events (queued market event age 12.9 s > 10 s threshold during bursts); `stale_event_ratio_60s=0.0` at observation time.

## 5. Changes That Produced These Gains

- `aitos/intelligence/scanner_cpu.py`: inline execution of bounded pure feature kernels (p95 IPC 955 ms → p95 compute 15.7 ms); keep process pool for oversized/generic kernels.
- `aitos/intelligence/scanner.py`: parallel `klines`+`funding`+`open_interest` context fetch, bounded context timeouts, `htf_fetch_concurrency` aligned to 6 required timeframes, per-stage timing and bounded per-symbol diagnostics, non-blocking health diagnostics refresh.
- `aitos/intelligence/universe_market_context.py`: ticker batch normalization inline (~3 ms) instead of sharing the scanner's spawned process pool.
- `aitos/config/tuning.py`: `htf_fetch_concurrency` default 4 → 6 (bounded to required timeframe count, request budget unchanged).
- `aitos/intelligence/live_scanner.py`: sequence-gap recovery guard (`awaiting_book_recovery`) so gapped books cannot be treated as fresh.
- `aitos/health_server.py`: `/health/live`, `/health/ready` aliases, dependency-aware `readiness_summary`, continuous event-loop lag percentile sampler.
