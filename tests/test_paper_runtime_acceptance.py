"""Regression tests for the fail-closed paper runtime acceptance gate."""

from __future__ import annotations

import cProfile
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from paper_runtime_acceptance import (  # noqa: E402
    _cpu_profile_summary,
    _redis_group_metrics,
    _resolve_redis_container,
    _resolve_redis_password,
    _runtime_callgraph_summary,
    _scanner_worker_cpu_profile_summary,
    _stack_summary,
    evaluate,
)


def _healthy_payload():
    payload = {
        "status": "healthy",
        "modules": [
            {
                "module_id": "data-ingestion-service",
                "details": {
                    "canonical_market_data": {
                        "health": {
                            "stale_event_ratio_60s": 0.01,
                            "stale_window_samples": 500,
                        },
                        "transport": {
                            "state": "connected",
                            "abnormal_close_count": 1,
                            "successful_handshakes": 100,
                            "max_ping_rtt_ms": 100,
                            "e2e_receive_percentiles": {
                                "source_age_ms": {
                                    "count": 100,
                                    "p50": 15,
                                    "p95": 30,
                                    "p99": 40,
                                    "max": 60,
                                },
                                "receive_wait_ms": {
                                    "count": 100,
                                    "p50": 1,
                                    "p95": 3,
                                    "p99": 5,
                                    "max": 8,
                                },
                            },
                        },
                    },
                    "canonical_persistence": {
                        "queue_wait": {
                            "count": 1,
                            "p50_ms": 10,
                            "p95_ms": 20,
                            "p99_ms": 30,
                            "max_ms": 40,
                        },
                        "batch_write": {
                            "count": 1,
                            "p50_ms": 50,
                            "p95_ms": 100,
                            "p99_ms": 150,
                            "max_ms": 200,
                        },
                        "table_write_latency": {
                            "market_event_versions": {
                                "count": 1,
                                "p50_ms": 10,
                                "p95_ms": 20,
                                "p99_ms": 30,
                                "max_ms": 40,
                            },
                            "trade_ticks": {
                                "count": 1,
                                "p50_ms": 10,
                                "p95_ms": 20,
                                "p99_ms": 30,
                                "max_ms": 40,
                            },
                            "order_book_snapshots": {
                                "count": 1,
                                "p50_ms": 10,
                                "p95_ms": 20,
                                "p99_ms": 30,
                                "max_ms": 40,
                            },
                        },
                        "repository_insert_round_trip": {
                            "trade_ticks": {
                                "count": 2,
                                "p50_ms": 10,
                                "p95_ms": 20,
                                "p99_ms": 30,
                                "max_ms": 40,
                                "insert_context_cache_hits": 1,
                                "insert_context_cache_misses": 1,
                                "insert_context_reuse_count": 1,
                                "insert_context_creation": {
                                    "count": 1,
                                    "p50_ms": 5,
                                    "p95_ms": 5,
                                    "max_ms": 5,
                                },
                            }
                        },
                    },
                },
            },
            {
                "module_id": "market-os-persistence",
                "details": {
                    "table_write_latency": {
                        "live_analytics_events": {
                            "count": 1,
                            "p50_ms": 10,
                            "p95_ms": 20,
                            "p99_ms": 30,
                            "max_ms": 40,
                        }
                    }
                },
            },
            {
                "module_id": "event-bus",
                "details": {
                    "consumed_events": 1000,
                    "acked_events": 1000,
                    "decoded_event_cache": {
                        "size": 1,
                        "max_entries": 4096,
                        "hits": 500,
                        "misses": 100,
                        "decode_latency": {
                            "count": 100,
                            "p50_ms": 0.1,
                            "p95_ms": 0.2,
                            "p99_ms": 0.3,
                            "max_ms": 0.5,
                        },
                        "handler_copy_latency": {
                            "count": 600,
                            "p50_ms": 0.1,
                            "p95_ms": 0.2,
                            "p99_ms": 0.3,
                            "max_ms": 0.5,
                        },
                    },
                    "consumer": {
                        "read_latency": {
                            "count": 1,
                            "p50": 5,
                            "p95": 10,
                            "p99": 15,
                            "max": 20,
                        },
                        "handler_latency": {
                            "count": 1,
                            "p50": 10,
                            "p95": 20,
                            "p99": 30,
                            "max": 40,
                        },
                        "ack_latency": {
                            "count": 1,
                            "p50": 5,
                            "p95": 10,
                            "p99": 15,
                            "max": 20,
                        },
                        "batch_size": {"p95": 10},
                    },
                    "publisher": {
                        "total_latency": {
                            "count": 1,
                            "p50": 10,
                            "p95": 20,
                            "p99": 30,
                            "max": 40,
                        },
                        "redis_execute_latency": {
                            "count": 1,
                            "p50": 10,
                            "p95": 20,
                            "p99": 30,
                            "max": 40,
                        },
                    },
                    "runtime_contention": {
                        "event_loop": {
                            "count": 1,
                            "p50_ms": 10,
                            "p95_ms": 20,
                            "p99_ms": 50,
                            "max_ms": 60,
                        }
                    },
                    "market_data_e2e": {
                        "event_loop": {"max_lag_ms": 50},
                        "recent_traces": [
                            {"topic": "market.book.snapshot", "latency_ms": 30},
                            {"topic": "market.trade", "latency_ms": 5},
                        ],
                    },
                },
            },
        ],
    }

    payload["modules"].append(
        {
            "module_id": "opportunity-scanner",
            "details": {
                "scan_runtime": {
                    "configured_timeout_seconds": 5.0,
                    "symbol_execution": {
                        "count": 100,
                        "p50_ms": 100,
                        "p95_ms": 500,
                        "p99_ms": 900,
                        "max_ms": 1200,
                    },
                }
            },
        }
    )
    return payload


def _redis_groups():
    return [
        {
            "stream": "stream:market.trade",
            "name": "scanner",
            "pending": 0,
            "lag": 0,
        }
    ]


def _diagnostics():
    return [
        {
            "message": "paper signal diagnostics",
            "symbol": symbol,
            "live_fresh": True,
            "market_source": "websocket",
            "depth_ofi_available": True,
        }
        for symbol in ("BTCUSDT", "ETHUSDT")
        for _ in range(20)
    ]


def test_acceptance_gate_passes_with_fresh_stable_market_data(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    blockers, _ = evaluate(
        _healthy_payload(),
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )
    assert blockers == []


def test_acceptance_requires_reusable_clickhouse_insert_context_for_repeated_writes():
    health = _healthy_payload()
    stats = health["modules"][0]["details"]["canonical_persistence"][
        "repository_insert_round_trip"
    ]["trade_ticks"]
    stats["insert_context_reuse_count"] = 0

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )

    assert any(
        "did not demonstrate reusable ClickHouse insert-context setup" in item
        for item in blockers
    )


def test_acceptance_blocks_missing_p99_in_latency_distribution():
    health = _healthy_payload()
    queue_wait = health["modules"][0]["details"]["canonical_persistence"]["queue_wait"]
    del queue_wait["p99_ms"]

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )

    assert any(
        "canonical persistence queue latency distribution is missing p99_ms" in item
        for item in blockers
    )


def test_acceptance_requires_synchronized_host_clock_for_exchange_age():
    blockers, _ = evaluate(
        _healthy_payload(),
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
        require_ntp_sync=True,
        ntp_synchronized="no",
    )

    assert any("host NTP synchronization is not confirmed" in item for item in blockers)


def test_acceptance_requires_exchange_websocket_receive_percentiles():
    health = _healthy_payload()
    del health["modules"][0]["details"]["canonical_market_data"]["transport"][
        "e2e_receive_percentiles"
    ]

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
        require_ws_receive_telemetry=True,
    )

    assert any(
        "missing Binance websocket receive-stage telemetry" in item for item in blockers
    )


def test_acceptance_blocks_missing_clickhouse_server_query_log_correlation():
    blockers, _ = evaluate(
        _healthy_payload(),
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
        require_clickhouse_server_latency=True,
    )

    assert any("missing ClickHouse server-side" in item for item in blockers)


def test_acceptance_requires_query_id_async_insert_and_flush_latency_distributions(
    monkeypatch,
):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    health = _healthy_payload()
    persistence = health["modules"][0]["details"]["canonical_persistence"]
    latency = {
        "count": 1,
        "p50_ms": 4.5,
        "p95_ms": 4.5,
        "p99_ms": 4.5,
        "max_ms": 4.5,
    }
    persistence["server_latency_snapshot"] = {
        "trade_ticks": {
            "status": "correlated",
            "async_insert_rows": [{"query_id": "query-1", "flush_query_id": "flush-1"}],
            "flush_query_rows": [{"query_id": "flush-1", "query_duration_ms": 1.25}],
            "source_query_latency": latency,
            "flush_query_latency": {
                "count": 1,
                "p50_ms": 1.25,
                "p95_ms": 1.25,
                "p99_ms": 1.25,
                "max_ms": 1.25,
            },
        }
    }

    blockers, notes = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
        require_clickhouse_server_latency=True,
    )

    assert blockers == []
    assert any(
        "ClickHouse server query/async-insert/flush latency" in item for item in notes
    )


def test_acceptance_gate_fails_when_scanner_uses_rest_and_is_stale(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    diagnostics = _diagnostics()
    for row in diagnostics:
        row["live_fresh"] = False
        row["market_source"] = "rest_fallback"
        row["depth_ofi_available"] = False
    blockers, _ = evaluate(_healthy_payload(), diagnostics, [], _redis_groups())
    assert any("live freshness" in item for item in blockers)
    assert any("REST fallback" in item for item in blockers)
    assert any("depth/OFI" in item for item in blockers)


def test_acceptance_gate_fails_closed_when_telemetry_is_missing(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    blockers, _ = evaluate({"modules": []}, [], [])
    assert any("insufficient scanner freshness evidence" in item for item in blockers)
    assert any("rolling 60-second stale-event ratio" in item for item in blockers)
    assert any("event-loop lag telemetry" in item for item in blockers)
    assert any("missing structured runtime log evidence" in item for item in blockers)


def test_acceptance_gate_rejects_transport_churn_and_latency(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    health = _healthy_payload()
    canonical = health["modules"][0]["details"]["canonical_market_data"]
    canonical["transport"].update(
        {"state": "error", "abnormal_close_count": 90, "successful_handshakes": 100}
    )
    health["modules"][2]["details"]["market_data_e2e"]["event_loop"][
        "max_lag_ms"
    ] = 3000
    runtime = [{"message": "Binance managed websocket error"} for _ in range(5)] + [
        {"stage": "orderbook_sequence_rebootstrap"} for _ in range(5)
    ]
    blockers, _ = evaluate(health, _diagnostics(), runtime, _redis_groups())
    assert any("transport state is error" in item for item in blockers)
    assert any("abnormal WebSocket close ratio" in item for item in blockers)
    assert any("WebSocket errors" in item for item in blockers)
    assert any("sequence reboots" in item for item in blockers)
    assert any("event-loop max lag" in item for item in blockers)


def test_acceptance_gate_rejects_redis_pending_and_lag(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    groups = _redis_groups()
    groups[0]["pending"] = 900
    groups[0]["lag"] = 5000
    blockers, _ = evaluate(_healthy_payload(), _diagnostics(), [], groups)
    assert any("Redis consumer-group pending" in item for item in blockers)
    assert any("Redis consumer-group lag" in item for item in blockers)


def test_acceptance_gate_fails_closed_on_incomplete_redis_metrics(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    groups = _redis_groups()
    groups[0]["lag"] = None
    blockers, _ = evaluate(_healthy_payload(), _diagnostics(), [], groups)
    assert any(
        "incomplete Redis consumer-group pending/lag evidence" in item
        for item in blockers
    )


def test_acceptance_gate_rejects_insufficient_stale_window_samples(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    health = _healthy_payload()
    health["modules"][0]["details"]["canonical_market_data"]["health"][
        "stale_window_samples"
    ] = 10
    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )
    assert any("insufficient rolling stale-event evidence" in item for item in blockers)


def test_acceptance_gate_rejects_event_loop_and_storage_tail_latency(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    health = _healthy_payload()
    event_bus = health["modules"][2]["details"]
    event_bus["runtime_contention"]["event_loop"].update(
        {"p95_ms": 250, "p99_ms": 1200}
    )
    event_bus["publisher"]["total_latency"]["p95"] = 400
    ingestion = health["modules"][0]["details"]
    ingestion["canonical_persistence"]["queue_wait"]["p95_ms"] = 600
    ingestion["canonical_persistence"]["batch_write"]["p95_ms"] = 5000
    analytics = health["modules"][1]["details"]["table_write_latency"]
    analytics["live_analytics_events"]["p95_ms"] = 3000

    blockers, _ = evaluate(health, _diagnostics(), [], _redis_groups())

    assert any("event-loop p95_ms" in item for item in blockers)
    assert any("event-loop p99_ms" in item for item in blockers)
    assert any("Redis publisher p95" in item for item in blockers)
    assert any("canonical persistence queue p95_ms" in item for item in blockers)
    assert any("canonical persistence batch p95_ms" in item for item in blockers)
    assert any("analytics persistence p95_ms" in item for item in blockers)


def test_acceptance_gate_requires_core_symbol_sample_coverage(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_CORE_SYMBOL_SAMPLES", "5")
    diagnostics = [
        {
            "message": "paper signal diagnostics",
            "symbol": "BTCUSDT",
            "live_fresh": True,
            "market_source": "websocket",
            "depth_ofi_available": True,
        }
        for _ in range(10)
    ]
    blockers, _ = evaluate(_healthy_payload(), diagnostics, [], _redis_groups())
    assert any("ETHUSDT has insufficient scanner evidence" in item for item in blockers)


def test_acceptance_gate_rejects_degraded_http_health_status(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    health = _healthy_payload()
    health["status"] = "degraded"
    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
        http_status="503",
    )
    assert any("health endpoint reports 'degraded'" in item for item in blockers)
    assert any("health endpoint HTTP status 503" in item for item in blockers)


def test_acceptance_gate_rejects_slow_consumer_ack_and_unacked_backlog(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    monkeypatch.setenv("AITOS_ACCEPTANCE_MAX_CONSUMER_ACK_P95_MS", "100")
    monkeypatch.setenv("AITOS_ACCEPTANCE_MAX_EVENTBUS_UNACKED", "10")
    health = _healthy_payload()
    event_bus = next(
        item for item in health["modules"] if item["module_id"] == "event-bus"
    )["details"]
    event_bus["consumer"]["ack_latency"]["p95"] = 150
    event_bus["consumed_events"] = 100
    event_bus["acked_events"] = 80
    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )
    assert any("EventBus durable ACK p95" in item for item in blockers)
    assert any("consumed-but-unacked events 20" in item for item in blockers)


def test_acceptance_requires_stall_stack_when_event_loop_lag_is_high(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "10")
    health = _healthy_payload()
    health["modules"][2]["details"]["market_data_e2e"]["event_loop"][
        "max_lag_ms"
    ] = 2500

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
        stack_summary={"sample_count": 0, "current_thread_top_frames": []},
    )

    assert any("no faulthandler stall-stack samples" in item for item in blockers)


def test_scanner_worker_cpu_profile_summary_merges_process_samples(tmp_path):
    def profiled_worker_work():
        return sum(range(10_000))

    for sequence in (1, 2):
        profiler = cProfile.Profile()
        profiler.runcall(profiled_worker_work)
        profiler.dump_stats(
            str(tmp_path / f"scanner-worker-1234-{sequence:03d}.pstats")
        )

    report = _scanner_worker_cpu_profile_summary(tmp_path, limit=5)

    assert report["sample_count"] == 2
    assert report["worker_process_count"] == 1
    assert any(
        item["function"] == "profiled_worker_work" for item in report["top_functions"]
    )


def test_runtime_callgraph_summary_reports_dynamic_edges_and_capture_window(tmp_path):
    path = tmp_path / "runtime-callgraph.json"
    path.write_text(
        json.dumps(
            {
                "snapshot": True,
                "unique_edge_count": 2,
                "call_count": 12,
                "capture_duration_seconds": 30.0,
                "dropped_edge_count": 0,
                "edges": [
                    {
                        "caller": "scanner.scan",
                        "callee": "features.compute",
                        "calls": 8,
                    },
                    {"caller": "features.compute", "callee": "amt.analyze", "calls": 4},
                ],
            }
        ),
        encoding="utf-8",
    )

    report = _runtime_callgraph_summary(path)

    assert report["snapshot"] is True
    assert report["unique_edge_count"] == 2
    assert report["call_count"] == 12
    assert report["capture_duration_seconds"] == 30.0
    assert report["top_edges"][0]["calls"] == 8


def test_stack_summary_extracts_current_event_loop_frames(tmp_path):
    runtime_log = tmp_path / "paper-runtime.log"
    runtime_log.write_text(
        "Timeout (0:00:05)!\n"
        "Thread 0x0000000000000001 (most recent call first):\n"
        '  File "/app/aitos/eventbus/consumer.py", line 41, in wait_for_event\n'
        "Current thread 0x0000000000000002 (most recent call first):\n"
        '  File "/app/aitos/intelligence/scanner.py", line 177, in _scan_symbol_impl\n'
        '  File "/app/aitos/intelligence/scanner.py", line 220, in build_features\n',
        encoding="utf-8",
    )

    summary = _stack_summary(runtime_log)

    assert summary["sample_count"] == 1
    assert summary["current_thread_top_frames"] == [
        {
            "frame": "/app/aitos/intelligence/scanner.py:177:_scan_symbol_impl",
            "count": 1,
        },
        {
            "frame": "/app/aitos/intelligence/scanner.py:220:build_features",
            "count": 1,
        },
    ]


def test_cpu_profile_summary_reports_function_level_cpu_cost(tmp_path):
    profile_path = tmp_path / "runtime.prof"

    def profiled_work():
        return sum(range(10_000))

    profiler = cProfile.Profile()
    profiler.runcall(profiled_work)
    profiler.dump_stats(str(profile_path))

    report = _cpu_profile_summary(profile_path, limit=5)

    assert report["total_calls"] > 0
    assert report["primitive_calls"] > 0
    assert report["total_cpu_seconds"] >= 0
    assert report["scope"].startswith("main runtime thread")
    assert report["top_functions"]
    assert any(item["function"] == "profiled_work" for item in report["top_functions"])


def test_acceptance_blocks_scanner_execution_that_misses_analysis_deadline():
    health = _healthy_payload()
    scanner = next(
        item for item in health["modules"] if item["module_id"] == "opportunity-scanner"
    )["details"]["scan_runtime"]["symbol_execution"]
    scanner.update({"p95_ms": 5600, "p99_ms": 6200, "max_ms": 7100})

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )

    assert any("scanner symbol execution p95_ms" in item for item in blockers)
    assert any("scanner symbol execution p99_ms" in item for item in blockers)
    assert any("scanner symbol execution max_ms" in item for item in blockers)


def test_acceptance_fails_closed_when_scanner_execution_samples_are_missing():
    health = _healthy_payload()
    scanner = next(
        item for item in health["modules"] if item["module_id"] == "opportunity-scanner"
    )["details"]["scan_runtime"]
    scanner["symbol_execution"]["count"] = 0

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )

    assert any("insufficient scanner execution samples" in item for item in blockers)


def test_acceptance_requires_measured_shared_decode_and_isolated_copy_cost(monkeypatch):
    monkeypatch.setenv("AITOS_ACCEPTANCE_MIN_SIGNAL_SAMPLES", "40")
    blockers, _ = evaluate(
        _healthy_payload(),
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
        require_shared_decode=True,
    )
    assert blockers == []


def test_acceptance_fails_closed_when_shared_decode_has_no_cache_hits():
    health = _healthy_payload()
    event_bus = next(
        item for item in health["modules"] if item["module_id"] == "event-bus"
    )["details"]
    event_bus["decoded_event_cache"]["hits"] = 0

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
        require_shared_decode=True,
    )

    assert any("no measured cross-group hits" in item for item in blockers)


def test_redis_password_missing_reports_clear_error(monkeypatch):
    monkeypatch.delenv("REDISCLI_AUTH", raising=False)
    monkeypatch.delenv("AITOS_REDIS_PASSWORD", raising=False)
    monkeypatch.delenv("REDIS_PASSWORD", raising=False)

    groups, error = _redis_group_metrics(container="custom-redis", password=None)

    assert groups is None
    assert error is not None
    assert "password" in error.lower()


def test_redis_group_metrics_accepts_custom_container_and_password(monkeypatch):
    monkeypatch.setenv("AITOS_REDIS_CONTAINER", "custom-redis")
    monkeypatch.setenv("REDISCLI_AUTH", "s3cret")

    assert _resolve_redis_container() == "custom-redis"
    assert _resolve_redis_password(None) == "s3cret"

    # Without docker available the function must degrade to an error string,
    # not raise, and must use the resolved container/password.
    groups, error = _redis_group_metrics()
    assert groups is None
    assert isinstance(error, str)


def test_acceptance_requires_p99_in_all_persistence_latency_distributions():
    health = _healthy_payload()
    persistence = health["modules"][0]["details"]["canonical_persistence"]
    del persistence["batch_write"]["p99_ms"]

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )

    assert any(
        "canonical persistence batch latency distribution is missing p99_ms"
        in item
        for item in blockers
    )


def test_acceptance_requires_p99_in_analytics_latency_distribution():
    health = _healthy_payload()
    analytics = health["modules"][1]["details"]["table_write_latency"][
        "live_analytics_events"
    ]
    del analytics["p99_ms"]

    blockers, _ = evaluate(
        health,
        _diagnostics(),
        [{"message": "paper signal diagnostics"}],
        _redis_groups(),
    )

    assert any(
        "analytics live_analytics_events latency distribution is missing p99_ms"
        in item
        for item in blockers
    )
