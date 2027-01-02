import json
from io import BytesIO
from urllib.error import HTTPError

from scripts import latency_stability_acceptance
from scripts.latency_stability_acceptance import (
    _extract_health,
    _fetch_health_snapshot,
    _parse_size,
    _thread_cpu_percent,
    evaluate_samples,
)

CONTAINERS = (
    "aitos-paper-run",
    "aitos-paper-run-redis",
    "aitos-paper-run-clickhouse",
    "aitos-paper-run-neo4j",
)


def _sample(phase, index, *, event_loop_p95=40.0, dropped=0, memory=1024**3):
    return {
        "sampled_at_utc": f"2026-12-31T00:{index:02d}:00+00:00",
        "phase": phase,
        "health_http_code": 200,
        "health_status": "healthy",
        "startup_ready": True,
        "event_loop_p95_ms": event_loop_p95,
        "event_loop_p99_ms": 400.0,
        "event_loop_max_ms": 500.0,
        "scanner_symbol_p95_ms": 1800.0,
        "scanner_stage_latency": {
            "scanner_cpu_feature_bundle": {
                "count": 10,
                "p50_ms": 12.0,
                "p95_ms": 20.0,
                "p99_ms": 25.0,
                "max_ms": 30.0,
            }
        },
        "scanner_stage_p95_max_ms": 20.0,
        "scanner_stage_p99_max_ms": 25.0,
        "scanner_timeouts": 0.0,
        "scanner_cpu_inline_calls": 10.0,
        "scanner_cpu_process_pool_completed": 0.0,
        "persistence_batch_write_p95_ms": 120.0,
        "persistence_batch_fill_wait_p95_ms": 50.0,
        "persistence_durable_completion_p95_ms": 80.0,
        "persistence_repository_insert_p95_ms": 60.0,
        "persistence_inbox_registration_p95_ms": 10.0,
        "persistence_inbox_batch_freeze_p95_ms": 10.0,
        "persistence_inbox_claim_p95_ms": 10.0,
        "persistence_inbox_projection_p95_ms": 10.0,
        "persistence_inbox_completion_p95_ms": 10.0,
        "persistence_queue_depth": 0.0,
        "gateway_publisher_p95_ms": 50.0,
        "gateway_queue_wait_p95_ms": 5.0,
        "clickhouse_table_write_p95_ms": 60.0,
        "clickhouse_pending_rows": 0.0,
        "gateway_degraded": False,
        "gateway_last_error_stage": None,
        "app_thread_cpu_by_last_cpu_percent": {"cpu0": 50.0},
        "app_thread_cpu_top": [
            {
                "pid": 1,
                "tid": 1,
                "last_cpu": "cpu0",
                "name": "python3",
                "cpu_percent": 50.0,
            }
        ],
        "gateway_publish_errors": 0,
        "gateway_dropped_events": 0,
        "gateway_freshness_drops": 0,
        "gateway_rejected_events": 0,
        "gateway_stale_events": 0,
        "gateway_source_age_ms": 100.0,
        "gateway_publish_to_now_age_ms": 100.0,
        "clickhouse_errors": 0,
        "clickhouse_failed_rows_total": 0,
        "trade_stream_dropped": dropped,
        "trade_persistence_dropped": 0,
        "event_bus_handler_failures": 0,
        "event_bus_dlq_events": 0,
        "event_bus_trimmed_unread": 0,
        "persistence_errors": 0,
        "containers": {
            name: {
                "status": "running",
                "health": "healthy",
                "restarts": 0,
                "oom": False,
                "memory_bytes": memory,
                "cpu_percent": 25.0,
            }
            for name in CONTAINERS
        },
    }


def _stable_samples():
    return [
        *[_sample("smoke", index) for index in range(5)],
        *[_sample("soak", index + 5) for index in range(30)],
    ]


def test_extract_health_preserves_scanner_stage_latency():
    health = {
        "modules": [
            {
                "module_id": "opportunity-scanner",
                "details": {
                    "scan_runtime": {
                        "stage_latency": {
                            "scanner_cpu_feature_bundle": {
                                "count": 10,
                                "p50_ms": 12.0,
                                "p95_ms": 20.0,
                                "p99_ms": 25.0,
                                "max_ms": 30.0,
                            }
                        }
                    }
                },
            },
            {
                "module_id": "risk-engine",
                "status": "unhealthy",
                "details": {},
            },
            {
                "module_id": "data-ingestion-service",
                "details": {
                    "canonical_persistence": {
                        "table_write_latency": {
                            "market_event_versions": {"p95_ms": 30.0, "max_ms": 50.0}
                        },
                        "inbox_stage_latency": {
                            "registration": {"count": 10, "p95_ms": 12.0},
                            "batch_freeze": {"count": 10, "p95_ms": 13.0},
                            "claim": {"count": 10, "p95_ms": 14.0},
                            "projection": {"count": 10, "p95_ms": 15.0},
                            "completion": {"count": 10, "p95_ms": 16.0},
                        }
                    }
                },
            },
        ]
    }

    metrics = _extract_health(health)
    assert (
        metrics["scanner_stage_latency"]["scanner_cpu_feature_bundle"]["p95_ms"] == 20.0
    )
    assert metrics["scanner_stage_p95_max_ms"] == 20.0
    assert metrics["scanner_stage_p99_max_ms"] == 25.0
    assert metrics["persistence_inbox_registration_p95_ms"] == 12.0
    assert metrics["persistence_inbox_completion_p95_ms"] == 16.0
    assert metrics["clickhouse_table_write_p95_ms"] == 30.0
    assert metrics["critical_unhealthy_modules"] == ["risk-engine"]


def test_thread_cpu_percent_reports_main_loop_and_worker_cores():
    previous = {
        "100:100": (100, 2, "python3"),
        "100:101": (200, 1, "worker"),
    }
    current = {
        "100:100": (150, 2, "python3"),
        "100:101": (250, 1, "worker"),
    }

    by_core, top = _thread_cpu_percent(previous, current, elapsed_seconds=1.0)

    assert by_core == {"cpu1": 50.0, "cpu2": 50.0}
    assert top[0]["name"] == "python3"
    assert top[0]["cpu_percent"] == 50.0


def test_parse_docker_memory_sizes():
    assert _parse_size("1.25GiB / 15.6GiB") == int(1.25 * 1024**3)
    assert _parse_size("512MiB / 2GiB") == 512 * 1024**2
    assert _parse_size("1024B / 2GiB") == 1024
    assert _parse_size("not-a-size") is None



def test_degraded_http_503_health_snapshot_is_parsed(monkeypatch):
    payload = json.dumps({"status": "degraded", "startup_ready": True}).encode()
    error = HTTPError(
        "http://127.0.0.1:18092/health",
        503,
        "Service Unavailable",
        {},
        BytesIO(payload),
    )

    def raise_degraded_response(*args, **kwargs):
        raise error

    monkeypatch.setattr(latency_stability_acceptance, "urlopen", raise_degraded_response)

    status, data = _fetch_health_snapshot("http://127.0.0.1:18092/health")

    assert status == 503
    assert data["status"] == "degraded"
    assert data["startup_ready"] is True


def test_degraded_ready_smoke_is_safe_to_continue_to_soak():
    samples = _stable_samples()
    for sample in samples[:5]:
        sample["health_http_code"] = 503
        sample["health_status"] = "degraded"

    report = evaluate_samples(samples, require_soak=False)

    assert report["passed"] is False
    assert report["safe_to_continue"] is True
    assert report["fatal_failures"] == []
    assert any("health probe is degraded" in item for item in report["warnings"])


def test_critical_module_unhealthy_is_not_safe_to_continue():
    samples = _stable_samples()
    samples[0]["critical_unhealthy_modules"] = ["risk-engine"]

    report = evaluate_samples(samples, require_soak=False)

    assert report["passed"] is False
    assert report["safe_to_continue"] is False
    assert any(
        "critical modules unhealthy" in item for item in report["fatal_failures"]
    )


def test_unhealthy_runtime_is_not_safe_to_continue():
    samples = _stable_samples()
    samples[0]["health_http_code"] = 503
    samples[0]["health_status"] = "unhealthy"

    report = evaluate_samples(samples, require_soak=False)

    assert report["passed"] is False
    assert report["safe_to_continue"] is False
    assert any("overall health was unhealthy" in item for item in report["fatal_failures"])

def test_stable_smoke_and_soak_pass():
    report = evaluate_samples(_stable_samples())
    assert report["passed"] is True
    assert report["smoke_samples"] == 5
    assert report["soak_samples"] == 30


def test_latency_rising_during_soak_fails_even_when_smoke_passes():
    samples = _stable_samples()
    for sample in samples[-5:]:
        sample["event_loop_p95_ms"] = 90.0

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any(
        "event_loop_p95_ms degraded over time" in item for item in report["failures"]
    )


def test_durable_persistence_completion_latency_rising_fails():
    samples = _stable_samples()
    for sample in samples[-5:]:
        sample["persistence_durable_completion_p95_ms"] = 250.0

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any(
        "persistence_durable_completion_p95_ms degraded over time" in item
        for item in report["failures"]
    )


def test_gateway_publisher_latency_rising_during_soak_fails():
    samples = _stable_samples()
    for sample in samples[-5:]:
        sample["gateway_publisher_p95_ms"] = 200.0

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any(
        "gateway_publisher_p95_ms degraded over time" in item
        for item in report["failures"]
    )


def test_clickhouse_write_latency_rising_during_soak_fails():
    samples = _stable_samples()
    for sample in samples[-5:]:
        sample["clickhouse_table_write_p95_ms"] = 200.0

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any(
        "clickhouse_table_write_p95_ms degraded over time" in item
        for item in report["failures"]
    )


def test_event_loss_counter_increase_fails():
    samples = _stable_samples()
    samples[-1]["trade_stream_dropped"] = 1

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any("trade_stream_dropped" in item for item in report["failures"])


def test_gateway_publish_error_counter_increase_fails():
    samples = _stable_samples()
    samples[-1]["gateway_publish_errors"] = 1

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any("gateway_publish_errors" in item for item in report["failures"])


def test_gateway_degraded_state_fails_even_without_counter_delta():
    samples = _stable_samples()
    samples[-1]["gateway_degraded"] = True
    samples[-1]["gateway_last_error_stage"] = "rest_fallback"

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any(
        "gateway was degraded (rest_fallback)" in item for item in report["failures"]
    )


def test_missing_scanner_stage_metrics_fail_acceptance():
    samples = _stable_samples()
    samples[-1]["scanner_stage_p95_max_ms"] = None

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any(
        "scanner_stage_p95_max_ms was missing" in item for item in report["failures"]
    )


def test_persistence_histogram_warmup_is_allowed_only_for_first_two_smoke_samples():
    samples = _stable_samples()
    missing = (
        "persistence_batch_write_p95_ms",
        "persistence_durable_completion_p95_ms",
        "persistence_inbox_batch_freeze_p95_ms",
    )
    for key in missing:
        samples[0][key] = None
        samples[1][key] = None
    report = evaluate_samples(samples)
    assert report["passed"] is True

    samples[2][missing[0]] = None
    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any(missing[0] in item for item in report["failures"])


def test_event_loop_p99_growth_and_long_scanner_tail_fail_soak():
    samples = _stable_samples()
    for sample in samples[-5:]:
        sample["event_loop_p99_ms"] = 700.0
        sample["scanner_stage_p99_max_ms"] = 25000.0
        sample["event_loop_max_ms"] = 25000.0

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any(
        "event_loop_p99_ms degraded over time" in item for item in report["failures"]
    )
    assert any(
        "scanner_stage_p99_max_ms degraded over time" in item
        for item in report["failures"]
    )
    assert any(
        "event_loop_max_ms degraded over time" in item for item in report["failures"]
    )


def test_scanner_timeouts_fail_soak():
    samples = _stable_samples()
    samples[-1]["scanner_timeouts"] = 1.0

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert "counter increased during validation: scanner_timeouts" in report["failures"]


def test_container_restart_fails():
    samples = _stable_samples()
    samples[-1]["containers"]["aitos-paper-run"]["restarts"] = 1

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any("restart count changed" in item for item in report["failures"])


def test_unbounded_container_memory_growth_fails():
    samples = _stable_samples()
    for sample in samples[-5:]:
        sample["containers"]["aitos-paper-run"]["memory_bytes"] = int(1.5 * 1024**3)

    report = evaluate_samples(samples)
    assert report["passed"] is False
    assert any("memory grew" in item for item in report["failures"])
