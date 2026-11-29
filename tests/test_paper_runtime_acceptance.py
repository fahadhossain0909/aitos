"""Regression tests for the fail-closed paper runtime acceptance gate."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from paper_runtime_acceptance import evaluate  # noqa: E402


def _healthy_payload():
    return {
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
                        },
                    }
                },
            },
            {
                "module_id": "event-bus",
                "details": {
                    "market_data_e2e": {
                        "event_loop": {"max_lag_ms": 50},
                        "recent_traces": [
                            {"topic": "market.book.snapshot", "latency_ms": 30},
                            {"topic": "market.trade", "latency_ms": 5},
                        ],
                    }
                },
            },
        ]
    }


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
            "live_fresh": True,
            "market_source": "websocket",
            "depth_ofi_available": True,
        }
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
    health["modules"][1]["details"]["market_data_e2e"]["event_loop"][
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
