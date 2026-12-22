from scripts.collect_venue_recovery_evidence import (
    _extract_venue_metrics,
    collect,
)


def _health(transport):
    return {
        "status": "healthy",
        "modules": [
            {
                "module_id": "data-ingestion-service",
                "details": {"canonical_market_data": {"transport": transport}},
            }
        ],
    }


def test_bybit_and_okx_recovery_collector_requires_post_reconnect_snapshot():
    for venue in ("bybit", "okx"):
        metrics = _extract_venue_metrics(
            _health(
                {
                    "adapter_recovery": {
                        "venue": venue,
                        "market_type": "perpetual",
                        "streams": {
                            "_parse_trade": {
                                "recovery_count": 2,
                                "recovery_latency": {
                                    "count": 2,
                                    "p50_seconds": 0.4,
                                    "p95_seconds": 0.8,
                                    "p99_seconds": 0.85,
                                    "max_seconds": 0.9,
                                },
                            },
                            "_parse_book": {
                                "recovery_count": 1,
                                "sequence_resync_after_reconnect_successes": 1,
                                "sequence_resync_failures": 2,
                                "sequence_gap_reconnects": 1,
                                "sequence_resync_pending": False,
                                "recovery_latency": {
                                    "count": 1,
                                    "p50_seconds": 0.5,
                                    "p95_seconds": 0.5,
                                    "p99_seconds": 0.5,
                                    "max_seconds": 0.5,
                                },
                            },
                        },
                    }
                }
            ),
            venue,
        )

        assert metrics["recovery_count"] == 3
        assert metrics["sequence_resync_after_reconnect_successes"] == 1
        assert metrics["sequence_gap_reconnects"] == 1
        assert metrics["pending_resync_streams"] == 0


def test_binance_recovery_collector_uses_per_symbol_recovery_and_book_evidence():
    metrics = _extract_venue_metrics(
        _health(
            {
                "orderbook_recovery": {
                    "reconnect_recovery_by_symbol": {
                        "BTCUSDT": {
                            "count": 2,
                            "pending": False,
                            "recovery_latency": {
                                "count": 2,
                                "p50_ms": 120.0,
                                "p95_ms": 180.0,
                                "p99_ms": 185.0,
                                "max_ms": 190.0,
                            },
                        }
                    },
                    "books": {
                        "BTCUSDT": {
                            "recovery_success_count": 2,
                            "recovery_failure_count": 1,
                            "sequence_gap_count": 1,
                        }
                    },
                }
            }
        ),
        "binance",
    )

    assert metrics["recovery_count"] == 2
    assert metrics["sequence_resync_after_reconnect_successes"] == 2
    assert metrics["sequence_resync_failures"] == 1
    assert metrics["sequence_gap_count"] == 1


def test_recovery_collector_blocks_missing_p99_for_observed_samples():
    from scripts.collect_venue_recovery_evidence import _recovery_latency_blockers

    blockers = _recovery_latency_blockers(
        "bybit",
        "_parse_book",
        {
            "count": 4,
            "p50_seconds": 0.1,
            "p95_seconds": 0.2,
            "max_seconds": 0.3,
        },
    )

    assert len(blockers) == 1
    assert "p99_seconds" in blockers[0]


def test_collector_blocks_missing_recovery_and_resync_evidence(monkeypatch):
    def fake_fetch(url, _timeout):
        venue = url.removeprefix("https://")
        if venue == "binance":
            return _health(
                {
                    "orderbook_recovery": {
                        "reconnect_recovery_by_symbol": {},
                        "books": {},
                    }
                }
            )
        return _health(
            {
                "adapter_recovery": {
                    "venue": venue,
                    "market_type": "perpetual",
                    "streams": {
                        "_parse_book": {
                            "recovery_count": 0,
                            "sequence_resync_after_reconnect_successes": 0,
                            "sequence_resync_failures": 0,
                            "sequence_gap_reconnects": 0,
                            "sequence_resync_pending": True,
                            "recovery_latency": {"count": 0},
                        }
                    },
                }
            }
        )

    monkeypatch.setattr(
        "scripts.collect_venue_recovery_evidence._fetch_health", fake_fetch
    )
    monkeypatch.setattr(
        "scripts.collect_venue_recovery_evidence.time.sleep", lambda _s: None
    )

    report = collect(
        {
            "binance": "https://binance",
            "bybit": "https://bybit",
            "okx": "https://okx",
        },
        duration_seconds=0,
        interval_seconds=1,
        timeout_seconds=1,
        minimum_recoveries=1,
        minimum_resyncs=1,
    )

    assert report["complete"] is False
    assert len(report["blockers"]) == 6
    assert all(
        report["summaries"][venue]["samples"] == 1 for venue in report["targets"]
    )



def test_collector_blocks_pending_orderbook_resynchronization_even_without_minimum_recovery():
    def fake_fetch(_url, _timeout):
        return _health(
            {
                "orderbook_recovery": {
                    "reconnect_recovery_by_symbol": {
                        "BTCUSDT": {"count": 0, "pending": True}
                    },
                    "books": {},
                }
            }
        )

    import scripts.collect_venue_recovery_evidence as evidence

    original = evidence._fetch_health
    evidence._fetch_health = fake_fetch
    try:
        report = collect(
            {"binance": "https://binance"},
            duration_seconds=0,
            interval_seconds=1,
            timeout_seconds=1,
            minimum_recoveries=0,
            minimum_resyncs=0,
        )
    finally:
        evidence._fetch_health = original

    assert report["complete"] is False
    assert any(
        "still pending resynchronization" in blocker for blocker in report["blockers"]
    )
