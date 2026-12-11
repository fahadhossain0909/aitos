from collections import deque

from aitos.market_data.websocket_adapter import JsonWebSocketAdapter


def test_websocket_latency_summary_is_bounded_and_reports_tail():
    samples = deque([1.0, 2.0, 3.0, 10.0], maxlen=4)

    summary = JsonWebSocketAdapter._latency_summary(samples)

    assert summary["count"] == 4
    assert summary["p50_ms"] == 2.0
    assert summary["p95_ms"] == 10.0
    assert summary["p99_ms"] == 10.0
    assert summary["max_ms"] == 10.0


def test_websocket_latency_summary_handles_no_samples():
    assert JsonWebSocketAdapter._latency_summary(deque()) == {
        "count": 0,
        "p50_ms": None,
        "p95_ms": None,
        "p99_ms": None,
        "max_ms": None,
    }
