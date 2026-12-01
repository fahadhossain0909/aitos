from datetime import datetime, timezone

import pytest

from scripts.benchmark_clickhouse_insert_modes import (
    _make_batch,
    _percentile,
    _summary,
)


def test_percentile_interpolates_between_observations():
    assert _percentile([10.0, 20.0, 30.0, 40.0], 0.5) == 25.0
    assert _percentile([], 0.95) == 0.0


def test_latency_summary_reports_tail_and_sample_count():
    result = _summary([1.0, 2.0, 3.0, 100.0])
    assert result["samples"] == 4
    assert result["p50_ms"] == 2.5
    assert result["max_ms"] == 100.0
    assert result["p99_ms"] > result["p50_ms"]


def test_benchmark_batches_have_unique_ids_and_valid_market_payloads():
    rows = _make_batch(100, 3)
    assert [row[0] for row in rows] == [100, 101, 102]
    assert [row[1] for row in rows] == ["BTCUSDT", "ETHUSDT", "BTCUSDT"]
    assert all(isinstance(row[2], datetime) for row in rows)
    assert all(row[2].tzinfo is None for row in rows)
    assert all(row[3] > 0 and row[4] > 0 for row in rows)
    assert '"sequence":100' in rows[0][5]


def test_benchmark_batch_is_deterministic_except_for_timestamp():
    first = _make_batch(7, 2)
    second = _make_batch(7, 2)
    assert [row[:2] + row[3:] for row in first] == [
        row[:2] + row[3:] for row in second
    ]
