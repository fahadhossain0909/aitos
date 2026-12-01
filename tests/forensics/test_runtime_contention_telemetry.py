"""Percentile reporting tests for runtime contention telemetry."""

from aitos.forensics.runtime_contention_telemetry import _bucket, _format, _record


def test_runtime_contention_reports_recent_percentiles_without_samples_payload():
    bucket = _bucket()
    for sample in range(1, 101):
        _record(bucket, float(sample))

    result = _format(bucket)

    assert result["p50_ms"] == 51.0
    assert result["p95_ms"] == 96.0
    assert result["p99_ms"] == 100.0
    assert result["percentile_sample_count"] == 100
    assert "samples_ms" not in result


def test_runtime_contention_empty_percentiles_are_explicit():
    result = _format(_bucket())

    assert result["p95_ms"] is None
    assert result["p99_ms"] is None
    assert result["percentile_sample_count"] == 0
