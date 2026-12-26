import json
import logging

from aitos.logging_setup import IntervalLogGate, JSONFormatter


def _record(message="hello %s", args=("world",)):
    record = logging.LogRecord(
        "aitos.test", logging.INFO, __file__, 1, message, args, None
    )
    record.aitos_extra = {"symbol": "BTCUSDT", "api_key": "secret"}
    return record


def test_json_formatter_emits_parseable_payload_and_redacts_secrets():
    payload = json.loads(JSONFormatter().format(_record()))
    assert payload["message"] == "hello world"
    assert payload["level"] == "INFO"
    assert payload["symbol"] == "BTCUSDT"
    assert payload["api_key"] == "[REDACTED]"


def test_interval_log_gate_allows_once_then_counts_suppressed(monkeypatch):
    import aitos.logging_setup as logging_setup

    now = [100.0]
    monkeypatch.setattr(logging_setup.time, "monotonic", lambda: now[0])
    gate = IntervalLogGate(5.0)
    assert gate.allow("stream") == (True, 0)
    assert gate.allow("stream") == (False, 0)
    assert gate.allow("stream") == (False, 0)
    now[0] += 5.0
    assert gate.allow("stream") == (True, 2)
    assert gate.allow("other") == (True, 0)
