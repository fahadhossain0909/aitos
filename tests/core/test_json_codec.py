import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from aitos.core.contracts import Event
from aitos.core.json_codec import dumps, loads


def test_json_codec_round_trips_nested_market_payloads():
    payload = {
        "symbol": "BTCUSDT",
        "price": 87234.5,
        "levels": [{"price": "87234.0", "quantity": "1.25"}],
        "flags": [True, False, None],
    }

    assert loads(dumps(payload)) == payload


def test_json_codec_accepts_bytes_bytearray_and_memoryview():
    raw = b'{"symbol":"BTCUSDT","price":1}'
    assert loads(raw)["symbol"] == "BTCUSDT"
    assert loads(bytearray(raw))["price"] == 1
    assert loads(memoryview(raw))["price"] == 1


def test_json_codec_preserves_stdlib_default_string_conversion():
    value = {
        "when": datetime(2026, 12, 31, tzinfo=timezone.utc),
        "amount": Decimal("1.25"),
    }
    decoded = json.loads(dumps(value))
    assert decoded == {"when": str(value["when"]), "amount": "1.25"}


def test_json_codec_preserves_non_finite_float_legacy_semantics():
    encoded = dumps({"value": float("nan")})
    assert encoded == '{"value": NaN}'
    with pytest.raises(ValueError, match="Out of range float"):
        dumps({"value": float("inf")}, allow_nan=False)


def test_json_codec_supports_sorted_non_string_keys():
    encoded = dumps({2: "two", 1: "one"}, sort_keys=True)
    assert json.loads(encoded) == {"1": "one", "2": "two"}


def test_json_codec_falls_back_for_explicit_separator_contract():
    value = {"a": 1, "b": 2}
    assert dumps(value, separators=(",", ":")) == json.dumps(
        value, separators=(",", ":")
    )


def test_event_wire_round_trip_uses_compatible_json_payload():
    event = Event(
        topic="market.trade",
        payload={"symbol": "BTCUSDT", "price": 87234.5, "metadata": {"maker": False}},
        source_module="test",
    )

    restored = Event.from_wire(event.to_wire())

    assert restored.topic == event.topic
    assert restored.event_id == event.event_id
    assert restored.payload == event.payload
