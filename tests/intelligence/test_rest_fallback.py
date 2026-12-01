from __future__ import annotations

import pytest

from aitos.intelligence import rest_fallback
from aitos.intelligence.rest_fallback import RestFallbackCooldown


def test_rest_fallback_cooldown_is_per_symbol_and_expires(monkeypatch):
    now = 100.0
    monkeypatch.setattr(rest_fallback.time, "monotonic", lambda: now)
    cooldown = RestFallbackCooldown(cooldown_seconds=1.0)

    assert cooldown.allow("BTCUSDT")
    assert not cooldown.allow("BTCUSDT")
    assert cooldown.allow("ETHUSDT")

    now += 1.01
    assert cooldown.allow("BTCUSDT")


def test_rest_fallback_cooldown_is_bounded():
    cooldown = RestFallbackCooldown(cooldown_seconds=1.0, max_entries=2)

    assert cooldown.allow("BTCUSDT")
    assert cooldown.allow("ETHUSDT")
    assert cooldown.allow("BNBUSDT")

    assert len(cooldown._next_allowed) == 2
    assert list(cooldown._next_allowed) == ["ETHUSDT", "BNBUSDT"]


@pytest.mark.parametrize(
    ("cooldown_seconds", "max_entries"),
    [(0.0, 10), (-1.0, 10), (1.0, 0)],
)
def test_rest_fallback_cooldown_rejects_invalid_limits(
    cooldown_seconds, max_entries
):
    with pytest.raises(ValueError):
        RestFallbackCooldown(
            cooldown_seconds=cooldown_seconds,
            max_entries=max_entries,
        )
