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
def test_rest_fallback_cooldown_rejects_invalid_limits(cooldown_seconds, max_entries):
    with pytest.raises(ValueError):
        RestFallbackCooldown(
            cooldown_seconds=cooldown_seconds,
            max_entries=max_entries,
        )


@pytest.mark.asyncio
async def test_rest_recovery_coalesces_concurrent_requests_and_applies_resource_cooldown():
    import asyncio

    from aitos.intelligence.rest_recovery import RestRecoveryCoordinator

    coordinator = RestRecoveryCoordinator(cooldown_seconds=1.0)
    started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def fetch():
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()
        return ["trade"]

    first = asyncio.create_task(coordinator.fetch("btcusdt", "trades", fetch))
    await started.wait()
    second = asyncio.create_task(coordinator.fetch("BTCUSDT", "trades", fetch))
    await asyncio.sleep(0)
    release.set()

    first_result, second_result = await asyncio.gather(first, second)
    assert first_result == (["trade"], "fetched")
    assert second_result == (["trade"], "coalesced")
    assert calls == 1
    assert coordinator.snapshot()["coalesced"] == 1

    suppressed, status = await coordinator.fetch("BTCUSDT", "trades", fetch)
    assert suppressed is None
    assert status == "suppressed"
    assert calls == 1

    # Trade and book recovery have independent cooldown keys.
    book, status = await coordinator.fetch(
        "BTCUSDT", "order_book", lambda: asyncio.sleep(0, result="book")
    )
    assert (book, status) == ("book", "fetched")


@pytest.mark.asyncio
async def test_rest_recovery_reports_inflight_symbol():
    import asyncio

    from aitos.intelligence.rest_recovery import RestRecoveryCoordinator

    coordinator = RestRecoveryCoordinator()
    release = asyncio.Event()
    task = asyncio.create_task(
        coordinator.fetch("BTCUSDT", "order_book", lambda: release.wait())
    )
    await asyncio.sleep(0)
    assert coordinator.has_inflight("btcusdt")
    release.set()
    await task
    await asyncio.sleep(0)
    assert not coordinator.has_inflight("BTCUSDT")
