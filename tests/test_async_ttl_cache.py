"""Tests for the bounded async context cache."""

import asyncio

import pytest

from aitos.intelligence.async_ttl_cache import AsyncTTLCache


@pytest.mark.asyncio
async def test_cache_coalesces_concurrent_misses():
    cache = AsyncTTLCache[str, int](ttl_seconds=1.0)
    calls = 0

    async def fetch():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)
        return 42

    values = await asyncio.gather(
        *(cache.get_or_fetch("BTCUSDT", fetch) for _ in range(12))
    )
    assert values == [42] * 12
    assert calls == 1


@pytest.mark.asyncio
async def test_cache_expires_and_refetches():
    cache = AsyncTTLCache[str, int](ttl_seconds=0.01)
    calls = 0

    async def fetch():
        nonlocal calls
        calls += 1
        return calls

    assert await cache.get_or_fetch("BTCUSDT", fetch) == 1
    assert await cache.get_or_fetch("BTCUSDT", fetch) == 1
    await asyncio.sleep(0.02)
    assert await cache.get_or_fetch("BTCUSDT", fetch) == 2


@pytest.mark.asyncio
async def test_failed_fetch_is_not_cached():
    cache = AsyncTTLCache[str, int](ttl_seconds=1.0)
    calls = 0

    async def fetch():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("temporary exchange failure")
        return 7

    with pytest.raises(RuntimeError):
        await cache.get_or_fetch("BTCUSDT", fetch)
    assert await cache.get_or_fetch("BTCUSDT", fetch) == 7


@pytest.mark.asyncio
async def test_cancelled_waiter_does_not_poison_completed_fetch():
    cache = AsyncTTLCache[str, int](ttl_seconds=1.0)
    started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def fetch():
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()
        return 13

    waiter = asyncio.create_task(cache.get_or_fetch("BTCUSDT", fetch))
    await started.wait()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    release.set()
    await asyncio.sleep(0)
    assert await cache.get_or_fetch("BTCUSDT", fetch) == 13
    assert calls == 1


@pytest.mark.asyncio
async def test_cache_reports_miss_then_hit():
    cache = AsyncTTLCache[str, int](ttl_seconds=1.0)
    calls = 0

    async def fetch():
        nonlocal calls
        calls += 1
        return 21

    first, first_status = await cache.get_or_fetch_with_status("BTCUSDT", fetch)
    second, second_status = await cache.get_or_fetch_with_status("BTCUSDT", fetch)

    assert (first, second) == (21, 21)
    assert first_status == "miss"
    assert second_status == "hit"
    assert calls == 1


@pytest.mark.asyncio
async def test_cache_reports_coalesced_concurrent_miss():
    cache = AsyncTTLCache[str, int](ttl_seconds=1.0)
    release = asyncio.Event()
    started = asyncio.Event()
    statuses = []

    async def fetch():
        started.set()
        await release.wait()
        return 34

    first = asyncio.create_task(cache.get_or_fetch_with_status("BTCUSDT", fetch))
    await started.wait()
    second = asyncio.create_task(cache.get_or_fetch_with_status("BTCUSDT", fetch))
    await asyncio.sleep(0)
    release.set()
    values = await asyncio.gather(first, second)
    statuses.extend(status for _, status in values)

    assert [value for value, _ in values] == [34, 34]
    assert statuses.count("miss") == 1
    assert statuses.count("coalesced") == 1


def test_cache_snapshot_reports_age_and_expired_context_entries():
    import time

    cache = AsyncTTLCache[str, int](ttl_seconds=1.0)
    now = time.monotonic()
    cache._values["BTCUSDT"] = (now + 0.5, 1)
    cache._values["ETHUSDT"] = (now - 0.2, 2)

    snapshot = cache.snapshot()

    assert snapshot["entries"] == 2
    assert snapshot["in_flight"] == 0
    assert snapshot["expired_entries"] == 1
    assert snapshot["p95_age_seconds"] == pytest.approx(0.5, abs=0.01)
    assert snapshot["oldest_age_seconds"] == pytest.approx(1.2, abs=0.01)
