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
