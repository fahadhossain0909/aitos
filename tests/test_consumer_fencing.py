"""Multi-instance ordering and stale-owner fencing regressions."""

import asyncio

import pytest

from aitos.eventbus.consumer_fencing import (
    ConsumerLeaseLost,
    RedisConsumerLease,
    ack_current_consumer_entry,
    assert_current_consumer_fence,
    bind_consumer_lease,
    reset_consumer_lease,
)


class _SharedRedis:
    """Atomic in-memory Redis eval model shared by independent consumers."""

    def __init__(self):
        self.values = {}
        self.counters = {}
        self.lock = asyncio.Lock()
        self.acks = []

    async def eval(self, script, numkeys, *args):
        async with self.lock:
            if "redis.call('exists'" in script:
                lease_key, fence_key, owner, _ttl = args
                if lease_key in self.values:
                    return 0
                token = self.counters.get(fence_key, 0) + 1
                self.counters[fence_key] = token
                self.values[lease_key] = f"{owner}:{token}"
                return token
            if "redis.call('pexpire'" in script:
                lease_key, value, _ttl = args
                return int(self.values.get(lease_key) == value)
            if "redis.call('del'" in script:
                lease_key, value = args
                if self.values.get(lease_key) == value:
                    del self.values[lease_key]
                    return 1
                return 0
            if "redis.call('xack'" in script:
                lease_key, stream_key, value, group, entry_id = args
                if self.values.get(lease_key) != value:
                    return -1
                self.acks.append((stream_key, group, entry_id))
                return 1
            if "return 1 end" in script:
                lease_key, value = args
                return int(self.values.get(lease_key) == value)
        raise AssertionError(f"unrecognized Redis Lua script: {script}")


@pytest.mark.asyncio
async def test_two_consumer_instances_cannot_own_same_stream_group():
    redis = _SharedRedis()
    first = RedisConsumerLease(redis, "stream:market.trade.BTCUSDT", "state", "p1")
    second = RedisConsumerLease(redis, "stream:market.trade.BTCUSDT", "state", "p2")

    assert await first.acquire()
    first_token = first.fence.token
    assert not await second.acquire()
    await first.assert_owned()
    await first.release()
    assert await second.acquire()
    assert second.fence.token > first_token
    await second.release()


@pytest.mark.asyncio
async def test_expired_owner_cannot_renew_or_release_new_fence():
    redis = _SharedRedis()
    first = RedisConsumerLease(redis, "stream:market.trade.ETHUSDT", "state", "p1")
    second = RedisConsumerLease(redis, "stream:market.trade.ETHUSDT", "state", "p2")

    assert await first.acquire()
    stale_value = first.value
    redis.values.pop(first.lease_key)  # Model lease TTL expiry.
    assert await second.acquire()
    assert second.token > first.token

    assert not await first.renew()
    await first.release()
    successor_value = second.value
    assert redis.values[second.lease_key] == successor_value
    with pytest.raises(ConsumerLeaseLost):
        await first.assert_owned()
    await second.assert_owned()
    await second.release()
    assert stale_value != successor_value


@pytest.mark.asyncio
async def test_independent_consumers_complete_stateful_entries_in_lease_order():
    """A successor cannot enter the handler until the prior owner has finished."""
    redis = _SharedRedis()
    first = RedisConsumerLease(redis, "stream:market.trade.SOLUSDT", "state", "p1")
    second = RedisConsumerLease(redis, "stream:market.trade.SOLUSDT", "state", "p2")
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    second_finished = asyncio.Event()
    completion_order = []

    async def first_process():
        assert await first.acquire()
        first_started.set()
        await release_first.wait()
        await first.assert_owned()
        completion_order.append("older")
        await first.release()

    async def second_process():
        await first_started.wait()
        while not await second.acquire():
            await asyncio.sleep(0)
        await second.assert_owned()
        completion_order.append("newer")
        second_finished.set()
        await second.release()

    first_task = asyncio.create_task(first_process())
    second_task = asyncio.create_task(second_process())
    await asyncio.sleep(0)
    assert not second_finished.is_set()
    release_first.set()
    await asyncio.gather(first_task, second_task)

    assert completion_order == ["older", "newer"]


@pytest.mark.asyncio
async def test_handler_fence_context_rejects_a_stale_consumer_epoch():
    redis = _SharedRedis()
    lease = RedisConsumerLease(redis, "stream:market.trade.ADAUSDT", "state", "p1")
    assert await lease.acquire()
    context_token = bind_consumer_lease(lease)
    try:
        await assert_current_consumer_fence()
        redis.values.pop(lease.lease_key)
        with pytest.raises(ConsumerLeaseLost):
            await assert_current_consumer_fence()
    finally:
        reset_consumer_lease(context_token)
        await lease.release()


@pytest.mark.asyncio
async def test_old_handler_context_cannot_inherit_reacquired_lease_epoch():
    redis = _SharedRedis()
    lease = RedisConsumerLease(redis, "stream:market.trade.XRPUSDT", "state", "p1")
    assert await lease.acquire()
    original_token = lease.token
    context_token = bind_consumer_lease(lease)
    try:
        redis.values.pop(lease.lease_key)
        assert await lease.acquire()
        assert lease.token > original_token
        with pytest.raises(ConsumerLeaseLost):
            await assert_current_consumer_fence()
    finally:
        reset_consumer_lease(context_token)
        await lease.release()


@pytest.mark.asyncio
async def test_stale_handler_cannot_ack_after_successor_acquires_lease():
    redis = _SharedRedis()
    first = RedisConsumerLease(redis, "stream:market.trade.DOGEUSDT", "state", "p1")
    second = RedisConsumerLease(redis, "stream:market.trade.DOGEUSDT", "state", "p2")
    assert await first.acquire()
    old_context = bind_consumer_lease(first)
    try:
        redis.values.pop(first.lease_key)
        assert await second.acquire()
        with pytest.raises(ConsumerLeaseLost):
            await ack_current_consumer_entry(
                redis, "stream:market.trade.DOGEUSDT", "state", "1700000000000-0"
            )
        assert redis.acks == []
    finally:
        reset_consumer_lease(old_context)
    new_context = bind_consumer_lease(second)
    try:
        assert (
            await ack_current_consumer_entry(
                redis, "stream:market.trade.DOGEUSDT", "state", "1700000000000-0"
            )
            == 1
        )
        assert redis.acks == [
            ("stream:market.trade.DOGEUSDT", "state", "1700000000000-0")
        ]
    finally:
        reset_consumer_lease(new_context)
        await first.release()
        await second.release()
