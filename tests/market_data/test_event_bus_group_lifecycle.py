from unittest.mock import AsyncMock

import pytest

from aitos.eventbus.redis_bus import EventBus


@pytest.mark.asyncio
async def test_group_creation_is_idempotent_within_bus_lifecycle():
    redis = AsyncMock()
    redis.ping.return_value = True
    bus = EventBus(redis)
    await bus.initialize({})

    await bus._ensure_group("stream:market.trade", "market-scanner")
    await bus._ensure_group("stream:market.trade", "market-scanner")

    assert redis.xgroup_create.await_count == 1


@pytest.mark.asyncio
async def test_live_subscription_can_reset_existing_group_cursor():
    redis = AsyncMock()
    redis.ping.return_value = True
    redis.xgroup_create.side_effect = Exception(
        "BUSYGROUP Consumer Group name already exists"
    )
    bus = EventBus(redis)
    await bus.initialize({})

    await bus._ensure_group(
        "stream:market.trade", "market-scanner", start_id="$", reset_existing=True
    )

    redis.xgroup_setid.assert_awaited_once_with(
        "stream:market.trade", "market-scanner", id="$"
    )



@pytest.mark.asyncio
async def test_live_only_subscription_with_pending_recovery_resets_unread_cursor():
    redis = AsyncMock()
    redis.ping.return_value = True
    bus = EventBus(redis)
    await bus.initialize({})
    ensure_group = AsyncMock()
    prune_consumers = AsyncMock()

    async def consume_loop(**_kwargs):
        return None

    bus._ensure_group = ensure_group
    bus._prune_idle_consumer_records = prune_consumers
    bus._consume_loop = consume_loop

    async def handler(_event):
        return None

    subscription = await bus.subscribe(
        "market.trade",
        handler,
        group="scanner-financial-ml-v1",
        start_id="$",
        recover_pending=True,
    )
    await subscription._task

    ensure_group.assert_awaited_once_with(
        "stream:market.trade",
        "scanner-financial-ml-v1",
        start_id="$",
        reset_existing=True,
    )
    prune_consumers.assert_awaited_once()
