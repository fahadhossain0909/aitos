import asyncio

import pytest

from aitos.core.contracts import Event


@pytest.mark.asyncio
async def test_subscribe_start_id_dollar_skips_existing_stream_backlog(event_bus):
    received = []

    async def handler(event: Event):
        received.append(event.payload["kind"])

    await event_bus.publish(
        Event(
            topic="market.trade.TESTUSDT",
            payload={"kind": "historical"},
            source_module="test",
        )
    )

    await event_bus.subscribe(
        "market.trade.TESTUSDT",
        handler,
        group="live-test-v2",
        start_id="$",
    )

    await event_bus.publish(
        Event(
            topic="market.trade.TESTUSDT",
            payload={"kind": "live"},
            source_module="test",
        )
    )

    for _ in range(30):
        if received:
            break
        await asyncio.sleep(0.1)

    assert received == ["live"]


@pytest.mark.asyncio
async def test_live_start_resets_existing_group_cursor_without_reclaiming_pending(
    event_bus,
):
    received = []
    topic = "market.trade.RESTARTUSDT"
    group = "live-restart-test-v3"
    stream = f"stream:{topic}"

    async def handler(event: Event):
        received.append(event.payload["kind"])

    await event_bus.publish(
        Event(
            topic=topic,
            payload={"kind": "old"},
            source_module="test",
        )
    )

    # Build a realistic abandoned PEL entry without allowing the test handler
    # to process it. This represents a previous live process that received an
    # event and then died before ACKing it.
    await event_bus._redis.xgroup_create(stream, group, id="0", mkstream=True)
    pending = await event_bus._redis.xreadgroup(
        groupname=group,
        consumername="previous-live-process",
        streams={stream: ">"},
        count=1,
        block=1,
    )
    assert pending

    await event_bus.subscribe(
        topic,
        handler,
        group=group,
        start_id="$",
    )

    await event_bus.publish(
        Event(
            topic=topic,
            payload={"kind": "live"},
            source_module="test",
        )
    )

    for _ in range(30):
        if received:
            break
        await asyncio.sleep(0.1)

    # Live trading must see only the new event. The abandoned historical PEL
    # entry remains out of the live path; durable consumers use start_id="0"
    # and pending recovery instead.
    assert received == ["live"]


@pytest.mark.asyncio
async def test_tail_start_with_recovery_skips_history_but_reclaims_pending(
    event_bus, monkeypatch
):
    # FakeRedis can block on repeated immediate XAUTOCLAIM pages.
    # Model Redis returning the same pending page until the handler ACKs it;
    # the real Redis integration suite exercises the actual XAUTOCLAIM command.
    received = []
    handled = set()
    topic = "market.trade.DURABLESTARTUSDT"
    group = "durable-live-start-v1"
    stream = f"stream:{topic}"

    async def handler(event: Event):
        kind = event.payload["kind"]
        received.append(kind)
        handled.add(kind)

    await event_bus.publish(
        Event(
            topic=topic,
            payload={"kind": "historical"},
            source_module="test",
        )
    )
    await event_bus._redis.xgroup_create(stream, group, id="$", mkstream=True)
    await event_bus.publish(
        Event(
            topic=topic,
            payload={"kind": "pending"},
            source_module="test",
        )
    )
    abandoned = await event_bus._redis.xreadgroup(
        groupname=group,
        consumername="abandoned-consumer",
        streams={stream: ">"},
        count=1,
        block=1,
    )
    assert abandoned
    pending_entry = abandoned[0][1][0]

    reclaim_calls = 0

    async def deterministic_xautoclaim(*_args, **_kwargs):
        nonlocal reclaim_calls
        reclaim_calls += 1
        if "pending" not in handled and reclaim_calls <= 2:
            return "1-0", [pending_entry]
        return "0-0", []

    monkeypatch.setattr(event_bus._redis, "xautoclaim", deterministic_xautoclaim)

    await event_bus.subscribe(
        topic,
        handler,
        group=group,
        start_id="$",
        recover_pending=True,
        max_in_flight=1,
    )
    await event_bus.publish(
        Event(
            topic=topic,
            payload={"kind": "live"},
            source_module="test",
        )
    )

    for _ in range(30):
        if len(received) >= 2:
            break
        await asyncio.sleep(0.1)

    assert received == ["pending", "live"]
    assert reclaim_calls == 2
