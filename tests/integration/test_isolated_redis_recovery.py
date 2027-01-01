"""Opt-in real Redis tests with exclusively test-owned Unix-socket storage.

Set AITOS_TEST_REDIS_SERVER to a locally installed redis-server binary. No remote
Redis URL is accepted; these tests never connect to an existing database.
"""

from __future__ import annotations

import asyncio
import multiprocessing
import os
import queue
import shutil
import subprocess
from pathlib import Path

import pytest
import pytest_asyncio
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from aitos.core.contracts import Event
from aitos.eventbus import redis_bus
from aitos.eventbus.consumer_fencing import RedisConsumerLease
from aitos.eventbus.redis_bus import EventBus

pytestmark = pytest.mark.integration


class IsolatedRedis:
    def __init__(self, binary, directory):
        self.binary = binary
        self.directory = directory
        self.socket = directory / "redis.sock"
        self.process = None
        self.client = None

    async def start(self):
        self.process = subprocess.Popen(
            [
                self.binary,
                "--port",
                "0",
                "--unixsocket",
                str(self.socket),
                "--unixsocketperm",
                "700",
                "--dir",
                str(self.directory),
                "--save",
                "",
                "--appendonly",
                "yes",
                "--appendfsync",
                "always",
                "--logfile",
                str(self.directory / "redis.log"),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.client = Redis(unix_socket_path=str(self.socket))
        for _ in range(200):
            if self.process.poll() is not None:
                raise RuntimeError((self.directory / "redis.log").read_text())
            try:
                await self.client.ping()
                return
            except (RedisConnectionError, OSError):
                pass
            await asyncio.sleep(0.01)
        raise TimeoutError("test Redis did not start")

    async def stop(self, *, crash=False):
        if self.client is not None:
            await self.client.aclose()
            self.client = None
        if self.process is not None:
            if self.process.poll() is None:
                if crash:
                    self.process.kill()
                else:
                    self.process.terminate()
            try:
                await asyncio.to_thread(self.process.wait, 5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                await asyncio.to_thread(self.process.wait, 5)
            self.process = None


@pytest_asyncio.fixture
async def isolated_redis(tmp_path):
    configured = os.getenv("AITOS_TEST_REDIS_SERVER")
    if not configured:
        pytest.skip(
            "requires explicit AITOS_TEST_REDIS_SERVER; no external service fallback"
        )
    binary = shutil.which(configured) or str(Path(configured).resolve())
    if not Path(binary).is_file():
        pytest.fail("AITOS_TEST_REDIS_SERVER is not an executable redis-server path")
    service = IsolatedRedis(binary, tmp_path)
    try:
        await service.start()
        yield service
    finally:
        await service.stop()


async def wait_until(predicate):
    for _ in range(500):
        if await predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("expected Redis delivery/ACK state was not reached")


async def no_pending(client, stream, group):
    return (await client.xpending(stream, group))["pending"] == 0


async def test_real_stream_delivery_and_acknowledgement(isolated_redis):
    client = isolated_redis.client
    bus = EventBus(client)
    received = []

    async def handler(event):
        received.append(event)

    await bus.initialize({})
    try:
        await bus.subscribe("audit.roundtrip", handler, group="audit")
        original = Event(topic="audit.roundtrip", payload={"sequence": 1})
        await bus.publish(original)

        async def complete():
            return len(received) == 1 and await no_pending(
                client, "stream:audit.roundtrip", "audit"
            )

        await wait_until(complete)
        assert received[0].event_id == original.event_id
        assert received[0].payload == original.payload
        assert bus._acked_events == 1
    finally:
        await bus.shutdown()


async def test_pending_event_survives_redis_crash_and_is_reclaimed(
    isolated_redis, monkeypatch
):
    client = isolated_redis.client
    original = Event(topic="audit.recover", payload={"sequence": 2})
    await client.xgroup_create("stream:audit.recover", "durable", id="0", mkstream=True)
    await client.xadd("stream:audit.recover", original.to_wire())
    await client.xreadgroup(
        "durable", "dead-consumer", {"stream:audit.recover": ">"}, count=1
    )
    assert (await client.xpending("stream:audit.recover", "durable"))["pending"] == 1
    # appendfsync=always: acknowledged source event + PEL are on the test AOF.
    await isolated_redis.stop(crash=True)
    await isolated_redis.start()
    client = isolated_redis.client
    assert (await client.xpending("stream:audit.recover", "durable"))["pending"] == 1
    monkeypatch.setattr(redis_bus, "PENDING_RECLAIM_IDLE_MS", 0)
    received = []

    async def handler(event):
        received.append(event.event_id)

    bus = EventBus(client)
    await bus.initialize({})
    try:
        await bus.subscribe("audit.recover", handler, group="durable")

        async def complete():
            return received == [original.event_id] and await no_pending(
                client, "stream:audit.recover", "durable"
            )

        await wait_until(complete)
        assert bus._acked_events == 1
    finally:
        await bus.shutdown()


async def test_live_tail_reclaims_pending_before_new_stream_entries(
    isolated_redis, monkeypatch
):
    client = isolated_redis.client
    topic = "audit.tail-order"
    stream = f"stream:{topic}"
    group = "tail-order"
    historical = Event(topic=topic, payload={"sequence": 0})
    pending = Event(topic=topic, payload={"sequence": 1})
    live = Event(topic=topic, payload={"sequence": 2})

    await client.xadd(stream, historical.to_wire())
    await client.xgroup_create(stream, group, id="$", mkstream=True)
    await client.xadd(stream, pending.to_wire())
    abandoned = await client.xreadgroup(
        group, "abandoned-consumer", {stream: ">"}, count=1
    )
    assert abandoned

    monkeypatch.setattr(redis_bus, "PENDING_RECLAIM_IDLE_MS", 0)
    received = []

    async def handler(event):
        received.append(event.payload["sequence"])

    bus = EventBus(client)
    await bus.initialize({})
    try:
        await bus.subscribe(
            topic,
            handler,
            group=group,
            start_id="$",
            recover_pending=True,
            max_in_flight=1,
            single_active_group=True,
        )
        # The live event arrives after the new subscription moves the group
        # cursor to the current tail; only the already-pending event is reclaimed.
        await client.xadd(stream, live.to_wire())

        async def complete():
            return received == [1, 2] and await no_pending(client, stream, group)

        await wait_until(complete)
        assert received == [1, 2]
        assert bus._acked_events == 2
        assert await client.xlen(stream) == 3
    finally:
        await bus.shutdown()


async def test_failed_handler_retries_then_acknowledges(isolated_redis):
    client = isolated_redis.client
    bus = EventBus(client)
    calls = []

    async def handler(event):
        calls.append(event.event_id)
        if len(calls) == 1:
            raise RuntimeError("injected handler failure")

    await bus.initialize({})
    try:
        await bus.subscribe("audit.retry", handler, group="retry")
        original = Event(topic="audit.retry", payload={})
        await bus.publish(original)

        async def complete():
            return len(calls) == 2 and await no_pending(
                client, "stream:audit.retry", "retry"
            )

        await wait_until(complete)
        assert calls == [original.event_id, original.event_id]
        assert bus._retry_events == 1
        assert bus._dlq_events == 0
    finally:
        await bus.shutdown()


async def test_serial_consumer_retry_preserves_stream_order(isolated_redis):
    client = isolated_redis.client
    bus = EventBus(client)
    received = []
    first_failure = True
    stream = "stream:audit.ordered"

    async def handler(event):
        nonlocal first_failure
        sequence = event.payload["sequence"]
        if sequence == 1 and first_failure:
            first_failure = False
            raise RuntimeError("injected transient failure")
        received.append(sequence)

    await bus.initialize({})
    try:
        await bus.subscribe("audit.ordered", handler, group="ordered", max_in_flight=1)
        for sequence in (1, 2, 3):
            await bus.publish(
                Event(topic="audit.ordered", payload={"sequence": sequence})
            )

        async def complete():
            return received == [1, 2, 3] and await no_pending(client, stream, "ordered")

        await wait_until(complete)
        assert received == [1, 2, 3]
        assert bus._retry_events == 1
        assert bus._handler_failures == 1
        assert await client.xlen(stream) == 3
    finally:
        await bus.shutdown()


async def test_serial_consumer_ack_retry_does_not_requeue_or_overtake(
    isolated_redis, monkeypatch
):
    client = isolated_redis.client
    bus = EventBus(client)
    received = []
    first_ack_failure = True
    stream = "stream:audit.ack-order"

    async def handler(event):
        received.append(event.payload["sequence"])

    original_ack = bus._ack_with_telemetry

    async def flaky_ack(stream_key, group, entry_id):
        nonlocal first_ack_failure
        if first_ack_failure:
            first_ack_failure = False
            raise OSError("injected transient ACK failure")
        return await original_ack(stream_key, group, entry_id)

    monkeypatch.setattr(bus, "_ack_with_telemetry", flaky_ack)

    await bus.initialize({})
    try:
        await bus.subscribe(
            "audit.ack-order", handler, group="ack-order", max_in_flight=1
        )
        for sequence in (1, 2):
            await bus.publish(
                Event(topic="audit.ack-order", payload={"sequence": sequence})
            )

        async def complete():
            return received == [1, 2] and await no_pending(client, stream, "ack-order")

        await wait_until(complete)
        assert received == [1, 2]
        assert await client.xlen(stream) == 2
        assert bus._acked_events == 2
        assert bus._handler_failures == 0
        assert bus._retry_events == 0
    finally:
        await bus.shutdown()


async def test_poison_event_reaches_dlq_without_pending_loss(isolated_redis):
    client = isolated_redis.client
    bus = EventBus(client)

    async def handler(event):
        raise RuntimeError("injected poison event")

    await bus.initialize({})
    try:
        await bus.subscribe("audit.poison", handler, group="poison")
        original = Event(topic="audit.poison", payload={"reason": "test-only"})
        await bus.publish(original)

        async def complete():
            return bus._dlq_events == 1 and await no_pending(
                client, "stream:audit.poison", "poison"
            )

        await wait_until(complete)
        entries = await client.xrange(redis_bus.DLQ_STREAM)
        assert len(entries) == 1
        assert Event.from_wire(entries[0][1]).event_id == original.event_id
        assert entries[0][1][b"consumer_group"] == b"poison"
    finally:
        await bus.shutdown()


async def test_retry_write_failure_leaves_real_pending_entry_unacknowledged(
    isolated_redis, monkeypatch
):
    from unittest.mock import AsyncMock

    client = isolated_redis.client
    stream, group = "stream:audit.write-failure", "write-failure"
    event = Event(topic="audit.write-failure", payload={})
    await client.xgroup_create(stream, group, id="0", mkstream=True)
    entry_id = await client.xadd(stream, event.to_wire())
    await client.xreadgroup(group, "failed-consumer", {stream: ">"}, count=1)
    fields = (await client.xrange(stream))[0][1]
    original_xadd = client.xadd
    monkeypatch.setattr(
        client, "xadd", AsyncMock(side_effect=OSError("injected retry write failure"))
    )
    bus = EventBus(client)
    with pytest.raises(OSError, match="retry write failure"):
        await bus._handle_failed_event(
            stream, group, entry_id, fields, RuntimeError("handler")
        )
    assert (await client.xpending(stream, group))["pending"] == 1
    assert await client.xlen(stream) == 1
    monkeypatch.setattr(client, "xadd", original_xadd)
    await bus._handle_failed_event(
        stream, group, entry_id, fields, RuntimeError("handler")
    )
    assert (await client.xpending(stream, group))["pending"] == 0
    assert await client.xlen(stream) == 2


async def test_live_tail_does_not_reclaim_historical_pending_entries(isolated_redis):
    client = isolated_redis.client
    stream, group = "stream:audit.live", "live"
    historical = Event(topic="audit.live", payload={"age": "historical"})
    await client.xgroup_create(stream, group, id="0", mkstream=True)
    await client.xadd(stream, historical.to_wire())
    await client.xreadgroup(group, "old-consumer", {stream: ">"}, count=1)
    received = []

    async def handler(event):
        received.append(event.event_id)

    bus = EventBus(client)
    await bus.initialize({})
    try:
        await bus.subscribe("audit.live", handler, group=group, start_id="$")
        fresh = Event(topic="audit.live", payload={"age": "fresh"})
        await bus.publish(fresh)

        async def complete():
            return received == [fresh.event_id] and bus._acked_events == 1

        await wait_until(complete)
        assert (await client.xpending(stream, group))["pending"] == 1
    finally:
        await bus.shutdown()


async def test_two_independent_consumers_serialize_same_group_completion(
    isolated_redis,
):
    """Two Redis clients cannot overtake a blocked stateful handler in one group."""
    client_a = isolated_redis.client
    client_b = Redis(unix_socket_path=str(isolated_redis.socket))
    bus_a = EventBus(client_a)
    bus_b = EventBus(client_b)
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    second_started = asyncio.Event()
    completed = []

    def make_handler():
        async def handler(event):
            sequence = event.payload["sequence"]
            if sequence == 1:
                first_started.set()
                await release_first.wait()
            elif sequence == 2:
                second_started.set()
            completed.append(sequence)

        return handler

    await bus_a.initialize({})
    await bus_b.initialize({})
    try:
        await bus_a.subscribe(
            "audit.cross-process-order.trade",
            make_handler(),
            group="stateful-cross-process",
            max_in_flight=1,
            single_active_group=True,
        )
        await bus_a.subscribe(
            "audit.cross-process-order.book",
            make_handler(),
            group="stateful-cross-process",
            max_in_flight=1,
            single_active_group=True,
        )
        await bus_a.publish(
            Event(topic="audit.cross-process-order.trade", payload={"sequence": 1})
        )
        await asyncio.wait_for(first_started.wait(), timeout=2.0)

        await bus_b.subscribe(
            "audit.cross-process-order.trade",
            make_handler(),
            group="stateful-cross-process",
            max_in_flight=1,
            single_active_group=True,
        )
        await bus_b.subscribe(
            "audit.cross-process-order.book",
            make_handler(),
            group="stateful-cross-process",
            max_in_flight=1,
            single_active_group=True,
        )
        await bus_a.publish(
            Event(topic="audit.cross-process-order.book", payload={"sequence": 2})
        )
        await asyncio.sleep(0.15)
        assert not second_started.is_set()
        assert completed == []

        release_first.set()

        async def complete():
            return (
                completed == [1, 2]
                and await no_pending(
                    client_a,
                    "stream:audit.cross-process-order.trade",
                    "stateful-cross-process",
                )
                and await no_pending(
                    client_a,
                    "stream:audit.cross-process-order.book",
                    "stateful-cross-process",
                )
            )

        await wait_until(complete)
        assert completed == [1, 2]
        assert second_started.is_set()
    finally:
        release_first.set()
        await bus_a.shutdown()
        await bus_b.shutdown()
        await client_b.aclose()


def _cross_process_eventbus_worker(
    socket_path, owner, topic, release_first, result_queue
):
    async def run():
        redis = Redis(unix_socket_path=socket_path)
        bus = EventBus(redis)
        await bus.initialize({})

        async def handler(event):
            sequence = event.payload["sequence"]
            result_queue.put((owner, "started", sequence))
            if owner == "first" and not await asyncio.to_thread(release_first.wait, 10):
                raise TimeoutError("first process was not released")
            await redis.rpush("aitos:test:eventbus-process-order", owner)
            result_queue.put((owner, "completed", sequence))

        await bus.subscribe(
            topic,
            handler,
            group="stateful-cross-process",
            start_id="0",
            max_in_flight=1,
            single_active_group=True,
        )
        result_queue.put((owner, "subscribed"))
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 10
        while bus._acked_events < 1:
            if loop.time() >= deadline:
                raise TimeoutError(f"{owner} process did not ACK its event")
            await asyncio.sleep(0.01)
        result_queue.put((owner, "acked", bus._acked_events))
        await bus.shutdown()
        await redis.aclose()

    asyncio.run(run())


@pytest.mark.asyncio
async def test_separate_os_processes_preserve_eventbus_stateful_group_order(
    isolated_redis,
):
    """The real EventBus wrapper serializes stateful handlers across OS processes."""
    context = multiprocessing.get_context("spawn")
    release_first = context.Event()
    result_queue = context.Queue()
    first = context.Process(
        target=_cross_process_eventbus_worker,
        args=(
            str(isolated_redis.socket),
            "first",
            "audit.cross-process-os.trade",
            release_first,
            result_queue,
        ),
    )
    second = context.Process(
        target=_cross_process_eventbus_worker,
        args=(
            str(isolated_redis.socket),
            "second",
            "audit.cross-process-os.book",
            release_first,
            result_queue,
        ),
    )
    publisher = EventBus(isolated_redis.client)
    order_key = "aitos:test:eventbus-process-order"
    try:
        await isolated_redis.client.delete(order_key)
        await publisher.initialize({})
        first.start()
        assert result_queue.get(timeout=5) == ("first", "subscribed")
        await publisher.publish(
            Event(
                topic="audit.cross-process-os.trade",
                payload={"sequence": 1},
            )
        )
        assert result_queue.get(timeout=5) == ("first", "started", 1)

        second.start()
        assert result_queue.get(timeout=5) == ("second", "subscribed")
        await publisher.publish(
            Event(
                topic="audit.cross-process-os.book",
                payload={"sequence": 2},
            )
        )
        await asyncio.sleep(0.2)
        pending_messages = []
        while True:
            try:
                pending_messages.append(result_queue.get_nowait())
            except queue.Empty:
                break
        assert not any(
            message[0] == "second" and message[1] == "started"
            for message in pending_messages
        )

        release_first.set()
        observed = list(pending_messages)
        acknowledged = set()
        deadline = asyncio.get_running_loop().time() + 10
        while acknowledged != {"first", "second"}:
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(f"process ACKs not observed: {observed!r}")
            try:
                message = result_queue.get(timeout=1)
            except queue.Empty:
                continue
            observed.append(message)
            if len(message) >= 2 and message[1] == "acked":
                acknowledged.add(message[0])

        first.join(5)
        second.join(5)
        assert first.exitcode == 0
        assert second.exitcode == 0
        order = await isolated_redis.client.lrange(order_key, 0, -1)
        order = [
            value.decode() if isinstance(value, bytes) else value for value in order
        ]
        assert order == ["first", "second"]
    finally:
        release_first.set()
        await publisher.shutdown()
        for process in (first, second):
            if process.pid is not None:
                process.join(5)
                if process.is_alive():
                    process.terminate()
                    process.join(5)
        result_queue.close()
        result_queue.join_thread()


def _cross_process_consumer_lease_worker(
    socket_path, owner, first_acquired, release_first, result_queue
):
    async def run():
        redis = Redis(unix_socket_path=socket_path)
        order_key = "aitos:test:consumer-completion-order"
        group = "stateful-cross-process"
        stream = (
            "stream:market.trade.BTCUSDT"
            if owner == "first"
            else "stream:market.book.snapshot.BTCUSDT"
        )
        lease = RedisConsumerLease(
            redis,
            stream,
            group,
            owner,
            scope=f"group:{group}",
        )
        if owner == "first":
            if not await lease.acquire():
                raise AssertionError("first process did not acquire the empty lease")
            result_queue.put((owner, lease.fence.token))
            first_acquired.set()
            await asyncio.to_thread(release_first.wait, 10)
            await lease.assert_owned()
            await redis.rpush(order_key, owner)
            await lease.release()
        else:
            if not await asyncio.to_thread(first_acquired.wait, 10):
                raise TimeoutError("first process did not acquire the lease")
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 5
            while not await lease.acquire():
                if loop.time() >= deadline:
                    raise TimeoutError(
                        "successor process could not acquire released lease"
                    )
                await asyncio.sleep(0.02)
            result_queue.put((owner, lease.fence.token))
            await lease.assert_owned()
            await redis.rpush(order_key, owner)
            await lease.release()
        await redis.aclose()

    asyncio.run(run())


@pytest.mark.asyncio
async def test_separate_os_processes_observe_monotonic_consumer_fencing(
    isolated_redis,
):
    """Real Redis leases serialize independent OS processes, not just tasks."""
    context = multiprocessing.get_context("spawn")
    first_acquired = context.Event()
    release_first = context.Event()
    result_queue = context.Queue()
    first = context.Process(
        target=_cross_process_consumer_lease_worker,
        args=(
            str(isolated_redis.socket),
            "first",
            first_acquired,
            release_first,
            result_queue,
        ),
    )
    second = context.Process(
        target=_cross_process_consumer_lease_worker,
        args=(
            str(isolated_redis.socket),
            "second",
            first_acquired,
            release_first,
            result_queue,
        ),
    )
    try:
        await isolated_redis.client.delete("aitos:test:consumer-completion-order")
        first.start()
        assert first_acquired.wait(5)
        second.start()
        assert result_queue.get(timeout=5) == ("first", 1)
        with pytest.raises(queue.Empty):
            result_queue.get(timeout=0.2)
        release_first.set()
        assert result_queue.get(timeout=5) == ("second", 2)
        first.join(5)
        second.join(5)
        assert first.exitcode == 0
        assert second.exitcode == 0
        completion_order = await isolated_redis.client.lrange(
            "aitos:test:consumer-completion-order", 0, -1
        )
        completion_order = [
            value.decode() if isinstance(value, bytes) else value
            for value in completion_order
        ]
        assert completion_order == ["first", "second"]
    finally:
        release_first.set()
        for process in (first, second):
            if process.pid is not None:
                process.join(5)
                if process.is_alive():
                    process.terminate()
                    process.join(5)
        result_queue.close()
        result_queue.join_thread()
