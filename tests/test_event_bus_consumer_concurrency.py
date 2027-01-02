import asyncio

import pytest

from aitos.eventbus.consumer_concurrency import (
    DEFAULT_CONSUMER_CONCURRENCY,
    install_eventbus_consumer_concurrency,
)


def test_consumer_concurrency_is_bounded(monkeypatch):
    from aitos.eventbus.consumer_concurrency import consumer_concurrency

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "3")
    assert consumer_concurrency() == 3

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "0")
    assert consumer_concurrency() == 1

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "128")
    assert consumer_concurrency() == 128

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "999")
    assert consumer_concurrency() == 128

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "invalid")
    assert consumer_concurrency() == DEFAULT_CONSUMER_CONCURRENCY


class _FakeRedis:
    def __init__(self, batches):
        self.batches = {key: list(value) for key, value in batches.items()}
        self._lease_values = {}
        self._fence_values = {}

    async def eval(self, script, numkeys, *args):
        if "redis.call('exists'" in script:
            lease_key, fence_key, owner, _ttl = args
            if lease_key in self._lease_values:
                return 0
            token = self._fence_values.get(fence_key, 0) + 1
            self._fence_values[fence_key] = token
            self._lease_values[lease_key] = f"{owner}:{token}"
            return token
        if "redis.call('pexpire'" in script:
            lease_key, value, _ttl = args
            return int(self._lease_values.get(lease_key) == value)
        if "redis.call('del'" in script:
            lease_key, value = args
            if self._lease_values.get(lease_key) == value:
                del self._lease_values[lease_key]
                return 1
            return 0
        if "return 1 end" in script:
            lease_key, value = args
            return int(self._lease_values.get(lease_key) == value)
        raise AssertionError(f"unrecognized Redis Lua script: {script}")

    async def xreadgroup(self, *, streams, block=None, **_kwargs):
        stream_key = next(iter(streams))
        batch = self.batches[stream_key]
        if batch:
            return [(stream_key, batch.pop(0))]
        # Model Redis BLOCK semantics: an empty response arrives only after
        # the requested blocking interval, not as a busy-looping fake read.
        if block:
            await asyncio.sleep(block / 1000)
        else:
            await asyncio.sleep(0)
        return []


class _FakeBus:
    _known_topics = {"market.trade.BTCUSDT", "market.trade.ETHUSDT"}

    def __init__(self):
        self._redis = _FakeRedis(
            {
                "stream:market.trade.BTCUSDT": [
                    [("1-0", {"n": "1"}), ("2-0", {"n": "2"})]
                ],
                "stream:market.trade.ETHUSDT": [
                    [("1-0", {"n": "1"}), ("2-0", {"n": "2"})]
                ],
            }
        )
        self.processed = []
        self.active = 0
        self.peak = 0
        self._stop = False

    async def _ensure_group(self, *_args, **_kwargs):
        return None

    async def _reclaim_pending(self, *_args, **_kwargs):
        return []

    async def _process_message(self, stream_key, entry_id, *_args):
        self.active += 1
        self.peak = max(self.peak, self.active)
        self.processed.append((stream_key, entry_id))
        await asyncio.sleep(0.01)
        self.active -= 1


@pytest.mark.asyncio
async def test_parallelizes_independent_streams_but_preserves_order(monkeypatch):
    # One of four process slots is reserved for critical consumers; the
    # default class therefore has three slots and can run both streams.
    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "4")
    install_eventbus_consumer_concurrency(_FakeBus)
    bus = _FakeBus()
    task = asyncio.create_task(
        bus._consume_loop("market.trade.*", "group", "consumer", lambda _event: None)
    )

    for _ in range(100):
        if len(bus.processed) == 4:
            break
        await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert bus.peak == 2
    btc = [entry_id for stream, entry_id in bus.processed if "BTCUSDT" in stream]
    eth = [entry_id for stream, entry_id in bus.processed if "ETHUSDT" in stream]
    assert btc == ["1-0", "2-0"]
    assert eth == ["1-0", "2-0"]


def test_consumer_stage_timing_hooks_record_latency_and_trace():
    from types import SimpleNamespace

    from aitos.eventbus.consumer_concurrency import _record_consumer_timing
    from aitos.forensics.data_flow_registry import get_data_flow_registry

    registry = get_data_flow_registry()
    registry.reset()
    event = SimpleNamespace(symbol="BTCUSDT", trace_id="md:BTCUSDT:42")

    _record_consumer_timing(
        "redis_consumer_handler",
        12.5,
        event=event,
        stream="stream:market.trade.BTCUSDT",
        group="test-group",
    )

    snapshot = registry.snapshot_stage("redis_consumer_handler", "BTCUSDT")
    assert snapshot.input_count == 1
    assert snapshot.output_count == 1
    assert snapshot.latency_sample_count == 1
    assert snapshot.latency_p50_ms == pytest.approx(12.5)
    trace = registry.recent_traces(limit=1, symbol="BTCUSDT")
    assert trace
    assert trace[0]["trace_id"] == "md:BTCUSDT:42"
    assert trace[0]["stream"] == "stream:market.trade.BTCUSDT"


@pytest.mark.asyncio
async def test_consumer_loops_share_one_process_wide_semaphore(monkeypatch):
    from aitos.eventbus.consumer_concurrency import _process_consumer_semaphore

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "2")
    first = _process_consumer_semaphore()
    second = _process_consumer_semaphore()
    assert first is second

    await first.acquire()
    await second.acquire()
    waiting = asyncio.create_task(first.acquire())
    await asyncio.sleep(0)
    assert not waiting.done()

    first.release()
    await asyncio.wait_for(waiting, timeout=0.1)
    first.release()
    second.release()


@pytest.mark.parametrize(
    ("live_only", "recover_pending"),
    [(False, False), (True, True)],
)
@pytest.mark.asyncio
async def test_consumer_reclaims_pending_entries_after_startup_scan(
    monkeypatch, live_only, recover_pending
):
    import aitos.eventbus.consumer_concurrency as concurrency

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "2")
    monkeypatch.setattr(concurrency, "PENDING_RECLAIM_SCAN_INTERVAL_SECONDS", 0.01)

    class _PendingRecoveryBus(_FakeBus):
        _ordered_concurrency_installed = False

        def __init__(self):
            super().__init__()
            self.reclaim_calls = 0
            self.pending_processed = asyncio.Event()

        async def _reclaim_pending(self, *_args, **_kwargs):
            self.reclaim_calls += 1
            # Model the real restart race: the first scan sees no entries
            # because the old consumer's deliveries have not reached the
            # configured min-idle age yet. They become reclaimable later.
            if self.reclaim_calls == 1:
                return []
            if self.reclaim_calls == 2:
                return [("legacy-1", {"n": "recovered"})]
            return []

        async def _process_message(self, stream_key, entry_id, *_args):
            await super()._process_message(stream_key, entry_id, *_args)
            if entry_id == "legacy-1":
                self.pending_processed.set()

    install_eventbus_consumer_concurrency(_PendingRecoveryBus)
    bus = _PendingRecoveryBus()
    task = asyncio.create_task(
        bus._consume_loop(
            "market.trade.BTCUSDT",
            "market-persistence",
            "new-consumer",
            lambda _event: None,
            live_only=live_only,
            recover_pending=recover_pending,
        )
    )
    try:
        await asyncio.wait_for(bus.pending_processed.wait(), timeout=1.0)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert bus.reclaim_calls >= 2
    assert ("stream:market.trade.BTCUSDT", "legacy-1") in bus.processed


@pytest.mark.asyncio
async def test_live_only_consumer_periodically_cleans_abandoned_consumers(monkeypatch):
    import aitos.eventbus.consumer_concurrency as concurrency

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "2")
    monkeypatch.setattr(concurrency, "LIVE_CONSUMER_CLEANUP_INTERVAL_SECONDS", 0.01)

    class _LiveCleanupBus(_FakeBus):
        _ordered_concurrency_installed = False

        def __init__(self):
            super().__init__()
            self.cleanup_calls = 0
            self.cleaned_twice = asyncio.Event()

        async def _cleanup_idle_live_consumers(self, *_args, **_kwargs):
            self.cleanup_calls += 1
            if self.cleanup_calls >= 2:
                self.cleaned_twice.set()

    install_eventbus_consumer_concurrency(_LiveCleanupBus)
    bus = _LiveCleanupBus()
    task = asyncio.create_task(
        bus._consume_loop(
            "market.trade.BTCUSDT",
            "live-cache",
            "active-consumer",
            lambda _event: None,
            live_only=True,
        )
    )
    try:
        await asyncio.wait_for(bus.cleaned_twice.wait(), timeout=1.0)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert bus.cleanup_calls >= 2


@pytest.mark.asyncio
async def test_empty_blocking_read_does_not_add_a_second_poll_delay(monkeypatch):
    import aitos.eventbus.consumer_concurrency as concurrency

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "1")
    monkeypatch.setattr(concurrency, "CONSUMER_BLOCK_MS", 10)
    monkeypatch.setattr(concurrency, "POLL_INTERVAL_SECONDS", 0.5, raising=False)

    class _BlockingReadRedis(_FakeRedis):
        def __init__(self):
            super().__init__({"stream:market.trade.BTCUSDT": []})
            self.read_calls = 0

        async def xreadgroup(self, *, streams, block=None, **kwargs):
            self.read_calls += 1
            return await super().xreadgroup(streams=streams, block=block, **kwargs)

    class _BlockingReadBus(_FakeBus):
        _ordered_concurrency_installed = False

        def __init__(self):
            self._redis = _BlockingReadRedis()
            self._known_topics = {"market.trade.BTCUSDT"}
            self._pending_reclaim_cursors = {}

    install_eventbus_consumer_concurrency(_BlockingReadBus)
    bus = _BlockingReadBus()
    task = asyncio.create_task(
        bus._consume_loop(
            "market.trade.BTCUSDT",
            "group",
            "consumer",
            lambda _event: None,
        )
    )
    try:
        await asyncio.sleep(0.08)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    # Several 10ms Redis BLOCK reads should fit in 80ms. The former extra
    # 500ms application sleep would leave only one read in this interval.
    assert bus._redis.read_calls >= 3


@pytest.mark.asyncio
async def test_critical_consumers_get_priority_without_static_capacity_waste(
    monkeypatch,
):
    from aitos.eventbus.consumer_concurrency import _process_consumer_semaphores

    monkeypatch.setenv("REDIS_CONSUMER_CONCURRENCY", "8")
    default_budget, global_budget = _process_consumer_semaphores("default")
    critical_budget, same_global_budget = _process_consumer_semaphores("critical")

    assert global_budget is same_global_budget
    assert global_budget._value == 8
    # No static partition: default consumers can use the whole budget when
    # critical work is idle, and critical consumers can use it under load.
    assert default_budget._value == 8
    assert critical_budget._value == 8

    with pytest.raises(ValueError, match="concurrency_class"):
        _process_consumer_semaphores("unknown")


@pytest.mark.asyncio
async def test_priority_gate_bounds_total_and_preempts_waiting_default(monkeypatch):
    from aitos.eventbus.consumer_concurrency import PriorityConsumerGate

    gate = PriorityConsumerGate(2)
    order: list[str] = []

    async def hold(label: str, *, critical: bool = False) -> None:
        async with gate.priority(critical=critical):
            order.append(f"enter:{label}")
            await asyncio.sleep(0.02)
            order.append(f"exit:{label}")

    # Fill both slots with default consumers.
    holders = [asyncio.create_task(hold("d0")), asyncio.create_task(hold("d1"))]
    await asyncio.sleep(0)
    assert gate._value == 0

    # A default waiter and a critical waiter both queue behind the holders.
    default_waiter = asyncio.create_task(hold("d2"))
    critical_waiter = asyncio.create_task(hold("c0", critical=True))
    await asyncio.sleep(0)

    await asyncio.gather(*holders)
    await asyncio.wait_for(asyncio.gather(default_waiter, critical_waiter), timeout=1)

    assert gate._value == 2
    # Critical waiter must get the next freed slot ahead of the default waiter.
    assert order.index("enter:c0") < order.index("enter:d2")


@pytest.mark.asyncio
async def test_priority_gate_releases_slot_when_durable_handler_fails():
    """Injected persistence failure must not leak a critical consumer slot."""
    from aitos.eventbus.consumer_concurrency import PriorityConsumerGate

    gate = PriorityConsumerGate(1)
    with pytest.raises(RuntimeError, match="durable store unavailable"):
        async with gate.priority(critical=True):
            assert gate._value == 0
            raise RuntimeError("durable store unavailable")
    assert gate._value == 1
    acquired = False

    async def next_critical() -> None:
        nonlocal acquired
        async with gate.priority(critical=True):
            acquired = True

    await asyncio.wait_for(next_critical(), timeout=0.5)
    assert acquired
    assert gate._value == 1


@pytest.mark.asyncio
async def test_priority_gate_allows_default_to_use_full_budget_when_idle():
    from aitos.eventbus.consumer_concurrency import PriorityConsumerGate

    gate = PriorityConsumerGate(3)
    entered = 0

    async def worker() -> None:
        nonlocal entered
        async with gate.priority(critical=False):
            entered += 1
            await asyncio.sleep(0.02)

    await asyncio.wait_for(asyncio.gather(*(worker() for _ in range(3))), timeout=1)
    assert entered == 3
    assert gate._value == 3
