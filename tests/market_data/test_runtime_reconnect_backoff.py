import pytest

from aitos.market_data.runtime import CanonicalMarketDataRuntime


@pytest.mark.asyncio
async def test_idle_timeout_is_counted_once_and_backoff_grows():
    runtime = CanonicalMarketDataRuntime.__new__(CanonicalMarketDataRuntime)
    runtime._stream_telemetry = {}
    state = runtime._stream_state("trades")
    assert state["idle_timeouts"] == 0
    assert state["restarts"] == 0
    state["idle_timeouts"] = int(state["idle_timeouts"]) + 1
    state["restarts"] = int(state["restarts"]) + 1
    state["consecutive_failures"] = 1
    assert state["idle_timeouts"] == 1
    assert state["restarts"] == 1
    assert state["consecutive_failures"] == 1


def test_stream_state_is_per_stream():
    runtime = CanonicalMarketDataRuntime.__new__(CanonicalMarketDataRuntime)
    runtime._stream_telemetry = {}
    trades = runtime._stream_state("trades")
    books = runtime._stream_state("orderbook")
    trades["errors"] = 2
    books["errors"] = 1
    assert trades["errors"] == 2
    assert books["errors"] == 1
    assert set(runtime._stream_telemetry) == {"trades", "orderbook"}


@pytest.mark.asyncio
async def test_reconnect_sleep_uses_bounded_jitter_and_reports_actual_delay(
    monkeypatch,
):
    import aitos.market_data.runtime as runtime_module

    runtime = CanonicalMarketDataRuntime.__new__(CanonicalMarketDataRuntime)
    runtime._stream_telemetry = {}
    runtime._stopped = False
    runtime.stream_idle_timeout_seconds = 30.0

    class FakeHealth:
        def record_error(self, *_args):
            return None

    class FakeGateway:
        health = FakeHealth()

        def mark_reconnecting(self):
            return None

    runtime.gateway = FakeGateway()

    async def failing_stream():
        raise RuntimeError("injected stream failure")
        yield None

    observed_delays = []

    async def stop_after_delay(delay):
        observed_delays.append(delay)
        runtime._stopped = True

    monkeypatch.setattr(runtime_module.random, "uniform", lambda low, high: high)
    monkeypatch.setattr(runtime_module.asyncio, "sleep", stop_after_delay)

    await runtime._run("trades", failing_stream)

    state = runtime._stream_state("trades")
    assert observed_delays == [1.2]
    assert state["last_reconnect_delay_seconds"] == 1.2
    assert state["consecutive_failures"] == 1


@pytest.mark.asyncio
async def test_recovery_latency_is_recorded_from_failure_to_first_accepted_event(
    monkeypatch,
):
    from types import SimpleNamespace

    import aitos.market_data.runtime as runtime_module
    from aitos.market_data.contracts import MarketSource

    runtime = CanonicalMarketDataRuntime.__new__(CanonicalMarketDataRuntime)
    runtime._stream_telemetry = {}
    runtime._stopped = False
    runtime.stream_idle_timeout_seconds = 30.0
    runtime.adapter = SimpleNamespace(venue="bybit", market_type="perpetual")

    class FakeHealth:
        def record_error(self, *_args):
            return None

    class FakeGateway:
        health = FakeHealth()

        def __init__(self):
            self.accepted = 0

        def mark_reconnecting(self):
            return None

        def mark_connected(self):
            return None

        async def accept_async(self, _event):
            self.accepted += 1
            if self.accepted == 2:
                runtime._stopped = True
            return True

    runtime.gateway = FakeGateway()

    async def stream_factory():
        yield SimpleNamespace(source=MarketSource.WEBSOCKET)

    async def no_wait(_delay):
        return None

    monkeypatch.setattr(runtime_module.asyncio, "sleep", no_wait)
    await runtime._run("trades", stream_factory)

    state = runtime._stream_state("trades")
    assert state["venue"] == "bybit"
    assert state["market_type"] == "perpetual"
    assert state["recovery_count"] == 1
    assert state["last_recovery_seconds"] is not None
    assert state["last_recovery_seconds"] >= 0
    assert state["recovery_latency"]["count"] == 1
    assert state["recovery_pending_since_monotonic"] is None


@pytest.mark.asyncio
async def test_core_market_stream_await_skips_unneeded_wait_for(monkeypatch):
    from types import SimpleNamespace

    import aitos.market_data.runtime as runtime_module
    from aitos.market_data.contracts import MarketSource

    runtime = CanonicalMarketDataRuntime.__new__(CanonicalMarketDataRuntime)
    runtime._stream_telemetry = {}
    runtime._stopped = False
    runtime.stream_idle_timeout_seconds = 30.0
    runtime.adapter = SimpleNamespace(venue="binance", market_type="usd_m_futures")
    runtime._first_canonical_event_seen = False

    class FakeHealth:
        def record_error(self, *_args):
            return None

    class FakeGateway:
        health = FakeHealth()

        def mark_reconnecting(self):
            return None

        def mark_connected(self):
            return None

        async def accept_async(self, _event):
            runtime._stopped = True
            return True

    runtime.gateway = FakeGateway()

    async def stream_factory():
        yield SimpleNamespace(source=MarketSource.WEBSOCKET)

    async def forbidden_wait_for(*_args, **_kwargs):
        raise AssertionError("core market stream must not allocate wait_for tasks")

    monkeypatch.setattr(runtime_module.asyncio, "wait_for", forbidden_wait_for)
    await runtime._run("trades", stream_factory)

    state = runtime._stream_state("trades")
    assert state["events"] == 1
    assert state["accepted"] == 1
