from unittest.mock import AsyncMock

import pytest

from aitos.core.contracts import Event
from aitos.eventbus.redis_bus import EventBus, _stream_maxlen


class RecordingRedis:
    """Expose stable mock targets even when forensic telemetry wraps xadd."""

    ping = AsyncMock(return_value=True)
    xadd = AsyncMock()


@pytest.fixture(autouse=True)
def _reset_recording_redis() -> None:
    RecordingRedis.ping.reset_mock()
    RecordingRedis.xadd.reset_mock()


@pytest.mark.asyncio
async def test_high_volume_market_streams_are_bounded() -> None:
    redis = RecordingRedis()
    bus = EventBus(redis)
    await bus.initialize({})

    await bus.publish(Event(topic="market.orderbook.BTCUSDT", payload={"bid": 1}))
    await bus.publish(Event(topic="market.liquidity.BTCUSDT", payload={"depth": 1}))
    await bus.publish(Event(topic="market.live_state.BTCUSDT", payload={"mid": 1}))
    await bus.publish(
        Event(topic="intelligence.events.normalized", payload={"event_id": "evt"})
    )

    calls = RecordingRedis.xadd.await_args_list
    assert calls[0].kwargs["maxlen"] == 25_000
    assert calls[0].kwargs["approximate"] is True
    assert calls[1].kwargs["maxlen"] == 100_000
    assert calls[2].kwargs["maxlen"] == 25_000
    assert calls[3].kwargs["maxlen"] == 25_000


@pytest.mark.asyncio
async def test_global_trade_stream_retains_enough_events_for_bounded_research_replay() -> (
    None
):
    redis = RecordingRedis()
    bus = EventBus(redis)
    await bus.initialize({})

    await bus.publish(Event(topic="market.trade", payload={"symbol": "BTCUSDT"}))

    assert RecordingRedis.xadd.await_args.kwargs["maxlen"] == 200_000
    assert RecordingRedis.xadd.await_args.kwargs["approximate"] is True


@pytest.mark.asyncio
async def test_protected_streams_remain_unbounded() -> None:
    redis = RecordingRedis()
    bus = EventBus(redis)
    await bus.initialize({})

    await bus.publish(
        Event(topic="trade.position_opened", payload={"symbol": "BTCUSDT"})
    )
    await bus.publish(
        Event(topic="journal.decision_recorded", payload={"decision": "hold"})
    )

    for call in RecordingRedis.xadd.await_args_list:
        assert "maxlen" not in call.kwargs
        assert "approximate" not in call.kwargs


def test_retention_can_be_overridden_per_stream_family(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_STREAM_MAXLEN_MARKET_ORDERBOOK", "5000")
    monkeypatch.setenv("REDIS_STREAM_MAXLEN_MARKET_LIQUIDITY", "20000")
    monkeypatch.setenv("REDIS_STREAM_MAXLEN_MARKET_LIVE_STATE", "5000")

    assert _stream_maxlen("market.orderbook.BTCUSDT") == 5000
    assert _stream_maxlen("market.liquidity.BTCUSDT") == 20000
    assert _stream_maxlen("market.live_state.BTCUSDT") == 5000
    assert _stream_maxlen("trade.position_opened") is None


def test_normalized_intelligence_stream_retention_can_be_overridden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_STREAM_MAXLEN_INTELLIGENCE_EVENTS_NORMALIZED", "5000")
    assert _stream_maxlen("intelligence.events.normalized") == 5000


def test_kline_market_streams_are_bounded_and_overridable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Kline streams are transient market transport buffers, not the canonical
    # historical store; unbounded growth under maxmemory=noeviction can stall
    # every XADD (including ACK-relevant writes) once Redis fills.
    assert _stream_maxlen("market.kline") == 25_000
    assert _stream_maxlen("market.kline.BTCUSDT.1m") == 25_000
    monkeypatch.setenv("REDIS_STREAM_MAXLEN_MARKET_KLINE", "8000")
    assert _stream_maxlen("market.kline") == 8000


def test_global_market_streams_retain_recovery_headroom():
    assert _stream_maxlen("market.ticker") == 20_000
    assert _stream_maxlen("market.book.snapshot") == 10_000
