import math
from datetime import datetime, timezone

import pytest

from aitos.intelligence.universe_market_context import UniverseMarketContext
from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource


class FakeRedis:
    def __init__(self):
        self.data = {}
        self.expire_calls = 0

    async def hset(self, key, field, value):
        self.data[field] = value

    async def expire(self, key, seconds):
        self.expire_calls += 1
        return True

    async def hgetall(self, key):
        return {k: v.encode() for k, v in self.data.items()}


@pytest.mark.asyncio
async def test_all_market_tickers_are_compacted_and_ranked_without_candles():
    redis = FakeRedis()
    service = UniverseMarketContext(redis)
    now = datetime.now(timezone.utc)
    for symbol, pct, qv in [
        ("BTCUSDT", 2, 1e9),
        ("ETHUSDT", 4, 1e8),
        ("XUSDT", 1, 1e5),
    ]:
        event = MarketEvent(
            event_type=MarketEventType.TICKER,
            exchange="binance",
            venue="binance",
            market="usd_m_futures",
            market_type="futures",
            symbol=symbol,
            instrument_id=symbol,
            event_time=now,
            source=MarketSource.WEBSOCKET,
            payload={
                "c": "100",
                "P": str(pct),
                "q": str(qv),
                "n": "1000",
                "h": "105",
                "l": "95",
                "b": "99.9",
                "a": "100.1",
            },
        )
        await service.on_ticker(event)
    ranked = await service.rank()
    # Quote-activity priority is intentional: BTC has 10x ETH's quote volume.
    assert ranked[0][0] == "BTCUSDT"
    assert ranked[1][0] == "ETHUSDT"
    assert len(await service.snapshot()) == 3
    assert service.health_snapshot()["memory_symbols"] == 3


def test_universe_score_is_bounded_and_finite():
    score = UniverseMarketContext.score(
        {
            "change_pct_24h": -2,
            "quote_volume_24h": 1e8,
            "trade_count_24h": 1000,
            "range_pct_24h": 5,
            "spread_pct": 0.01,
        }
    )
    assert score > 0
    assert math.isfinite(score)


@pytest.mark.asyncio
async def test_universe_ticker_refreshes_hash_ttl_at_a_bounded_interval(monkeypatch):
    redis = FakeRedis()
    service = UniverseMarketContext(redis, ttl_seconds=30)
    service._redis_expire_interval = 10.0
    service._last_redis_expire_at = 0.0
    now = datetime.now(timezone.utc)

    def ticker(symbol):
        return MarketEvent(
            event_type=MarketEventType.TICKER,
            exchange="binance",
            venue="binance",
            market="usd_m_futures",
            market_type="futures",
            symbol=symbol,
            instrument_id=symbol,
            event_time=now,
            source=MarketSource.WEBSOCKET,
            payload={
                "c": "100",
                "P": "1",
                "q": "1000",
                "n": "10",
                "h": "101",
                "l": "99",
            },
        )

    await service.on_ticker(ticker("BTCUSDT"))
    await service.on_ticker(ticker("ETHUSDT"))
    assert redis.expire_calls == 1



@pytest.mark.asyncio
async def test_universe_context_subscribes_with_bounded_ticker_concurrency():
    class FakeBus:
        def __init__(self):
            self.kwargs = None

        async def subscribe(self, event_type, handler, **kwargs):
            self.kwargs = kwargs
            return object()

    service = UniverseMarketContext()
    bus = FakeBus()
    await service.start(bus)
    assert bus.kwargs["max_in_flight"] == 4
