import asyncio
import math
from concurrent.futures import ThreadPoolExecutor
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
    # With no short-horizon history yet and equal spreads, 24h liquidity is
    # only a small tie-breaker; the dedicated momentum test covers live movers.
    assert ranked[0][0] == "BTCUSDT"
    assert ranked[1][0] == "ETHUSDT"
    assert len(await service.snapshot()) == 3
    assert service.health_snapshot()["memory_symbols"] == 3


@pytest.mark.asyncio
async def test_all_market_ticker_batch_normalizes_usdm_rows_and_flushes_once():
    redis = FakeRedis()
    with ThreadPoolExecutor(max_workers=1) as executor:
        service = UniverseMarketContext(redis, executor=executor)
        now = datetime.now(timezone.utc)
        timestamp_ms = int(now.timestamp() * 1000)
        items = [
            {
                "s": "BTCUSDT",
                "st": 1,
                "E": timestamp_ms,
                "c": "100",
                "P": "2",
                "q": "1000000",
                "n": "100",
                "h": "105",
                "l": "95",
                "b": "99.9",
                "a": "100.1",
            },
            {
                "s": "ETHUSDT",
                "st": 1,
                "E": timestamp_ms,
                "c": "200",
                "P": "3",
                "q": "500000",
                "n": "80",
                "h": "210",
                "l": "190",
            },
            {"s": "BTCUSD_PERP", "st": 2, "E": timestamp_ms, "c": "100"},
            {"s": "BADUSDT", "st": 1, "E": timestamp_ms, "c": "0"},
        ]

        await service.on_ticker_snapshot_batch(items)

        snapshot = await service.snapshot()
        assert set(snapshot) == {"BTCUSDT", "ETHUSDT"}
        assert service.health_snapshot()["ticker_events"] == 2
        assert (
            service.health_snapshot()["batch_normalization_executor"]
            == "ThreadPoolExecutor"
        )
        assert set(redis.data) == {"BTCUSDT", "ETHUSDT"}
        assert redis.expire_calls == 1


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
async def test_universe_ticker_refreshes_hash_ttl_at_a_bounded_interval():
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


class _FakePipeline:
    def __init__(self, parent):
        self.parent = parent
        self.commands = []

    def hset(self, key, mapping):
        self.commands.append(("hset", dict(mapping)))

    def expire(self, key, seconds):
        self.commands.append(("expire", seconds))

    async def execute(self):
        self.parent.pipelines += 1
        for command in self.commands:
            if command[0] == "hset":
                self.parent.data.update(command[1])
            else:
                self.parent.expire_calls += 1


class PipelineFakeRedis(FakeRedis):
    def __init__(self):
        super().__init__()
        self.pipelines = 0

    def pipeline(self, transaction=False):
        return _FakePipeline(self)


@pytest.mark.asyncio
async def test_started_flush_loop_batches_ticker_updates_into_one_pipeline():
    redis = PipelineFakeRedis()
    service = UniverseMarketContext(redis, flush_interval_seconds=0.05, ttl_seconds=30)
    await service.start()
    now = datetime.now(timezone.utc)
    try:
        for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
            await service.on_ticker(
                MarketEvent(
                    event_type=MarketEventType.TICKER,
                    exchange="binance",
                    market="usd_m_futures",
                    symbol=symbol,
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
            )
        # No per-event Redis writes while the flush loop owns the mirror.
        assert redis.pipelines == 0
        assert redis.data == {}
        for _ in range(50):
            await asyncio.sleep(0.01)
            if redis.pipelines:
                break
        assert redis.pipelines >= 1
        assert set(redis.data) == {"BTCUSDT", "ETHUSDT", "SOLUSDT"}
        assert service.health_snapshot()["fields_flushed"] >= 3
        # Snapshot reads the authoritative in-process state, not Redis.
        assert len(await service.snapshot()) == 3
    finally:
        await service.stop()


def test_short_term_ticker_history_produces_momentum_and_range_features():
    service = UniverseMarketContext()
    service._apply_ticker_rows(
        [("ALTUSDT", {"timestamp": 1_000.0, "last_price": 100.0})]
    )
    service._apply_ticker_rows(
        [("ALTUSDT", {"timestamp": 1_060.0, "last_price": 101.0})]
    )
    service._apply_ticker_rows(
        [("ALTUSDT", {"timestamp": 1_300.0, "last_price": 103.0})]
    )

    row = service._memory["ALTUSDT"]
    assert row["momentum_1m_pct"] == pytest.approx((103.0 / 101.0 - 1.0) * 100.0)
    assert row["momentum_5m_pct"] == pytest.approx(3.0)
    assert row["range_1m_pct"] == pytest.approx(0.0)
    assert row["range_5m_pct"] > 0.0


def test_universe_score_rewards_short_term_opportunity_without_ignoring_liquidity():
    base = {
        "quote_volume_24h": 100_000_000.0,
        "trade_count_24h": 100_000,
        "spread_pct": 0.005,
        "momentum_1m_pct": 0.0,
        "momentum_5m_pct": 0.0,
        "range_1m_pct": 0.25,
    }
    moving = {
        **base,
        "momentum_1m_pct": 0.3,
        "momentum_5m_pct": 0.8,
        "range_1m_pct": 0.4,
    }

    assert UniverseMarketContext.score(moving) > UniverseMarketContext.score(base)


def test_high_frequency_tickers_retain_a_real_five_minute_baseline():
    service = UniverseMarketContext()
    for index in range(3_001):
        timestamp = 999.0 + index * 0.1
        price = 100.0 + index * (10.0 / 3_000.0)
        service._apply_ticker_rows(
            [("FASTUSDT", {"timestamp": timestamp, "last_price": price})]
        )

    row = service._memory["FASTUSDT"]
    history = service._price_history["FASTUSDT"]
    assert history[-1][0] - history[0][0] >= 300.0
    assert len(history) <= 360
    assert row["momentum_5m_pct"] == pytest.approx(10.0)
    assert row["range_5m_pct"] > 9.0
    assert service.health_snapshot()["short_term_5m_ready_symbols"] == 1


def test_short_term_features_are_recomputed_only_at_one_hertz(monkeypatch):
    service = UniverseMarketContext()
    original = service._short_term_features
    calls = 0

    def counted(*args):
        nonlocal calls
        calls += 1
        return original(*args)

    monkeypatch.setattr(service, "_short_term_features", counted)
    for index in range(10):
        service._apply_ticker_rows(
            [
                (
                    "FASTUSDT",
                    {
                        "timestamp": 1_000.0 + index * 0.1,
                        "last_price": 100.0 + index * 0.01,
                    },
                )
            ]
        )

    assert calls == 1
    assert len(service._price_history["FASTUSDT"]) == 1
    assert "momentum_1m_pct" in service._memory["FASTUSDT"]


def test_universe_score_prefers_live_mover_over_dormant_24h_volume_leader():
    common = {
        "trade_count_24h": 100_000,
        "spread_pct": 0.005,
        "range_1m_pct": 0.25,
        "range_5m_pct": 0.8,
    }
    dormant_high_volume = {
        **common,
        "quote_volume_24h": 5_000_000_000.0,
        "momentum_1m_pct": 0.0,
        "momentum_5m_pct": 0.0,
    }
    active_lower_volume = {
        **common,
        "quote_volume_24h": 25_000_000.0,
        "momentum_1m_pct": 0.45,
        "momentum_5m_pct": 1.1,
    }

    assert UniverseMarketContext.score(
        active_lower_volume
    ) > UniverseMarketContext.score(dormant_high_volume)


def test_universe_score_penalizes_symbols_without_short_term_history():
    base = {
        "quote_volume_24h": 1_000_000_000.0,
        "trade_count_24h": 1_000_000,
        "spread_pct": 0.002,
        "momentum_1m_pct": 0.0,
        "momentum_5m_pct": 0.0,
        "range_1m_pct": 0.25,
        "range_5m_pct": 0.8,
    }
    cold = {
        **base,
        "momentum_1m_ready": False,
        "momentum_5m_ready": False,
    }
    ready = {
        **base,
        "momentum_1m_ready": True,
        "momentum_5m_ready": True,
    }

    assert UniverseMarketContext.score(ready) > UniverseMarketContext.score(cold)
