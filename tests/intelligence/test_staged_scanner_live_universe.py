import asyncio
from types import SimpleNamespace

import pytest

from aitos.intelligence.staged_scanner import install_staged_scan


class LiveUniverse:
    async def snapshot(self):
        rows = {
            "UNCONFIGURED": {
                "last_price": 100.0,
                "change_pct_24h": 0.0,
                "quote_volume_24h": 1e12,
                "range_pct_24h": 1.0,
            }
        }
        rows.update(
            {
                f"S{i}": {
                    "last_price": 100.0 + i,
                    "change_pct_24h": float(i),
                    "quote_volume_24h": float(100 - i) * 1e8,
                    "range_pct_24h": 1.0,
                }
                for i in range(60)
            }
        )
        return rows

    @staticmethod
    def score(row):
        return row["quote_volume_24h"] / (1.0 + row["range_pct_24h"])


class NoHistory:
    def __init__(self):
        self.calls = []

    async def analyze(self, symbol, *args, **kwargs):
        self.calls.append(symbol)
        return None, {
            "available": False,
            "reason": "not_available",
            "evidence_only": True,
        }

    async def persist(self, *args, **kwargs):
        return None


class ExchangeMustNotFetch:
    def __init__(self):
        self.calls = []

    async def fetch_klines(self, symbol, *args, **kwargs):
        if symbol != "S0":
            raise AssertionError("only the BTC/reference anchor may be fetched")
        self.calls.append(symbol)
        return ["anchor-reference"]


class Cooldown:
    def should_skip(self, symbol, fingerprint):
        return symbol == "S1"


class Scanner:
    def __init__(self):
        self._staged_scan_installed = False
        self._symbols = [f"S{i}" for i in range(60)]
        self._reference_symbol = "S0"
        self._timeframe = "15m"
        self._kline_lookback = 80
        self._exchange = ExchangeMustNotFetch()
        self._aitos_universe_market_context = LiveUniverse()
        self._aitos_historical_intelligence = NoHistory()
        self.scan_calls = []

    async def scan_symbol(self, symbol, reference_klines):
        assert reference_klines == ["anchor-reference"]
        self.scan_calls.append(symbol)
        return SimpleNamespace(symbol=symbol, composite_score=float(symbol[1:]))


@pytest.mark.asyncio
async def test_live_universe_path_uses_tickers_then_deep_scans_top_two_only():
    scanner = Scanner()
    stages = []

    async def changed(symbols, stage):
        stages.append((stage, list(symbols)))

    await install_staged_scan(scanner, changed)
    result = await scanner.scan_all()
    assert scanner._exchange.calls == ["S0"]
    assert len(scanner.scan_calls) == 2
    assert len(result) == 2
    assert scanner._last_candidate_count == 2
    assert scanner._last_candidate_symbols == ("S0", "S1")
    assert [s for s, _ in stages] == ["TOP_50", "TOP_25", "TOP_10", "TOP_5", "TOP_2"]
    assert stages[0][1][0] == "S0"
    assert len(stages[0][1]) == 50
    assert len(stages[1][1]) == 25
    assert len(stages[2][1]) == 10
    assert len(stages[3][1]) == 5
    assert stages[-1][1] == ["S0", "S1"]


@pytest.mark.asyncio
async def test_low_ranked_reference_does_not_reserve_a_tradable_top_two_slot():
    class LowRankAnchorUniverse(LiveUniverse):
        async def snapshot(self):
            rows = await super().snapshot()
            rows["S0"]["quote_volume_24h"] = 1.0
            return rows

    scanner = Scanner()
    scanner._aitos_universe_market_context = LowRankAnchorUniverse()
    stages = []

    async def changed(symbols, stage):
        stages.append((stage, list(symbols)))

    await install_staged_scan(scanner, changed)
    result = await scanner.scan_all()

    assert scanner._exchange.calls == ["S0"]
    assert scanner.scan_calls == ["S1", "S2"]
    assert {candidate.symbol for candidate in result} == {"S1", "S2"}
    assert scanner._last_candidate_symbols == ("S1", "S2")
    assert stages[-1] == ("TOP_2", ["S1", "S2"])


class BatchScanner(Scanner):
    async def _lightweight_rank_symbols(self, limit=None):
        raise AssertionError("legacy candle-based universe ranking must not run")

    async def iter_candidate_batches(self):
        selected = await self._lightweight_rank_symbols(limit=10)
        yield [
            SimpleNamespace(
                symbol=symbol,
                composite_score=float(index),
                candidate_id=f"candidate-{symbol[1:]}",
                direction=SimpleNamespace(value="LONG"),
            )
            for index, symbol in enumerate(selected)
            if symbol == "S2"
        ]


@pytest.mark.asyncio
async def test_runtime_batch_path_uses_live_rank_and_enriches_only_promoted_top_two():
    scanner = BatchScanner()
    stages = []

    async def changed(symbols, stage):
        stages.append((stage, list(symbols)))

    await install_staged_scan(scanner, changed)
    scanner._candidate_rotation = Cooldown()
    batches = [batch async for batch in scanner.iter_candidate_batches()]

    assert len(batches) == 1
    assert scanner._aitos_ranked_top2_symbols == ("S0", "S2")
    assert len(stages[0][1]) == 50
    assert "S1" in stages[0][1]
    assert stages[-1] == ("TOP_2", ["S0", "S2"])
    assert scanner._last_candidate_count == 1
    assert scanner._last_candidate_symbols == ("S2",)
    assert scanner._aitos_historical_intelligence.calls == ["S2"]
    assert stages[-1] == ("TOP_2", ["S0", "S2"])
    by_symbol = {item.symbol: item for item in batches[0]}
    assert by_symbol["S2"]._aitos_historical_context["available"] is False


class EmptyBatchScanner(Scanner):
    async def iter_candidate_batches(self):
        if False:
            yield []


@pytest.mark.asyncio
async def test_empty_batch_cycle_clears_previous_promoted_candidate_identity():
    scanner = EmptyBatchScanner()
    scanner._last_candidate_count = 2
    scanner._last_candidate_symbols = ("S4", "S5")
    await install_staged_scan(scanner, lambda *_args: asyncio.sleep(0))

    batches = [batch async for batch in scanner.iter_candidate_batches()]

    assert batches == []
    assert scanner._last_candidate_count == 0
    assert scanner._last_candidate_symbols == ()


@pytest.mark.asyncio
async def test_live_top10_rotation_reaches_every_ranked_challenger():
    scanner = Scanner()
    stages = []

    async def changed(symbols, stage):
        stages.append((stage, list(symbols)))

    await install_staged_scan(scanner, changed)
    for _ in range(9):
        await scanner.scan_all()

    # Both tradable slots rotate across the full Top-10 opportunity cohort.
    assert set(scanner.scan_calls) == {f"S{i}" for i in range(10)}
    assert len(scanner.scan_calls) == 18
    top2_cycles = [symbols for stage, symbols in stages if stage == "TOP_2"]
    top5_cycles = [symbols for stage, symbols in stages if stage == "TOP_5"]
    assert len(top2_cycles) == 9
    assert len(top5_cycles) == 9
    assert len({symbol for symbols in top2_cycles for symbol in symbols}) == 10
    assert all(set(deep) <= set(top5) for top5, deep in zip(top5_cycles, top2_cycles))


class RotatingBatchScanner(Scanner):
    async def _lightweight_rank_symbols(self, *, limit: int):
        return self._symbols[:limit]

    async def iter_candidate_batches(self):
        selected = await self._lightweight_rank_symbols(limit=10)
        yield [
            SimpleNamespace(
                symbol=symbol,
                composite_score=float(100 - int(symbol[1:])),
                candidate_id=f"candidate-{symbol}",
                direction=SimpleNamespace(value="LONG"),
            )
            for symbol in selected
        ]


@pytest.mark.asyncio
async def test_paper_iterator_rotates_every_top10_challenger_into_deep_analysis():
    scanner = RotatingBatchScanner()
    stages = []

    async def changed(symbols, stage):
        stages.append((stage, list(symbols)))

    await install_staged_scan(scanner, changed)
    for _ in range(9):
        batches = [batch async for batch in scanner.iter_candidate_batches()]
        assert len(batches) == 1
        assert len(batches[0]) == 2

    top2_cycles = [symbols for stage, symbols in stages if stage == "TOP_2"]
    top5_cycles = [symbols for stage, symbols in stages if stage == "TOP_5"]
    assert len(top2_cycles) == 9
    assert len(top5_cycles) == 9
    assert len({symbol for symbols in top2_cycles for symbol in symbols}) == 10
    assert all(set(deep) <= set(top5) for top5, deep in zip(top5_cycles, top2_cycles))


@pytest.mark.asyncio
async def test_full_discovery_universe_ranks_symbols_outside_initial_subscription_top50():
    scanner = Scanner()
    scanner._symbols = [f"S{i}" for i in range(50)]
    scanner._aitos_discovery_symbols = [f"S{i}" for i in range(60)]

    class NewOpportunityUniverse(LiveUniverse):
        async def snapshot(self):
            rows = await super().snapshot()
            rows["S59"]["quote_volume_24h"] = 1e14
            return rows

    scanner._aitos_universe_market_context = NewOpportunityUniverse()
    stages = []

    async def changed(symbols, stage):
        stages.append((stage, list(symbols)))

    await install_staged_scan(scanner, changed)
    await scanner.scan_all()

    top50 = next(symbols for stage, symbols in stages if stage == "TOP_50")
    assert len(top50) == 50
    assert "S59" in top50
    assert "S49" not in top50
    assert "S59" in scanner._aitos_deep_rotation_pool_symbols


@pytest.mark.asyncio
async def test_btc_reference_does_not_reserve_a_dynamic_top50_slot():
    from aitos.intelligence.staged_scanner import _rank_live_universe

    symbols = ["BTCUSDT", *[f"S{i}" for i in range(60)]]
    scanner = SimpleNamespace(
        _symbols=symbols[:50],
        _aitos_discovery_symbols=symbols,
        _reference_symbol="S0",
    )

    class LowRankedBtcUniverse:
        async def snapshot(self):
            rows = {
                symbol: {
                    "last_price": 100.0,
                    "change_pct_24h": 0.0,
                    "quote_volume_24h": float(1000 - index) * 1e8,
                    "range_pct_24h": 1.0,
                }
                for index, symbol in enumerate(symbols[1:])
            }
            rows["BTCUSDT"] = {
                "last_price": 100.0,
                "change_pct_24h": 0.0,
                "quote_volume_24h": 1.0,
                "range_pct_24h": 1.0,
            }
            return rows

        @staticmethod
        def score(row):
            return row["quote_volume_24h"]

    ranked = await _rank_live_universe(scanner, LowRankedBtcUniverse())
    top50 = list(scanner._last_universe_ranked_top50_symbols)
    assert len(ranked) == 61
    assert top50[0] == "S0"
    assert len(top50) == 50
    assert "S49" in top50
    assert "S50" not in top50
    assert scanner._reference_symbol == "BTCUSDT"
    assert scanner._last_universe_ranked_top25_symbols[0] == "S0"
    assert scanner._last_universe_ranked_top10_symbols[0] == "S0"
    assert scanner._last_universe_ranked_top5_symbols[0] == "S0"


@pytest.mark.asyncio
async def test_btc_is_preferred_as_market_reference_and_fx_xrp_rotate_into_deep_analysis():
    scanner = Scanner()
    scanner._symbols = ["BTCUSDT", "XRPUSDT", "FXSUSDT", *[f"S{i}" for i in range(7)]]
    scanner._reference_symbol = "FXSUSDT"

    class Exchange:
        async def fetch_klines(self, symbol, *args, **kwargs):
            return ["anchor-reference"]

    scanner._exchange = Exchange()

    class MarketUniverse:
        async def snapshot(self):
            symbols = ["FXSUSDT", "BTCUSDT", "XRPUSDT", *[f"S{i}" for i in range(7)]]
            return {
                symbol: {
                    "last_price": 100.0,
                    "change_pct_24h": 0.0,
                    "quote_volume_24h": float(100 - index) * 1e8,
                    "range_pct_24h": 1.0,
                    "momentum_1m_pct": 0.1,
                    "momentum_5m_pct": 0.2,
                }
                for index, symbol in enumerate(symbols)
            }

        @staticmethod
        def score(row):
            return row["quote_volume_24h"]

    scanner._aitos_discovery_symbols = list(scanner._symbols)
    scanner._aitos_universe_market_context = MarketUniverse()
    stages = []

    async def changed(symbols, stage):
        stages.append((stage, list(symbols)))

    await install_staged_scan(scanner, changed)
    for _ in range(9):
        await scanner.scan_all()

    top2 = [symbols for stage, symbols in stages if stage == "TOP_2"]
    assert len(top2) == 9
    assert scanner._reference_symbol == "BTCUSDT"
    assert {symbol for symbols in top2 for symbol in symbols} == {
        "BTCUSDT",
        "FXSUSDT",
        "XRPUSDT",
        "S0",
        "S1",
        "S2",
        "S3",
        "S4",
        "S5",
        "S6",
    }


@pytest.mark.asyncio
async def test_staged_deep_scans_run_concurrently_within_scanner_budget():
    scanner = Scanner()
    scanner._scan_semaphore = asyncio.Semaphore(2)
    active = 0
    maximum_active = 0

    async def scan_symbol(symbol, reference_klines):
        nonlocal active, maximum_active
        active += 1
        maximum_active = max(maximum_active, active)
        await asyncio.sleep(0.02)
        active -= 1
        return SimpleNamespace(symbol=symbol, composite_score=1.0)

    scanner.scan_symbol = scan_symbol

    async def on_stage(_symbols, _stage):
        return None

    await install_staged_scan(scanner, on_stage)

    await scanner.scan_all()

    assert maximum_active == 2
    assert active == 0


def test_deep_rotation_tracks_last_symbol_when_rank_order_changes():
    from aitos.intelligence.staged_scanner import _select_deep_symbols

    scanner = SimpleNamespace(_lightweight_fingerprints={})
    first = _select_deep_symbols(scanner, ["S0", "S1", "S2", "S3"])
    second = _select_deep_symbols(scanner, ["S2", "S0", "S1", "S3"])

    assert first == ["S0", "S1"]
    # Continue after S1 in the newly ranked pool, not at a stale numeric index.
    assert second == ["S3", "S2"]
    assert scanner._aitos_deep_rotation_last_symbol == "S2"


def test_higher_timeframe_context_remains_mandatory_after_short_term_discovery():
    from aitos.intelligence.multi_timeframe import (
        REQUIRED_TIMEFRAMES,
        TIMEFRAME_WEIGHTS,
    )

    assert {"1h", "4h"}.issubset(REQUIRED_TIMEFRAMES)
    assert TIMEFRAME_WEIGHTS["4h"] > TIMEFRAME_WEIGHTS["1m"]
    assert TIMEFRAME_WEIGHTS["1h"] > TIMEFRAME_WEIGHTS["5m"]
