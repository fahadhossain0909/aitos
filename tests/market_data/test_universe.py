import pytest

from aitos.market_data.universe import resolve_live_universe


class FakeExchange:
    async def fetch_exchange_info(self, symbols=None):
        return {
            "BTCUSDT": object(),
            "ETHUSDT": object(),
            "SOLUSDT": object(),
            "BTCUSD": object(),
            "ETHBTC": object(),
        }


@pytest.mark.asyncio
async def test_resolve_live_universe_returns_all_usdt_symbols():
    symbols = await resolve_live_universe(FakeExchange())
    assert symbols == ["BTCUSDT", "ETHUSDT", "SOLUSDT"]


@pytest.mark.asyncio
async def test_resolve_live_universe_fails_when_empty():
    class EmptyExchange:
        async def fetch_exchange_info(self, symbols=None):
            return {}

    with pytest.raises(
        RuntimeError, match="no eligible, trusted USDT perpetual symbols"
    ):
        await resolve_live_universe(EmptyExchange())


@pytest.mark.asyncio
async def test_resolve_live_universe_requires_valid_contract_metadata_for_non_core():
    class Metadata:
        def __init__(self, status, contract_type, quote_asset):
            self.status = status
            self.contract_type = contract_type
            self.quote_asset = quote_asset

    class Exchange:
        async def fetch_exchange_info(self, symbols=None):
            return {
                "BTCUSDT": Metadata("TRADING", "PERPETUAL", "USDT"),
                "SCAMUSDT": Metadata("TRADING", "CURRENT_QUARTER", "USDT"),
                "DELISTUSDT": Metadata("BREAK", "PERPETUAL", "USDT"),
                "BADQUOTEUSDT": Metadata("TRADING", "PERPETUAL", "BUSD"),
            }

        async def fetch_24h_tickers(self):
            return [
                {"symbol": "BTCUSDT", "quoteVolume": "30000000000", "count": 500000}
            ]

    assert await resolve_live_universe(Exchange()) == ["BTCUSDT"]


@pytest.mark.asyncio
async def test_resolve_live_universe_adds_only_liquid_dynamic_perpetuals():
    class Metadata:
        status = "TRADING"
        contract_type = "PERPETUAL"
        quote_asset = "USDT"
        onboard_date = 0

    class Exchange:
        async def fetch_exchange_info(self, symbols=None):
            return {
                "BTCUSDT": Metadata(),
                "ALPHAUSDT": Metadata(),
                "BETAUSDT": Metadata(),
            }

        async def fetch_24h_tickers(self):
            return [
                {"symbol": "BTCUSDT", "quoteVolume": "30000000000", "count": 500000},
                {"symbol": "ALPHAUSDT", "quoteVolume": "25000000", "count": 30000},
                {"symbol": "BETAUSDT", "quoteVolume": "1000000", "count": 5000},
            ]

    assert await resolve_live_universe(Exchange()) == ["BTCUSDT", "ALPHAUSDT"]


@pytest.mark.asyncio
async def test_resolve_live_universe_can_return_full_metadata_eligible_discovery_set():
    class Metadata:
        def __init__(self, onboard_date=0):
            self.status = "TRADING"
            self.contract_type = "PERPETUAL"
            self.quote_asset = "USDT"
            self.onboard_date = onboard_date

    class Exchange:
        async def fetch_exchange_info(self, symbols=None):
            return {
                "BTCUSDT": Metadata(),
                "ALPHAUSDT": Metadata(),
                "BETAUSDT": Metadata(),
                "NEWUSDT": Metadata(9_999_999_999_999),
                "QUARTERUSDT": type(
                    "Quarterly",
                    (),
                    {
                        "status": "TRADING",
                        "contract_type": "CURRENT_QUARTER",
                        "quote_asset": "USDT",
                        "onboard_date": 0,
                    },
                )(),
            }

        async def fetch_24h_tickers(self):
            raise AssertionError("full discovery must not pre-filter by 24h volume")

    symbols = await resolve_live_universe(
        Exchange(),
        min_contract_age_days=30,
        universe_limit=5000,
        include_all_eligible=True,
    )

    assert symbols == ["BTCUSDT", "ALPHAUSDT", "BETAUSDT"]


@pytest.mark.asyncio
async def test_full_discovery_universe_is_separate_from_50_symbol_subscription_limit():
    class Metadata:
        status = "TRADING"
        contract_type = "PERPETUAL"
        quote_asset = "USDT"
        onboard_date = 0

    class Exchange:
        async def fetch_exchange_info(self, symbols=None):
            return {f"S{i:02d}USDT": Metadata() for i in range(600)}

    symbols = await resolve_live_universe(
        Exchange(),
        core_symbols=(),
        min_contract_age_days=0,
        universe_limit=50,
        discovery_limit=5000,
        include_all_eligible=True,
    )

    assert len(symbols) == 600
    assert set(symbols) == {f"S{i:02d}USDT" for i in range(600)}
