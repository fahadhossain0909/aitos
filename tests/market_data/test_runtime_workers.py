from aitos.market_data.runtime import GATEWAY_DRAIN_WORKERS


def test_canonical_gateway_uses_single_fifo_drain_owner():
    assert GATEWAY_DRAIN_WORKERS == 1
