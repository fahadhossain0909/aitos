"""Rolling stale-event health telemetry tests."""

from aitos.market_data.gateway import GatewayState, MarketDataGateway
from aitos.market_data.gateway_health import GatewayHealth


def test_stale_event_ratio_tracks_recent_observations():
    health = GatewayHealth("binance", "usd_m_futures")
    health.record_event()
    health.record_reject("stale_websocket", "stale")
    health.record_event()
    health.record_accept()

    assert health.stale_event_ratio_60s == 0.5
    assert health.snapshot()["stale_window_samples"] == 2


def test_stale_event_ratio_recovers_as_old_observations_expire():
    health = GatewayHealth("binance", "usd_m_futures")
    health._stale_window_seconds = 0
    health.record_event()
    health.record_reject("stale_websocket", "stale")
    health.record_event()

    assert health.stale_event_ratio_60s == 0.0


def test_successful_frame_does_not_mask_persistently_stale_gateway():
    gateway = MarketDataGateway("binance", "usd_m_futures", lambda _: None)
    gateway.health.record_event()
    gateway.health.record_reject("stale_websocket", "stale")
    gateway.mark_connected()

    assert gateway.state is GatewayState.DEGRADED
    assert gateway.health.connected is True
