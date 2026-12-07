from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from aitos.data.trade_recovery_guard import validate_recovery_window
from aitos.data.transport_telemetry import _filter_rest
from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource
from aitos.market_data.gateway import GatewayConfig, GatewayState, MarketDataGateway


def _event(event_type=MarketEventType.TRADE, *, seconds_in_future=10.0):
    now = datetime.now(timezone.utc)
    return MarketEvent(
        event_type=event_type,
        exchange="binance",
        market="usd_m_futures",
        symbol="BTCUSDT",
        event_time=now + timedelta(seconds=seconds_in_future),
        ingest_time=now,
        payload={"symbol": "BTCUSDT", "price": 100.0},
        source=MarketSource.WEBSOCKET,
    )


def test_gateway_rejects_exchange_event_far_ahead_of_local_clock():
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _event: None,
        GatewayConfig(max_future_skew_seconds=2.0),
    )
    gateway.begin_connect()
    gateway.mark_connected()

    assert gateway.accept(_event()) is False
    assert gateway.queue.qsize() == 0
    assert gateway.state is GatewayState.DEGRADED
    assert gateway.health.degraded is True
    assert gateway.health.last_error is not None


def test_gateway_allows_event_within_configured_future_clock_skew():
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _event: None,
        GatewayConfig(max_future_skew_seconds=2.0),
    )
    gateway.begin_connect()
    gateway.mark_connected()

    assert gateway.accept(_event(seconds_in_future=1.0)) is True


def test_gateway_does_not_reject_forming_kline_close_timestamp():
    gateway = MarketDataGateway(
        "binance",
        "usd_m_futures",
        lambda _event: None,
        GatewayConfig(max_future_skew_seconds=2.0),
    )
    gateway.begin_connect()
    gateway.mark_connected()

    assert gateway.accept(_event(MarketEventType.KLINE)) is True


def test_rest_transport_filter_rejects_future_trade_timestamps():
    now = datetime.now(timezone.utc)
    service = SimpleNamespace()
    future_trade = SimpleNamespace(
        symbol="BTCUSDT",
        trade_id=101,
        timestamp=now + timedelta(seconds=10),
    )
    fresh_trade = SimpleNamespace(
        symbol="BTCUSDT",
        trade_id=102,
        timestamp=now + timedelta(seconds=1),
    )

    accepted = _filter_rest(service, [future_trade, fresh_trade])

    assert accepted == [fresh_trade]
    assert service._transport_rest_future_timestamps_filtered == 1
    assert service._transport_rest_last_accepted_count == 1


def test_recovery_window_rejects_future_trade_timestamp():
    now = datetime.now(timezone.utc)
    future_trade = SimpleNamespace(
        symbol="BTCUSDT",
        trade_id=101,
        timestamp=now + timedelta(seconds=10),
    )

    accepted, rejected = validate_recovery_window(
        [future_trade],
        now=now,
        max_future_skew_seconds=2.0,
    )

    assert accepted == []
    assert rejected == 1
