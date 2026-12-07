from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

import aitos.exchange.connect_raw_dynamic as dynamic_transport
from aitos.exchange.connect_raw_dynamic import (
    connect_raw_dynamic,
    current_ws_frame_timing,
)
from aitos.market_data.binance_auxiliary import _event
from aitos.market_data.contracts import MarketEventType


def _adapter(ws):
    adapter = MagicMock()
    adapter._ws_transport = {
        "state": "idle",
        "connect_attempts": 0,
        "successful_handshakes": 0,
        "frames_received": 0,
        "market_events_received": 0,
        "close_count": 0,
    }
    adapter._get_ws_base_url.return_value = (
        "wss://fstream.binance.com/stream",
        "",
    )
    adapter._ws_connector.return_value.__aenter__.return_value = ws
    return adapter


async def _wait_for_state(adapter, expected):
    async with asyncio.timeout(2):
        while adapter._ws_transport["state"] != expected:
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_websocket_frame_exposes_receive_and_decode_monotonic_timestamps():
    ws = AsyncMock()
    ws.recv.return_value = json.dumps(
        {"stream": "btcusdt@aggTrade", "data": {"e": "aggTrade"}}
    )
    adapter = _adapter(ws)
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: ["btcusdt@aggTrade"],
        changed=asyncio.Event(),
        emit_reconnect=False,
        label="trades",
    )

    payload, stream = await generator.__anext__()
    timing = current_ws_frame_timing()
    normalized_event = _event(
        MarketEventType.TRADE,
        "BTCUSDT",
        payload,
        datetime.now(timezone.utc),
    )

    assert stream == "btcusdt@aggTrade"
    assert payload["e"] == "aggTrade"
    assert (
        normalized_event.stage_timestamps["ws_frame_received_monotonic"]
        == timing["ws_frame_received_monotonic"]
    )
    assert (
        normalized_event.stage_timestamps["event_normalized_monotonic"]
        >= timing["ws_decode_completed_monotonic"]
    )
    assert (
        timing["ws_frame_received_monotonic"] <= timing["ws_decode_started_monotonic"]
    )
    assert (
        timing["ws_decode_started_monotonic"] <= timing["ws_decode_completed_monotonic"]
    )
    assert timing["ws_frame_received_epoch_ms"] > 0

    await generator.aclose()
    assert current_ws_frame_timing() == {}


@pytest.mark.asyncio
async def test_abnormal_disconnect_captures_close_reason_and_counts_once():
    ws = AsyncMock()
    ws.close_code = 1006
    ws.close_reason = "abnormal closure"
    ws.recv.side_effect = ConnectionResetError("tcp reset")
    adapter = _adapter(ws)
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: ["btcusdt@aggTrade"],
        changed=asyncio.Event(),
        emit_reconnect=False,
        label="trades",
    )

    task = asyncio.create_task(generator.asend(None))
    await _wait_for_state(adapter, "error")
    await asyncio.sleep(0)

    transport = adapter._ws_transport
    assert transport["close_count"] == 1
    assert transport["abnormal_close_count"] == 1
    assert transport["intentional_close_count"] == 0
    assert transport["last_disconnect_class"] == "abnormal_error"
    assert transport["last_close_code"] == 1006
    assert transport["last_close_reason"] == "abnormal closure"
    assert transport["last_close_stream"] == "trades"
    assert transport["last_connection_uptime_seconds"] >= 0
    per_stream = transport["managed_connections"]["trades"]
    assert per_stream["connect_attempts"] == 1
    assert per_stream["successful_handshakes"] == 1
    assert per_stream["abnormal_close_count"] == 1

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await generator.aclose()


@pytest.mark.asyncio
async def test_generator_cancellation_is_not_counted_as_abnormal_disconnect():
    ws = AsyncMock()
    ws.recv.side_effect = asyncio.Event().wait
    adapter = _adapter(ws)
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: ["btcusdt@aggTrade"],
        changed=asyncio.Event(),
        emit_reconnect=False,
        label="trades",
    )

    task = asyncio.create_task(generator.asend(None))
    await _wait_for_state(adapter, "connected")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await generator.aclose()

    transport = adapter._ws_transport
    assert transport["close_count"] == 1
    assert transport["intentional_close_count"] == 1
    assert transport.get("abnormal_close_count", 0) == 0
    assert transport["last_disconnect_class"] == "intentional_cancel"
    assert transport["managed_connections"]["trades"]["intentional_close_count"] == 1


@pytest.mark.asyncio
async def test_short_lived_successful_handshakes_do_not_reset_reconnect_backoff(
    monkeypatch,
):
    ws = AsyncMock()
    ws.recv.side_effect = ConnectionResetError("flapping connection")
    adapter = _adapter(ws)
    delays = []

    async def record_sleep(delay):
        delays.append(delay)
        if len(delays) == 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(dynamic_transport.asyncio, "sleep", record_sleep)
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: ["btcusdt@aggTrade"],
        changed=asyncio.Event(),
        emit_reconnect=True,
        label="trades",
    )

    with pytest.raises(asyncio.CancelledError):
        async for _ in generator:
            pass
    await generator.aclose()

    assert delays == [1.0, 2.0, 4.0]


@pytest.mark.asyncio
async def test_reconnect_backoff_resets_after_stable_connection(monkeypatch):
    ws = AsyncMock()
    ws.recv.side_effect = ConnectionResetError("connection ended after stable period")
    adapter = _adapter(ws)
    delays = []
    monkeypatch.setattr(dynamic_transport, "STABLE_CONNECTION_RESET_SECONDS", 0.0)

    async def record_sleep(delay):
        delays.append(delay)
        if len(delays) == 2:
            raise asyncio.CancelledError

    monkeypatch.setattr(dynamic_transport.asyncio, "sleep", record_sleep)
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: ["btcusdt@aggTrade"],
        changed=asyncio.Event(),
        emit_reconnect=True,
        label="trades",
    )

    with pytest.raises(asyncio.CancelledError):
        async for _ in generator:
            pass
    await generator.aclose()

    assert delays == [1.0, 1.0]


@pytest.mark.asyncio
async def test_failed_handshake_is_not_counted_as_an_established_socket_close(
    monkeypatch,
):
    adapter = _adapter(AsyncMock())
    adapter._ws_connector.side_effect = OSError("connection refused")

    async def stop_after_first_backoff(_delay):
        raise asyncio.CancelledError

    monkeypatch.setattr(dynamic_transport.asyncio, "sleep", stop_after_first_backoff)
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: ["btcusdt@aggTrade"],
        changed=asyncio.Event(),
        emit_reconnect=True,
        label="trades",
    )

    with pytest.raises(asyncio.CancelledError):
        async for _ in generator:
            pass
    await generator.aclose()

    transport = adapter._ws_transport
    assert transport["connect_attempts"] == 1
    assert transport["successful_handshakes"] == 0
    assert transport["connection_failure_count"] == 1
    assert transport["close_count"] == 0
    assert transport["managed_connections"]["trades"]["connection_failure_count"] == 1


@pytest.mark.asyncio
async def test_subscription_updates_do_not_cancel_the_market_receive():
    ws = AsyncMock()
    recv_started = asyncio.Event()
    recv_cancelled = asyncio.Event()
    update_sent = asyncio.Event()
    sent_messages = []

    async def _recv():
        recv_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            recv_cancelled.set()
            raise

    async def _send(raw):
        sent_messages.append(json.loads(raw))
        update_sent.set()

    ws.recv.side_effect = _recv
    ws.send.side_effect = _send
    adapter = _adapter(ws)
    streams = ["btcusdt@aggTrade"]
    changed = asyncio.Event()
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: list(streams),
        changed=changed,
        emit_reconnect=False,
        label="trades",
    )

    task = asyncio.create_task(generator.asend(None))
    await _wait_for_state(adapter, "connected")
    await asyncio.wait_for(recv_started.wait(), timeout=1.0)

    streams.append("ethusdt@aggTrade")
    changed.set()
    await asyncio.wait_for(update_sent.wait(), timeout=1.0)

    assert sent_messages == [
        {
            "method": "SUBSCRIBE",
            "params": ["ethusdt@aggTrade"],
            "id": 1,
        }
    ]
    assert not recv_cancelled.is_set()

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await generator.aclose()
    assert recv_cancelled.is_set()


@pytest.mark.asyncio
async def test_recv_timeout_is_not_misreported_as_planned_lifecycle_rotation():
    ws = AsyncMock()
    ws.recv.side_effect = asyncio.TimeoutError("recv deadline elapsed")
    adapter = _adapter(ws)
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: ["btcusdt@aggTrade"],
        changed=asyncio.Event(),
        emit_reconnect=False,
        label="trades",
    )

    task = asyncio.create_task(generator.asend(None))
    await _wait_for_state(adapter, "reconnecting")
    await asyncio.sleep(0)

    transport = adapter._ws_transport
    assert transport["last_disconnect_class"] == "recv_timeout"
    assert transport["recv_timeout_count"] == 1
    assert transport["lifecycle_rotation_count"] == 0
    assert transport["abnormal_close_count"] == 1
    assert transport["managed_connections"]["trades"]["recv_timeout_count"] == 1

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await generator.aclose()


@pytest.mark.asyncio
async def test_keepalive_ping_timeout_has_a_dedicated_counter():
    ws = AsyncMock()
    ws.recv.side_effect = ConnectionError(
        "sent 1011 (internal error) keepalive ping timeout"
    )
    adapter = _adapter(ws)
    generator = connect_raw_dynamic(
        adapter,
        get_streams=lambda: ["btcusdt@aggTrade"],
        changed=asyncio.Event(),
        emit_reconnect=False,
        label="trades",
    )

    task = asyncio.create_task(generator.asend(None))
    await _wait_for_state(adapter, "error")
    await asyncio.sleep(0)

    transport = adapter._ws_transport
    assert transport["ping_timeout_count"] == 1
    assert transport["last_disconnect_class"] == "abnormal_error"
    assert transport["managed_connections"]["trades"]["ping_timeout_count"] == 1

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await generator.aclose()
