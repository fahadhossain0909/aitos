"""Incremental Binance websocket SUBSCRIBE/UNSUBSCRIBE without reconnect storm.

Extracted so the large method can live outside ``binance.py`` while
``ManagedStreamSet`` and the adapter both share the same implementation.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

from aitos.logging_setup import get_logger
from aitos.market_data.endpoints import BINANCE_USDM_WS_MAX_LIFETIME_SECONDS

logger = get_logger("aitos.exchange.connect_raw_dynamic")

_WS_FRAME_TIMING: ContextVar[dict[str, float]] = ContextVar(
    "aitos_ws_frame_timing", default={}
)


def current_ws_frame_timing() -> dict[str, float]:
    """Return receive/decode timing for the frame currently yielded to a consumer."""
    return dict(_WS_FRAME_TIMING.get())


INITIAL_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 60.0
STABLE_CONNECTION_RESET_SECONDS = 60.0


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def connect_raw_dynamic(
    adapter: Any,
    get_streams: Callable[[], list[str]],
    changed: asyncio.Event,
    emit_reconnect: bool,
    label: str,
) -> AsyncIterator[tuple[Any, str]]:
    """Like ``_connect_raw``, but the subscribed stream set can change
    while the connection stays open.

    On every (re)connect, subscribes to whatever ``get_streams()``
    currently returns. While connected, whenever ``changed`` is set, the
    delta versus what is currently subscribed is sent as Binance
    SUBSCRIBE/UNSUBSCRIBE control frames over the *same* websocket — no
    reconnect, no orderbook re-bootstrap, no freshness gap. A reconnect
    only happens on genuine connection loss or the Binance-enforced
    lifecycle rotation, exactly as in ``_connect_raw``.
    """
    backoff = INITIAL_BACKOFF_SECONDS
    while True:
        streams = list(dict.fromkeys(get_streams()))
        if not streams:
            changed.clear()
            # Close the check/wait race: if a producer changed the desired
            # cohort just before clear(), observe it before sleeping.
            if get_streams():
                continue
            await changed.wait()
            continue
        base_url, _ = adapter._get_ws_base_url(streams)
        url = f"{base_url}?streams={'/'.join(streams)}"
        subscribed = set(streams)
        ws = None
        subscription_task: asyncio.Task | None = None
        termination_class = "unknown"
        disconnect_error_type: str | None = None
        disconnect_error: str | None = None
        connection_started_monotonic: float | None = None
        lifecycle_timeout = None
        try:
            started_at = _now_iso()
            connection_started_monotonic = asyncio.get_running_loop().time()
            transport = adapter._ws_transport
            connection_stats = transport.setdefault("managed_connections", {})
            stream_stats = connection_stats.setdefault(
                label,
                {
                    "connect_attempts": 0,
                    "connection_failure_count": 0,
                    "successful_handshakes": 0,
                    "close_count": 0,
                    "intentional_close_count": 0,
                    "normal_close_count": 0,
                    "abnormal_close_count": 0,
                    "lifecycle_rotation_count": 0,
                    "recv_timeout_count": 0,
                    "ping_timeout_count": 0,
                    "last_close_code": None,
                    "last_close_reason": None,
                    "last_disconnect_class": None,
                    "last_connection_uptime_seconds": None,
                },
            )
            stream_stats["connect_attempts"] += 1
            transport.update(
                {
                    "state": "connecting",
                    "current_url": url,
                    "streams": streams,
                    "connect_attempts": adapter._ws_transport["connect_attempts"] + 1,
                    "last_connect_started_at": started_at,
                    "last_error_type": None,
                    "last_error": None,
                    "subscription_mode": "managed_dynamic",
                }
            )
            logger.info(
                "Binance managed websocket connecting",
                extra={
                    "aitos_extra": {
                        "stage": "connect_started",
                        "url": url,
                        "streams": streams,
                        "label": label,
                    }
                },
            )
            async with adapter._ws_connector(url) as ws:
                handshake_at = _now_iso()
                stream_stats["successful_handshakes"] += 1
                adapter._ws_transport.update(
                    {
                        "state": "connected",
                        "successful_handshakes": adapter._ws_transport[
                            "successful_handshakes"
                        ]
                        + 1,
                        "last_handshake_at": handshake_at,
                    }
                )
                logger.info(
                    "Binance managed websocket connected",
                    extra={
                        "aitos_extra": {
                            "stage": "handshake_complete",
                            "url": url,
                            "label": label,
                            "subscription_mode": "managed_dynamic",
                        }
                    },
                )
                sub_request_id = 0
                first_message = True

                # Subscription changes run in one long-lived task. The previous
                # implementation created and cancelled a second task for every
                # market frame just to wait for ``changed``. Under a busy
                # combined stream that task churn delayed keepalive processing
                # and caused avoidable Binance ping timeouts.
                async def _apply_subscription_changes() -> None:
                    nonlocal sub_request_id, subscribed
                    while True:
                        await changed.wait()
                        changed.clear()
                        desired = set(dict.fromkeys(get_streams()))
                        to_add = sorted(desired - subscribed)
                        to_remove = sorted(subscribed - desired)
                        if to_add:
                            sub_request_id += 1
                            await ws.send(
                                json.dumps(
                                    {
                                        "method": "SUBSCRIBE",
                                        "params": to_add,
                                        "id": sub_request_id,
                                    }
                                )
                            )
                        if to_remove:
                            sub_request_id += 1
                            await ws.send(
                                json.dumps(
                                    {
                                        "method": "UNSUBSCRIBE",
                                        "params": to_remove,
                                        "id": sub_request_id,
                                    }
                                )
                            )
                        if to_add or to_remove:
                            subscribed = desired
                            adapter._ws_transport["streams"] = list(desired)
                            logger.info(
                                "Binance managed stream subscription delta applied",
                                extra={
                                    "aitos_extra": {
                                        "stage": "subscribe_delta",
                                        "label": label,
                                        "added": to_add,
                                        "removed": to_remove,
                                    }
                                },
                            )

                # Do not clear ``changed`` after the handshake: an update may
                # arrive while connecting. The updater sees that pending event.
                subscription_task = asyncio.create_task(
                    _apply_subscription_changes(),
                    name=f"aitos-ws-subscriptions-{label}",
                )

                lifecycle_timeout = asyncio.timeout(
                    BINANCE_USDM_WS_MAX_LIFETIME_SECONDS
                )
                async with lifecycle_timeout:
                    while True:
                        if subscription_task.done():
                            error = subscription_task.exception()
                            if error is not None:
                                raise error
                            raise RuntimeError(
                                "Binance subscription updater exited unexpectedly"
                            )
                        raw_message = await ws.recv()
                        frame_received_monotonic = time.monotonic()
                        frame_received_epoch_ms = time.time() * 1000.0
                        adapter._ws_transport["frames_received"] += 1
                        if first_message:
                            adapter._ws_transport["last_first_frame_at"] = _now_iso()
                            first_message = False
                        decode_started_monotonic = time.monotonic()
                        envelope = json.loads(raw_message)
                        decode_completed_monotonic = time.monotonic()
                        decode_completed_epoch_ms = time.time() * 1000.0
                        # Control-frame acks have no "stream" / "data"
                        if (
                            isinstance(envelope, dict)
                            and ("result" in envelope or envelope.get("id") is not None)
                            and "stream" not in envelope
                            and "data" not in envelope
                        ):
                            continue
                        if "stream" in envelope or "data" in envelope:
                            payload = envelope.get("data", envelope)
                            stream_name = envelope.get("stream", "")
                        else:
                            payload, stream_name = envelope, ""
                        adapter._ws_transport["market_events_received"] += 1
                        adapter._ws_transport["last_market_event_at"] = _now_iso()
                        latency = getattr(ws, "latency", None)
                        if isinstance(latency, (int, float)) and latency >= 0:
                            rtt_ms = float(latency) * 1000.0
                            adapter._ws_transport["last_ping_rtt_ms"] = round(rtt_ms, 3)
                            adapter._ws_transport["max_ping_rtt_ms"] = max(
                                float(
                                    adapter._ws_transport.get("max_ping_rtt_ms", 0.0)
                                ),
                                rtt_ms,
                            )
                        timing_token = _WS_FRAME_TIMING.set(
                            {
                                "ws_frame_received_monotonic": frame_received_monotonic,
                                "ws_frame_received_epoch_ms": frame_received_epoch_ms,
                                "ws_decode_started_monotonic": decode_started_monotonic,
                                "ws_decode_completed_monotonic": decode_completed_monotonic,
                                "ws_decode_completed_epoch_ms": decode_completed_epoch_ms,
                            }
                        )
                        try:
                            yield payload, stream_name
                        finally:
                            try:
                                _WS_FRAME_TIMING.reset(timing_token)
                            except ValueError:
                                # Async generators may be closed from a different
                                # task/context than the one that first advanced
                                # them. ContextVar tokens are context-bound; on
                                # cross-context close, clear the timing snapshot
                                # in the closing context instead of treating
                                # cleanup as a transport failure and reconnecting.
                                _WS_FRAME_TIMING.set({})
        except asyncio.CancelledError:
            termination_class = "intentional_cancel"
            if ws is not None:
                adapter._ws_transport.update(
                    {
                        "last_close_at": _now_iso(),
                        "last_close_code": getattr(ws, "close_code", None),
                        "last_close_reason": getattr(ws, "close_reason", None),
                        "last_disconnect_class": termination_class,
                        "last_close_stream": label,
                    }
                )
            raise
        except (TimeoutError, asyncio.TimeoutError) as exc:
            if ws is None:
                termination_class = "connect_failure"
                disconnect_error_type = type(exc).__name__
                disconnect_error = str(exc)[:500]
                adapter._ws_transport.update(
                    {
                        "state": "error",
                        "last_close_at": _now_iso(),
                        "last_disconnect_class": termination_class,
                        "last_error_type": disconnect_error_type,
                        "last_error": disconnect_error,
                    }
                )
                adapter._ws_transport["connection_failure_count"] = (
                    int(adapter._ws_transport.get("connection_failure_count", 0)) + 1
                )
                stream_stats["connection_failure_count"] = (
                    int(stream_stats.get("connection_failure_count", 0)) + 1
                )
                logger.error(
                    "Binance managed websocket connection timed out",
                    extra={
                        "aitos_extra": {
                            "stage": "connect_timeout",
                            "label": label,
                            "error_type": disconnect_error_type,
                        }
                    },
                )
            elif lifecycle_timeout is not None and lifecycle_timeout.expired():
                termination_class = "lifecycle_rotation"
                adapter._ws_transport.update(
                    {
                        "state": "lifecycle_rotation",
                        "last_close_at": _now_iso(),
                        "last_close_code": getattr(ws, "close_code", None),
                        "last_close_reason": getattr(ws, "close_reason", None),
                        "last_disconnect_class": termination_class,
                        "last_close_stream": label,
                        "lifecycle_rotation_count": (
                            adapter._ws_transport.get("lifecycle_rotation_count", 0)
                            + 1
                        ),
                    }
                )
                logger.info(
                    "Binance managed websocket lifecycle rotation",
                    extra={
                        "aitos_extra": {
                            "stage": "lifecycle_rotation",
                            "label": label,
                        }
                    },
                )
            else:
                termination_class = "recv_timeout"
                disconnect_error_type = type(exc).__name__
                disconnect_error = str(exc)[:500]
                adapter._ws_transport.update(
                    {
                        "state": "reconnecting",
                        "last_close_at": _now_iso(),
                        "last_close_code": getattr(ws, "close_code", None),
                        "last_close_reason": getattr(ws, "close_reason", None),
                        "last_disconnect_class": termination_class,
                        "last_close_stream": label,
                        "last_error_type": disconnect_error_type,
                        "last_error": disconnect_error,
                    }
                )
                logger.error(
                    "Binance managed websocket receive timed out before planned lifecycle rotation",
                    extra={
                        "aitos_extra": {
                            "stage": "recv_timeout",
                            "label": label,
                            "error_type": disconnect_error_type,
                            "error": disconnect_error,
                            "planned_lifetime_seconds": (
                                BINANCE_USDM_WS_MAX_LIFETIME_SECONDS
                            ),
                        }
                    },
                )
        except Exception as exc:
            disconnect_error_type = type(exc).__name__
            disconnect_error = str(exc)[:500]
            close_code = getattr(ws, "close_code", None)
            termination_class = (
                "connect_failure"
                if ws is None
                else (
                    "remote_clean_close"
                    if close_code in (1000, 1001)
                    else "abnormal_error"
                )
            )
            if ws is None:
                adapter._ws_transport["connection_failure_count"] = (
                    adapter._ws_transport.get("connection_failure_count", 0) + 1
                )
                stream_stats["connection_failure_count"] = (
                    int(stream_stats.get("connection_failure_count", 0)) + 1
                )
            adapter._ws_transport.update(
                {
                    "state": (
                        "reconnecting"
                        if termination_class == "remote_clean_close"
                        else "error"
                    ),
                    "last_disconnect_error_type": disconnect_error_type,
                    "last_disconnect_error": disconnect_error,
                    "last_close_code": getattr(ws, "close_code", None),
                    "last_close_reason": getattr(ws, "close_reason", None),
                    "last_disconnect_class": termination_class,
                    "last_close_stream": label,
                    "last_error_type": type(exc).__name__,
                    "last_error": str(exc),
                    "last_close_at": _now_iso(),
                }
            )
            logger.error(
                "Binance managed websocket error",
                extra={
                    "aitos_extra": {
                        "stage": "error",
                        "label": label,
                        "error_type": type(exc).__name__,
                        "error": str(exc),
                    }
                },
            )
        finally:
            if subscription_task is not None and not subscription_task.done():
                subscription_task.cancel()
                await asyncio.gather(subscription_task, return_exceptions=True)
            if ws is not None:
                transport = adapter._ws_transport
                for metric in (
                    "close_count",
                    "intentional_close_count",
                    "normal_close_count",
                    "abnormal_close_count",
                    "lifecycle_rotation_count",
                    "recv_timeout_count",
                    "ping_timeout_count",
                ):
                    transport.setdefault(metric, 0)
                transport["close_count"] = int(transport["close_count"]) + 1
                transport["last_close_code"] = getattr(ws, "close_code", None)
                transport["last_close_reason"] = getattr(ws, "close_reason", None)
                transport["last_disconnect_class"] = termination_class
                transport["last_disconnect_error_type"] = disconnect_error_type
                transport["last_disconnect_error"] = disconnect_error
                transport["last_close_stream"] = label
                stream_stats = transport.setdefault(
                    "managed_connections", {}
                ).setdefault(label, {})
                stream_stats["last_disconnect_error_type"] = disconnect_error_type
                stream_stats["last_disconnect_error"] = disconnect_error
                stream_stats["close_count"] = (
                    int(stream_stats.get("close_count", 0)) + 1
                )
                stream_stats["last_close_code"] = transport["last_close_code"]
                stream_stats["last_close_reason"] = transport["last_close_reason"]
                stream_stats["last_disconnect_class"] = termination_class
                if connection_started_monotonic is not None:
                    uptime = max(
                        0.0,
                        asyncio.get_running_loop().time()
                        - connection_started_monotonic,
                    )
                    transport["last_connection_uptime_seconds"] = round(uptime, 3)
                    stream_stats["last_connection_uptime_seconds"] = round(uptime, 3)
                    if uptime >= STABLE_CONNECTION_RESET_SECONDS:
                        backoff = INITIAL_BACKOFF_SECONDS
                        transport["last_stable_connection_uptime_seconds"] = round(
                            uptime, 3
                        )
                counter = {
                    "intentional_cancel": "intentional_close_count",
                    "remote_clean_close": "normal_close_count",
                    "abnormal_error": "abnormal_close_count",
                    "recv_timeout": "abnormal_close_count",
                }.get(termination_class)
                if counter is not None:
                    transport[counter] = int(transport.get(counter, 0)) + 1
                    stream_counter = counter
                    stream_stats[stream_counter] = (
                        int(stream_stats.get(stream_counter, 0)) + 1
                    )
                if termination_class == "recv_timeout":
                    transport["recv_timeout_count"] = (
                        int(transport["recv_timeout_count"]) + 1
                    )
                    stream_stats["recv_timeout_count"] = (
                        int(stream_stats.get("recv_timeout_count", 0)) + 1
                    )
                if "keepalive ping timeout" in (disconnect_error or "").lower():
                    transport["ping_timeout_count"] = (
                        int(transport["ping_timeout_count"]) + 1
                    )
                    stream_stats["ping_timeout_count"] = (
                        int(stream_stats.get("ping_timeout_count", 0)) + 1
                    )
                elif termination_class == "lifecycle_rotation":
                    transport["lifecycle_rotation_count"] = (
                        int(transport["lifecycle_rotation_count"]) + 1
                    )
                    stream_stats["lifecycle_rotation_count"] = (
                        int(stream_stats.get("lifecycle_rotation_count", 0)) + 1
                    )
        if emit_reconnect:
            yield None, "__reconnect__"
        logger.warning(
            "Binance managed stream reconnecting",
            extra={
                "aitos_extra": {
                    "stage": "reconnect_wait",
                    "label": label,
                    "backoff_seconds": backoff,
                }
            },
        )
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
