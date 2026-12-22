"""Reusable WebSocket transport helpers for canonical venue adapters."""

from __future__ import annotations

import asyncio
import json
import time
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime, timezone
from math import ceil
from typing import Any

import websockets

from aitos.logging_setup import get_logger

from .adapter import CanonicalMarketDataAdapter
from .contracts import MarketEvent

logger = get_logger("aitos.market_data.websocket")
RECONNECT_STABLE_SECONDS = 30.0
Connect = Callable[[str], Awaitable[Any]]
ParserResult = MarketEvent | list[MarketEvent] | None


class JsonWebSocketAdapter(CanonicalMarketDataAdapter):
    """Small transport base shared by venue-specific JSON WebSocket adapters."""

    websocket_url: str
    heartbeat_interval_seconds: float | None = None
    heartbeat_message: str | dict[str, Any] | None = None
    # Exchanges may impose a hard/soft connection lifetime. Closing slightly
    # before that limit lets the reconnect loop establish a fresh connection
    # instead of waiting for an exchange-side forced disconnect.
    max_connection_lifetime_seconds: float | None = None

    def _connect(self, url: str):
        # Venue-level heartbeats are handled explicitly below. Keep protocol
        # ping/pong enabled as a transport-level safety net.
        return websockets.connect(
            url,
            ping_interval=20,
            ping_timeout=20,
            open_timeout=10,
            close_timeout=5,
            max_queue=4096,
        )

    async def _heartbeat(self, ws: Any) -> None:
        if self.heartbeat_interval_seconds is None or self.heartbeat_message is None:
            return
        while True:
            await asyncio.sleep(self.heartbeat_interval_seconds)
            payload = self.heartbeat_message
            if isinstance(payload, str):
                await ws.send(payload)
            else:
                await ws.send(json.dumps(payload))

    async def _lifetime_guard(self, ws: Any) -> None:
        lifetime = self.max_connection_lifetime_seconds
        if lifetime is None:
            return
        await asyncio.sleep(lifetime)
        logger.info(
            "canonical websocket lifetime reached; rotating connection",
            extra={"aitos_extra": {"url": self.websocket_url}},
        )
        await ws.close(code=1000, reason="planned connection rotation")

    async def _stream(
        self,
        symbols: list[str],
        subscribe_message: dict[str, Any],
        parser: Callable[[dict[str, Any]], ParserResult],
    ) -> AsyncIterator[MarketEvent]:
        normalized = list(dict.fromkeys(s.upper() for s in symbols))
        if not normalized:
            return
        backoff = 1.0
        reconnect_attempts = 0
        decode_samples_ms: deque[float] = deque(maxlen=512)
        parser_samples_ms: deque[float] = deque(maxlen=512)
        stream_key = getattr(parser, "__name__", "stream")
        telemetry = getattr(self, "_canonical_stream_recovery", None)
        if telemetry is None:
            telemetry = {}
            self._canonical_stream_recovery = telemetry
        state = telemetry.setdefault(
            stream_key,
            {
                "connection_attempts": 0,
                "connection_failures_before_first_event": 0,
                "reconnects": 0,
                "ever_received_event": False,
                "recovery_count": 0,
                "last_recovery_seconds": None,
                "recovery_samples_seconds": [],
                "sequence_resync_successes": 0,
                "sequence_resync_after_reconnect_successes": 0,
                "sequence_resync_failures": 0,
                "sequence_resync_pending": stream_key == "_parse_book",
                "sequence_gap_reconnects": 0,
                "sequence_duplicates": 0,
                "last_book_sequence": None,
                "last_book_sequence_by_symbol": {},
                "sequence_resync_pending_by_symbol": {},
                "sequence_resync_after_reconnect_pending_by_symbol": {},
                "last_disconnect_at": None,
            },
        )
        while True:
            heartbeat_task: asyncio.Task | None = None
            lifetime_task: asyncio.Task | None = None
            connected_at: float | None = None
            try:
                logger.info(
                    "opening canonical websocket",
                    extra={
                        "aitos_extra": {
                            "url": self.websocket_url,
                            "symbols": normalized,
                        }
                    },
                )
                state["connection_attempts"] = int(state["connection_attempts"]) + 1
                async with self._connect(self.websocket_url) as ws:
                    connected_at = time.monotonic()
                    await ws.send(json.dumps(subscribe_message))
                    if stream_key == "_parse_book":
                        pending_by_symbol = state.setdefault(
                            "sequence_resync_pending_by_symbol", {}
                        )
                        sequence_by_symbol = state.setdefault(
                            "last_book_sequence_by_symbol", {}
                        )
                        recovery_by_symbol = state.setdefault(
                            "sequence_resync_after_reconnect_pending_by_symbol", {}
                        )
                        reconnect_recovery = bool(state.get("ever_received_event"))
                        for symbol in normalized:
                            pending_by_symbol[symbol] = True
                            sequence_by_symbol[symbol] = None
                            recovery_by_symbol[symbol] = reconnect_recovery
                        state["sequence_resync_pending"] = True
                        state["last_book_sequence"] = None
                    logger.info(
                        "canonical websocket subscription sent",
                        extra={
                            "aitos_extra": {
                                "url": self.websocket_url,
                                "symbols": normalized,
                            }
                        },
                    )
                    if (
                        self.heartbeat_interval_seconds
                        and self.heartbeat_message is not None
                    ):
                        heartbeat_task = asyncio.create_task(self._heartbeat(ws))
                    if self.max_connection_lifetime_seconds is not None:
                        lifetime_task = asyncio.create_task(self._lifetime_guard(ws))
                    async for raw in ws:
                        # OKX uses text control frames such as "pong". They
                        # are transport/control messages, not market events.
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8")
                        if isinstance(raw, str) and raw.strip().lower() in {
                            "ping",
                            "pong",
                        }:
                            continue
                        decode_started = time.perf_counter()
                        try:
                            message = json.loads(raw)
                        except (TypeError, ValueError) as exc:
                            logger.warning(
                                "canonical websocket message decode failed",
                                extra={"aitos_extra": {"error": str(exc)}},
                            )
                            continue
                        finally:
                            decode_samples_ms.append(
                                (time.perf_counter() - decode_started) * 1000.0
                            )
                        if not isinstance(message, dict):
                            continue
                        parser_started = time.perf_counter()
                        try:
                            parsed = parser(message)
                        finally:
                            parser_latency_ms = (
                                time.perf_counter() - parser_started
                            ) * 1000.0
                            parser_samples_ms.append(parser_latency_ms)
                            if parser_latency_ms >= 10.0:
                                logger.warning(
                                    "canonical websocket parser blocked event loop",
                                    extra={
                                        "aitos_extra": {
                                            "url": self.websocket_url,
                                            "parser_ms": round(parser_latency_ms, 3),
                                            "threshold_ms": 10.0,
                                        }
                                    },
                                )
                        if parsed is None:
                            continue
                        events = parsed if isinstance(parsed, list) else [parsed]
                        publishable = []
                        for event in events:
                            if stream_key == "_parse_book":
                                event_kind = event.event_type.value
                                symbol = str(event.symbol).upper()
                                pending_by_symbol = state.setdefault(
                                    "sequence_resync_pending_by_symbol", {}
                                )
                                sequence_by_symbol = state.setdefault(
                                    "last_book_sequence_by_symbol", {}
                                )
                                # Sequence numbers and snapshot readiness are
                                # scoped to a symbol: multi-symbol venue streams
                                # interleave independent order-book sequences.
                                if symbol not in pending_by_symbol:
                                    pending_by_symbol[symbol] = True
                                    sequence_by_symbol[symbol] = None
                                symbol_pending = bool(pending_by_symbol[symbol])
                                last_sequence = sequence_by_symbol.get(symbol)
                                if symbol_pending:
                                    if event_kind != "book_snapshot":
                                        state["sequence_resync_failures"] = (
                                            int(state["sequence_resync_failures"]) + 1
                                        )
                                        continue
                                    pending_by_symbol[symbol] = False
                                    state["sequence_resync_successes"] = (
                                        int(state["sequence_resync_successes"]) + 1
                                    )
                                    recovery_by_symbol = state.setdefault(
                                        "sequence_resync_after_reconnect_pending_by_symbol",
                                        {},
                                    )
                                    if recovery_by_symbol.pop(symbol, False):
                                        state[
                                            "sequence_resync_after_reconnect_successes"
                                        ] = (
                                            int(
                                                state[
                                                    "sequence_resync_after_reconnect_successes"
                                                ]
                                            )
                                            + 1
                                        )
                                    sequence_by_symbol[symbol] = event.sequence
                                elif event_kind == "book_snapshot":
                                    sequence_by_symbol[symbol] = event.sequence
                                elif event_kind == "book_delta":
                                    previous_sequence = event.payload.get(
                                        "previous_update_id"
                                    )
                                    if (
                                        previous_sequence is not None
                                        and last_sequence is not None
                                        and int(previous_sequence) != int(last_sequence)
                                    ):
                                        state["sequence_gap_reconnects"] = (
                                            int(state["sequence_gap_reconnects"]) + 1
                                        )
                                        pending_by_symbol[symbol] = True
                                        sequence_by_symbol[symbol] = None
                                        state["sequence_resync_pending"] = True
                                        state["last_book_sequence"] = None
                                        raise RuntimeError(
                                            f"{symbol} order-book sequence gap: expected previous {last_sequence}, got {previous_sequence}"
                                        )
                                    if (
                                        event.sequence is not None
                                        and last_sequence is not None
                                        and int(event.sequence) <= int(last_sequence)
                                    ):
                                        state["sequence_duplicates"] = (
                                            int(state["sequence_duplicates"]) + 1
                                        )
                                        continue
                                    sequence_by_symbol[symbol] = event.sequence
                                state["sequence_resync_pending"] = any(
                                    bool(value) for value in pending_by_symbol.values()
                                )
                                state["last_book_sequence"] = sequence_by_symbol.get(
                                    symbol
                                )
                            publishable.append(event)
                        if not publishable:
                            continue
                        pending_since = state.get("last_disconnect_monotonic")
                        if isinstance(pending_since, (int, float)):
                            recovery_seconds = max(
                                0.0, time.monotonic() - pending_since
                            )
                            samples = state.setdefault("recovery_samples_seconds", [])
                            samples.append(recovery_seconds)
                            del samples[:-128]
                            state["recovery_count"] = int(state["recovery_count"]) + 1
                            state["last_recovery_seconds"] = round(recovery_seconds, 4)
                            state["last_recovery_at"] = time.time()
                            state["last_disconnect_monotonic"] = None
                        for event in publishable:
                            state["ever_received_event"] = True
                            yield event
                    # A clean WebSocket close ends async iteration without an
                    # exception. Treat it as a disconnect so reconnects cannot
                    # spin in a tight loop without backoff.
                    raise ConnectionError("canonical websocket stream closed")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                reconnect_attempts += 1
                if state.get("ever_received_event"):
                    state["reconnects"] = int(state["reconnects"]) + 1
                    state["last_disconnect_monotonic"] = time.monotonic()
                    state["last_disconnect_at"] = time.time()
                else:
                    state["connection_failures_before_first_event"] = (
                        int(state["connection_failures_before_first_event"]) + 1
                    )
                if stream_key == "_parse_book":
                    state["sequence_resync_pending"] = True
                if (
                    connected_at is not None
                    and time.monotonic() - connected_at >= RECONNECT_STABLE_SECONDS
                ):
                    backoff = 1.0
                logger.warning(
                    "canonical websocket disconnected; reconnecting",
                    extra={
                        "aitos_extra": {
                            "url": self.websocket_url,
                            "error": str(exc),
                            "backoff_seconds": backoff,
                            "reconnect_attempt": reconnect_attempts,
                            "decode_latency_ms": self._latency_summary(
                                decode_samples_ms
                            ),
                            "parser_latency_ms": self._latency_summary(
                                parser_samples_ms
                            ),
                        }
                    },
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 60.0)
            finally:
                for task in (heartbeat_task, lifetime_task):
                    if task is not None and not task.done():
                        task.cancel()
                tasks = [
                    task for task in (heartbeat_task, lifetime_task) if task is not None
                ]
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)

    def forensics_snapshot(self) -> dict[str, Any]:
        """Return bounded per-stream reconnect and sequence-resync evidence."""
        streams = getattr(self, "_canonical_stream_recovery", {})
        snapshots = {}
        for name, state in streams.items():
            values = sorted(
                float(value) for value in state.get("recovery_samples_seconds", [])
            )

            def percentile(fraction: float) -> float | None:
                if not values:
                    return None
                index = min(len(values) - 1, max(0, ceil(len(values) * fraction) - 1))
                return round(values[index], 4)

            snapshot = {
                key: (list(value) if isinstance(value, list) else value)
                for key, value in state.items()
                if key != "last_disconnect_monotonic"
            }
            snapshot["recovery_latency"] = {
                "count": len(values),
                "p50_seconds": percentile(0.50),
                "p95_seconds": percentile(0.95),
                "p99_seconds": percentile(0.99),
                "max_seconds": round(values[-1], 4) if values else None,
            }
            snapshots[name] = snapshot
        return {
            "venue": str(
                getattr(
                    getattr(self, "venue", None),
                    "value",
                    getattr(self, "venue", "unknown"),
                )
            ),
            "market_type": str(
                getattr(
                    getattr(self, "market_type", None),
                    "value",
                    getattr(self, "market_type", "unknown"),
                )
            ),
            "streams": snapshots,
        }

    @staticmethod
    def _latency_summary(samples: deque[float]) -> dict[str, float | int | None]:
        if not samples:
            return {
                "count": 0,
                "p50_ms": None,
                "p95_ms": None,
                "p99_ms": None,
                "max_ms": None,
            }
        ordered = sorted(samples)
        return {
            "count": len(ordered),
            "p50_ms": round(ordered[max(0, ceil(len(ordered) * 0.50) - 1)], 3),
            "p95_ms": round(ordered[max(0, ceil(len(ordered) * 0.95) - 1)], 3),
            "p99_ms": round(ordered[max(0, ceil(len(ordered) * 0.99) - 1)], 3),
            "max_ms": round(ordered[-1], 3),
        }

    @staticmethod
    def _timestamp_ms(value: Any) -> datetime:
        try:
            timestamp = float(value)
        except (TypeError, ValueError):
            return datetime.now(timezone.utc)
        return datetime.fromtimestamp(timestamp / 1000.0, tz=timezone.utc)

    @staticmethod
    def _float(value: Any) -> float:
        return float(value)
