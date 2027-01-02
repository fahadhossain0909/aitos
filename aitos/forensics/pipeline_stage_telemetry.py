"""Forensic telemetry for market-data receive, processing, and Redis boundaries.

This module is intentionally observational. It does not drop, reorder, retry, or
coalesce market-data events. It records enough timing information to distinguish
exchange/network delay from client buffering, event-loop starvation, application
processing, and Redis backpressure.
"""

from __future__ import annotations

import re
import time
from collections import defaultdict, deque
from functools import wraps
from typing import Any

_INSTALLED = False
_LOGGER_NAME = "aitos.forensics.e2e"


def _logger():
    from aitos.logging_setup import get_logger

    return get_logger(_LOGGER_NAME)


def _trace_id(envelope: Any, stream: str = "") -> str | None:
    """Build a canonical trace ID from an already-decoded exchange envelope."""
    if not isinstance(envelope, dict):
        return None
    data = envelope.get("data", envelope)
    if not isinstance(data, dict):
        return None
    symbol = str(data.get("s") or data.get("symbol") or stream.split("@", 1)[0]).upper()
    # AITOS TradeTick uses Binance's last raw trade ID (l), not aggregate ID a.
    event_id = data.get("l") or data.get("t") or data.get("u") or data.get("E")
    return f"md:{symbol}:{event_id}" if symbol and event_id is not None else None


_STREAM_RE = re.compile(r'"stream"\s*:\s*"([^"]+)"')
_SYMBOL_RE = re.compile(r'"(?:s|symbol)"\s*:\s*"([^"]+)"')
_TRADE_ID_PATTERNS = (
    re.compile(r'"l"\s*:\s*(\d+)'),
    re.compile(r'"t"\s*:\s*(\d+)'),
    re.compile(r'"u"\s*:\s*(\d+)'),
    re.compile(r'"E"\s*:\s*(\d+)'),
)
_EVENT_TIME_RE = re.compile(r'"T"\s*:\s*(\d+(?:\.\d+)?)')
_EVENT_TIME_FALLBACK_RE = re.compile(r'"E"\s*:\s*(\d+(?:\.\d+)?)')
_EVENT_TYPE_RE = re.compile(r'"e"\s*:\s*"([^"]+)"')


def _numeric(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _record(stats: dict[str, dict[str, float]], key: str, value: float) -> None:
    row = stats.setdefault(
        key,
        {"count": 0.0, "total_ms": 0.0, "max_ms": 0.0, "min_ms": value},
    )
    row["count"] += 1
    row["total_ms"] += value
    row["max_ms"] = max(row["max_ms"], value)
    row["min_ms"] = min(row["min_ms"], value)


def _format(stats: dict[str, dict[str, float]]) -> dict[str, dict[str, float | int]]:
    return {
        key: {
            "count": int(row["count"]),
            "total_ms": round(row["total_ms"], 3),
            "avg_ms": round(row["total_ms"] / row["count"], 3) if row["count"] else 0.0,
            "max_ms": round(row["max_ms"], 3),
            "min_ms": round(row["min_ms"], 3),
        }
        for key, row in sorted(stats.items())
    }


def _cgroup_stats() -> dict[str, int] | None:
    """Read Linux cgroup CPU/memory pressure counters without failing startup."""
    paths = (
        "/sys/fs/cgroup/cpu.stat",
        "/sys/fs/cgroup/cpu/cpu.stat",
    )
    for path in paths:
        try:
            result: dict[str, int] = {}
            with open(path, encoding="utf-8") as handle:
                for line in handle:
                    parts = line.split()
                    if len(parts) == 2:
                        try:
                            result[parts[0]] = int(parts[1])
                        except ValueError:
                            continue
            if result:
                return result
        except OSError:
            continue
    return None


def _cgroup_memory() -> dict[str, int] | None:
    for path in (
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ):
        try:
            with open(path, encoding="utf-8") as handle:
                return {"current_bytes": int(handle.read().strip())}
        except (OSError, ValueError):
            continue
    return None


class _WSReceiveProxy:
    """Proxy only the async iterator so the underlying websocket stays untouched."""

    def __init__(self, websocket: Any, adapter: Any) -> None:
        self._websocket = websocket
        self._adapter = adapter

    def __getattr__(self, name: str) -> Any:
        return getattr(self._websocket, name)

    def __aiter__(self):
        return self

    def _record_message(self, message: Any, started: float) -> Any:
        received_at_ms = time.time() * 1000
        wait_ms = (time.perf_counter() - started) * 1000
        stats = getattr(self._adapter, "_e2e_ws_stats", None)
        if stats is None:
            stats = {
                "messages": 0,
                "bytes": 0,
                "source_age_total_ms": 0.0,
                "source_age_max_ms": 0.0,
                "receive_wait_total_ms": 0.0,
                "receive_wait_max_ms": 0.0,
            }
            self._adapter._e2e_ws_stats = stats
        stats["messages"] += 1
        size = len(message) if isinstance(message, (str, bytes)) else 0
        stats["bytes"] += size
        stats["receive_wait_total_ms"] += wait_ms
        stats["receive_wait_max_ms"] = max(stats["receive_wait_max_ms"], wait_ms)

        stream = ""
        event_ms = None
        trace_id = None
        if isinstance(message, bytes):
            message_text = message.decode("utf-8", errors="replace")
        else:
            message_text = message if isinstance(message, str) else ""
        if message_text:
            # This is the receive hot path. The exchange adapter will decode
            # the full JSON frame immediately afterward; avoid a second full
            # json.loads() just to extract a few forensic fields.
            stream_match = _STREAM_RE.search(message_text)
            symbol_match = _SYMBOL_RE.search(message_text)
            event_type_match = _EVENT_TYPE_RE.search(message_text)
            stream = stream_match.group(1) if stream_match is not None else ""
            event_type = (
                event_type_match.group(1) if event_type_match is not None else ""
            )
            # Binance mark-price T is the next funding timestamp and kline T is
            # the candle close time. Neither is the event's source timestamp;
            # both streams must use E. Trade/depth streams continue to prefer T.
            uses_event_time = (
                "@markPrice" in stream
                or "@kline_" in stream
                or event_type in {"markPriceUpdate", "kline"}
            )
            event_time_match = (
                _EVENT_TIME_FALLBACK_RE.search(message_text)
                if uses_event_time
                else _EVENT_TIME_RE.search(message_text)
            )
            # Some Binance payloads contain a zero-valued transaction time (T)
            # while the event time (E) is valid. Prefer a positive T, otherwise
            # fall back to a positive E; zero is a sentinel, not Unix epoch.
            event_number_candidate = (
                _numeric(event_time_match.group(1))
                if event_time_match is not None
                else None
            )
            if event_number_candidate is None or event_number_candidate <= 0:
                fallback_match = _EVENT_TIME_FALLBACK_RE.search(message_text)
                fallback_number = (
                    _numeric(fallback_match.group(1))
                    if fallback_match is not None
                    else None
                )
                if fallback_number is not None and fallback_number > 0:
                    event_time_match = fallback_match
            event_id_match = None
            for pattern in _TRADE_ID_PATTERNS:
                event_id_match = pattern.search(message_text)
                if event_id_match is not None:
                    break
            if stream_match is not None:
                stream = stream_match.group(1)
            if event_time_match is not None:
                event_ms = event_time_match.group(1)
            symbol = (
                symbol_match.group(1).upper()
                if symbol_match is not None
                else stream.split("@", 1)[0].upper()
            )
            if symbol and event_id_match is not None:
                trace_id = f"md:{symbol}:{event_id_match.group(1)}"

        source_age_ms = None
        source_clock_skew_ms = None
        event_number = _numeric(event_ms)
        if event_number is not None and event_number > 0:
            signed_age_ms = received_at_ms - event_number
            if signed_age_ms >= 0:
                source_age_ms = signed_age_ms
                stats["source_age_total_ms"] += source_age_ms
                stats["source_age_max_ms"] = max(
                    stats["source_age_max_ms"], source_age_ms
                )
                samples = getattr(self._adapter, "_e2e_source_age_samples_ms", None)
                if samples is None:
                    samples = deque(maxlen=512)
                    self._adapter._e2e_source_age_samples_ms = samples
                samples.append(source_age_ms)
            else:
                # Do not clamp future exchange timestamps to zero: expose clock
                # skew separately and keep invalid ages out of latency percentiles.
                source_clock_skew_ms = -signed_age_ms
        wait_samples = getattr(self._adapter, "_e2e_receive_wait_samples_ms", None)
        if wait_samples is None:
            wait_samples = deque(maxlen=512)
            self._adapter._e2e_receive_wait_samples_ms = wait_samples
        wait_samples.append(wait_ms)

        sample = {
            "trace_id": trace_id,
            "stream": stream,
            "exchange_event_ms": event_number,
            "received_at_ms": round(received_at_ms, 3),
            "source_age_ms": (
                round(source_age_ms, 3) if source_age_ms is not None else None
            ),
            "source_clock_skew_ms": (
                round(source_clock_skew_ms, 3)
                if source_clock_skew_ms is not None
                else None
            ),
            "receive_wait_ms": round(wait_ms, 3),
            "bytes": size,
        }
        recent = getattr(self._adapter, "_e2e_ws_recent", None)
        if recent is None:
            recent = deque(maxlen=50)
            self._adapter._e2e_ws_recent = recent
        recent.append(sample)
        _logger().debug("market-data websocket receive", extra={"aitos_extra": sample})
        if source_age_ms is not None and source_age_ms >= 1000:
            gate = getattr(self._adapter, "_ws_lag_log_gate", None)
            if gate is None:
                from aitos.logging_setup import IntervalLogGate

                gate = IntervalLogGate(5.0)
                self._adapter._ws_lag_log_gate = gate
            allowed, suppressed = gate.allow(stream)
            if allowed:
                if suppressed:
                    sample = {**sample, "suppressed_since_last": suppressed}
                _logger().warning(
                    "market-data websocket receive lag",
                    extra={"aitos_extra": sample},
                )
        return message

    async def recv(self, *args: Any, **kwargs: Any) -> Any:
        started = time.perf_counter()
        message = await self._websocket.recv(*args, **kwargs)
        return self._record_message(message, started)

    async def __anext__(self):
        started = time.perf_counter()
        message = await self._websocket.__anext__()
        return self._record_message(message, started)


class _WSContextProxy:
    def __init__(self, context: Any, adapter: Any) -> None:
        self._context = context
        self._adapter = adapter
        self._websocket: Any = None

    def __getattr__(self, name: str) -> Any:
        target = self._websocket if self._websocket is not None else self._context
        return getattr(target, name)

    async def __aenter__(self):
        self._websocket = await self._context.__aenter__()
        return _WSReceiveProxy(self._websocket, self._adapter)

    async def __aexit__(self, exc_type, exc, tb):
        return await self._context.__aexit__(exc_type, exc, tb)


def _install_binance() -> None:
    """Wrap the adapter's actual recv() path, not only async iteration."""
    from aitos.exchange.binance import BinanceFuturesAdapter

    cls = BinanceFuturesAdapter
    if getattr(cls, "_pipeline_stage_ws_telemetry_installed", False):
        return
    cls._pipeline_stage_ws_telemetry_installed = True
    original_init = cls.__init__

    @wraps(original_init)
    def init_wrapper(self: Any, *args: Any, **kwargs: Any) -> None:
        original_init(self, *args, **kwargs)
        connector = getattr(self, "_ws_connector", None)
        if not callable(connector) or getattr(
            self, "_pipeline_stage_ws_connector_wrapped", False
        ):
            return

        @wraps(connector)
        def observed_connector(*connector_args: Any, **connector_kwargs: Any):
            return _WSContextProxy(connector(*connector_args, **connector_kwargs), self)

        self._ws_connector = observed_connector
        self._pipeline_stage_ws_connector_wrapped = True

    cls.__init__ = init_wrapper


def _install_eventbus() -> None:
    """Ensure public EventBus latency and watchdog telemetry is installed."""
    from aitos.eventbus.redis_bus import EventBus
    from aitos.forensics.safe_market_data_telemetry import install

    install(EventBus)


def _install_live_state() -> None:
    _install_live_state_real()


def install() -> None:
    global _INSTALLED
    if _INSTALLED:
        return
    _install_binance()
    _install_eventbus()
    _install_live_state()
    _INSTALLED = True


def _install_live_state_real() -> None:
    """Time the CPU-side state update where every accepted TradeTick enters."""
    try:
        from aitos.intelligence.live_state import LiveMarketStateStore
    except Exception:
        return
    cls = LiveMarketStateStore
    if getattr(cls, "_e2e_on_trade_installed", False):
        return
    cls._e2e_on_trade_installed = True
    original = cls.on_trade

    @wraps(original)
    def on_trade(self: Any, trade: Any, *args: Any, **kwargs: Any):
        started = time.perf_counter()
        result = original(self, trade, *args, **kwargs)
        elapsed = (time.perf_counter() - started) * 1000
        symbol = str(getattr(trade, "symbol", ""))
        trade_id = getattr(trade, "trade_id", None)
        sample = {
            "stage": "live_state_on_trade",
            "symbol": symbol,
            "trade_id": trade_id,
            "duration_ms": round(elapsed, 3),
            "trade_timestamp": getattr(
                getattr(trade, "timestamp", None), "isoformat", lambda: None
            )(),
            "at_ms": round(time.time() * 1000, 3),
        }
        stats = getattr(self, "_e2e_on_trade_stats", None)
        if stats is None:
            stats = defaultdict(lambda: {"count": 0.0, "total_ms": 0.0, "max_ms": 0.0})
            self._e2e_on_trade_stats = stats
        _record(stats, symbol or "unknown", elapsed)
        _logger().debug("live state trade processing", extra={"aitos_extra": sample})
        if elapsed >= 10:
            _logger().warning(
                "live state trade processing latency", extra={"aitos_extra": sample}
            )
        return result

    cls.on_trade = on_trade
