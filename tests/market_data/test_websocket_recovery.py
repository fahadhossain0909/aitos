import json
from datetime import datetime, timezone

import pytest

from aitos.market_data.bybit_adapter import BybitCanonicalMarketDataAdapter
from aitos.market_data.contracts import MarketEvent, MarketEventType, MarketSource
from aitos.market_data.okx_adapter import OKXCanonicalMarketDataAdapter
from aitos.market_data.websocket_adapter import JsonWebSocketAdapter


class _FakeWebSocket:
    def __init__(self, frames):
        self._frames = iter(frames)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    async def send(self, _payload):
        return None

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            frame = next(self._frames)
        except StopIteration as exc:
            raise RuntimeError("injected websocket disconnect") from exc
        return json.dumps(frame)


class _BookAdapter(JsonWebSocketAdapter):
    websocket_url = "wss://example.invalid/public"

    def __init__(self, connections=None):
        self._connections = connections or [
            _FakeWebSocket(
                [
                    {"type": "delta", "sequence": 10},
                    {"type": "snapshot", "sequence": 11},
                ]
            ),
            _FakeWebSocket(
                [
                    {"type": "delta", "sequence": 12},
                    {"type": "snapshot", "sequence": 13},
                ]
            ),
        ]

    def _connect(self, _url):
        return self._connections.pop(0)

    def _parse_book(self, message):
        return MarketEvent(
            event_type=(
                MarketEventType.BOOK_SNAPSHOT
                if message["type"] == "snapshot"
                else MarketEventType.BOOK_DELTA
            ),
            exchange="test",
            market="perpetual",
            symbol="BTCUSDT",
            event_time=datetime.now(timezone.utc),
            payload={"last_update_id": message["sequence"]},
            source=MarketSource.WEBSOCKET,
            sequence=message["sequence"],
        )


@pytest.mark.asyncio
async def test_book_stream_waits_for_snapshot_after_initial_connect_and_reconnect():
    adapter = _BookAdapter()
    stream = adapter._stream(["BTCUSDT"], {"op": "subscribe"}, adapter._parse_book)

    first = await anext(stream)
    second = await anext(stream)
    await stream.aclose()

    assert first.event_type is MarketEventType.BOOK_SNAPSHOT
    assert first.sequence == 11
    assert second.event_type is MarketEventType.BOOK_SNAPSHOT
    assert second.sequence == 13

    evidence = adapter.forensics_snapshot()["streams"]["_parse_book"]
    assert evidence["sequence_resync_successes"] == 2
    assert evidence["sequence_resync_after_reconnect_successes"] == 1
    assert evidence["sequence_resync_failures"] == 2
    assert evidence["reconnects"] == 1
    assert evidence["recovery_count"] == 1
    assert evidence["last_recovery_seconds"] >= 0
    assert evidence["recovery_latency"]["count"] == 1
    assert evidence["recovery_latency"]["p50_seconds"] >= 0
    assert evidence["recovery_latency"]["p95_seconds"] >= 0
    assert evidence["recovery_latency"]["p99_seconds"] >= 0
    assert evidence["recovery_latency"]["max_seconds"] >= 0


@pytest.mark.asyncio
async def test_explicit_previous_sequence_gap_forces_reconnect_and_snapshot():
    adapter = _BookAdapter(
        [
            _FakeWebSocket(
                [
                    {"type": "snapshot", "sequence": 10},
                    {"type": "delta", "sequence": 11, "previous": 10},
                    {"type": "delta", "sequence": 12, "previous": 9},
                ]
            ),
            _FakeWebSocket([{"type": "snapshot", "sequence": 20}]),
        ]
    )

    def event_parser(message):
        event = adapter._parse_book(message)
        if event.event_type is MarketEventType.BOOK_DELTA:
            payload = dict(event.payload)
            payload["previous_update_id"] = message.get("previous")
            return MarketEvent(
                event_type=event.event_type,
                exchange=event.exchange,
                market=event.market,
                symbol=event.symbol,
                event_time=event.event_time,
                payload=payload,
                source=event.source,
                sequence=event.sequence,
            )
        return event

    event_parser.__name__ = "_parse_book"
    stream = adapter._stream(["BTCUSDT"], {"op": "subscribe"}, event_parser)
    first = await anext(stream)
    second = await anext(stream)
    third = await anext(stream)
    await stream.aclose()

    assert [first.sequence, second.sequence, third.sequence] == [10, 11, 20]
    evidence = adapter.forensics_snapshot()["streams"]["_parse_book"]
    assert evidence["sequence_gap_reconnects"] == 1
    assert evidence["sequence_resync_successes"] == 2
    assert evidence["sequence_resync_after_reconnect_successes"] == 1
    assert evidence["recovery_count"] == 1


def test_bybit_and_okx_book_parsers_preserve_previous_sequence_ids():
    bybit = BybitCanonicalMarketDataAdapter()
    bybit_event = bybit._parse_book(
        {
            "topic": "orderbook.50.BTCUSDT",
            "type": "delta",
            "ts": 1_800_000_000_000,
            "data": {
                "s": "BTCUSDT",
                "u": 102,
                "pu": 101,
                "seq": 9001,
                "b": [["50000", "1"]],
                "a": [["50001", "2"]],
            },
        }
    )
    okx = OKXCanonicalMarketDataAdapter()
    okx_event = okx._parse_book(
        {
            "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
            "data": [
                {
                    "instId": "BTC-USDT-SWAP",
                    "seqId": "202",
                    "prevSeqId": "201",
                    "ts": "1800000000000",
                    "action": "update",
                    "bids": [["50000", "1", "0", "1"]],
                    "asks": [["50001", "2", "0", "1"]],
                }
            ],
        }
    )

    assert bybit_event.payload["previous_update_id"] == 101
    assert okx_event.payload["previous_update_id"] == "201"


@pytest.mark.asyncio
async def test_clean_websocket_close_uses_reconnect_backoff(monkeypatch):
    import aitos.market_data.websocket_adapter as websocket_module

    class _CleanCloseWebSocket(_FakeWebSocket):
        async def __anext__(self):
            try:
                frame = next(self._frames)
            except StopIteration:
                raise StopAsyncIteration
            return json.dumps(frame)

    delays = []

    async def record_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(websocket_module.asyncio, "sleep", record_sleep)
    adapter = _BookAdapter(
        [
            _CleanCloseWebSocket([{"type": "snapshot", "sequence": 11}]),
            _CleanCloseWebSocket([{"type": "snapshot", "sequence": 13}]),
        ]
    )
    stream = adapter._stream(["BTCUSDT"], {"op": "subscribe"}, adapter._parse_book)

    first = await anext(stream)
    second = await anext(stream)
    await stream.aclose()

    assert first.sequence == 11
    assert second.sequence == 13
    assert delays == [1.0]



@pytest.mark.asyncio
async def test_multi_symbol_book_sequences_and_snapshot_gates_are_isolated():
    adapter = _BookAdapter(
        [
            _FakeWebSocket(
                [
                    {"type": "snapshot", "sequence": 10, "symbol": "BTCUSDT"},
                    {"type": "snapshot", "sequence": 5, "symbol": "ETHUSDT"},
                    {
                        "type": "delta",
                        "sequence": 11,
                        "previous": 10,
                        "symbol": "BTCUSDT",
                    },
                    {
                        "type": "delta",
                        "sequence": 6,
                        "previous": 5,
                        "symbol": "ETHUSDT",
                    },
                ]
            )
        ]
    )

    def parser(message):
        event = MarketEvent(
            event_type=(
                MarketEventType.BOOK_SNAPSHOT
                if message["type"] == "snapshot"
                else MarketEventType.BOOK_DELTA
            ),
            exchange="test",
            market="perpetual",
            symbol=message["symbol"],
            event_time=datetime.now(timezone.utc),
            payload={"previous_update_id": message.get("previous")},
            source=MarketSource.WEBSOCKET,
            sequence=message["sequence"],
        )
        return event

    parser.__name__ = "_parse_book"
    stream = adapter._stream(
        ["BTCUSDT", "ETHUSDT"], {"op": "subscribe"}, parser
    )
    events = [await anext(stream) for _ in range(4)]
    await stream.aclose()

    assert [(event.symbol, event.sequence) for event in events] == [
        ("BTCUSDT", 10),
        ("ETHUSDT", 5),
        ("BTCUSDT", 11),
        ("ETHUSDT", 6),
    ]
    evidence = adapter.forensics_snapshot()["streams"]["_parse_book"]
    assert evidence["sequence_resync_pending"] is False
    assert evidence["sequence_resync_after_reconnect_successes"] == 0
    assert evidence["last_book_sequence_by_symbol"] == {
        "BTCUSDT": 11,
        "ETHUSDT": 6,
    }


@pytest.mark.asyncio
async def test_multi_symbol_book_rejects_delta_until_each_symbol_has_snapshot():
    adapter = _BookAdapter(
        [
            _FakeWebSocket(
                [
                    {"type": "snapshot", "sequence": 10, "symbol": "BTCUSDT"},
                    {
                        "type": "delta",
                        "sequence": 6,
                        "previous": 5,
                        "symbol": "ETHUSDT",
                    },
                    {"type": "snapshot", "sequence": 5, "symbol": "ETHUSDT"},
                ]
            )
        ]
    )

    def parser(message):
        return MarketEvent(
            event_type=(
                MarketEventType.BOOK_SNAPSHOT
                if message["type"] == "snapshot"
                else MarketEventType.BOOK_DELTA
            ),
            exchange="test",
            market="perpetual",
            symbol=message["symbol"],
            event_time=datetime.now(timezone.utc),
            payload={"previous_update_id": message.get("previous")},
            source=MarketSource.WEBSOCKET,
            sequence=message["sequence"],
        )

    parser.__name__ = "_parse_book"
    stream = adapter._stream(
        ["BTCUSDT", "ETHUSDT"], {"op": "subscribe"}, parser
    )
    first = await anext(stream)
    second = await anext(stream)
    await stream.aclose()

    assert (first.symbol, first.sequence) == ("BTCUSDT", 10)
    assert (second.symbol, second.sequence) == ("ETHUSDT", 5)
    evidence = adapter.forensics_snapshot()["streams"]["_parse_book"]
    assert evidence["sequence_resync_failures"] == 1
    assert evidence["sequence_resync_pending"] is False
