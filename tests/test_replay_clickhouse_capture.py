import json
from datetime import datetime, timedelta, timezone

import pytest

from scripts.replay_clickhouse_capture import _capture_rows, _chunks, _percentile


def _symbol_capture():
    now = datetime.now(timezone.utc).isoformat()
    return {
        "complete_for_replay": True,
        "counts": {
            "trade_ticks": 1,
            "depth_events": 1,
            "klines": 1,
            "book_seed": 1,
        },
        "book_seed": {
            "time": (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat(),
            "bids": [["49999", "2.0"]],
            "asks": [["50001", "2.0"]],
            "last_update_id": 6,
        },
        "trade_ticks": [
            {
                "time": now,
                "trade_id": 7,
                "price": 50000.0,
                "quantity": 0.01,
                "side": "buy",
                "is_buyer_maker": False,
            }
        ],
        "depth_events": [
            {
                "event_time": now,
                "final_update_id": 11,
                "previous_update_id": 10,
                "payload": {"b": [["49999", "1.2"]], "a": [["50001", "1.1"]]},
            }
        ],
        "klines": [
            {
                "time": now,
                "open": 49900.0,
                "high": 50100.0,
                "low": 49800.0,
                "close": 50000.0,
                "volume": 12.5,
            }
        ],
    }


def test_capture_replay_builds_chronological_btc_ltc_rows():
    report = {
        "complete_for_replay": True,
        "capture_type": "read_only_clickhouse_latency_replay",
        "symbols": {
            "BTCUSDT": _symbol_capture(),
            "LTCUSDT": _symbol_capture(),
        },
    }

    rows = _capture_rows(report)

    assert len(rows) == 8
    assert {row[1] for row in rows} == {"BTCUSDT", "LTCUSDT"}
    assert {row[2] for row in rows} == {
        "trade",
        "book_snapshot",
        "book_delta",
        "kline",
    }
    assert [row[0] for row in rows] == list(range(8))
    assert all(isinstance(row[3], datetime) for row in rows)
    assert all(isinstance(row[6], str) for row in rows)
    depth_row = next(row for row in rows if row[2] == "book_delta")
    depth_payload = json.loads(depth_row[6])
    assert depth_payload["final_update_id"] == 11
    assert depth_payload["previous_update_id"] == 10


def test_capture_replay_rejects_incomplete_or_missing_symbol_capture():
    with pytest.raises(ValueError, match="not complete_for_replay"):
        _capture_rows({"complete_for_replay": False, "symbols": {}})

    with pytest.raises(ValueError, match="both BTCUSDT and LTCUSDT"):
        _capture_rows(
            {"complete_for_replay": True, "symbols": {"BTCUSDT": _symbol_capture()}}
        )


def test_capture_replay_requires_all_event_types_per_symbol():
    capture = _symbol_capture()
    capture["depth_events"] = []
    with pytest.raises(ValueError, match="trade, depth and kline"):
        _capture_rows(
            {
                "complete_for_replay": True,
                "symbols": {"BTCUSDT": capture, "LTCUSDT": _symbol_capture()},
            }
        )


def test_batch_chunks_preserve_every_row_and_partial_tail():
    rows = list(range(11))
    assert _chunks(rows, 4) == [list(range(4)), list(range(4, 8)), [8, 9, 10]]


def test_percentile_returns_none_for_empty_samples_and_nearest_rank():
    assert _percentile([], 0.95) is None
    assert _percentile([1.0, 2.0, 3.0, 4.0], 0.95) == 4.0
