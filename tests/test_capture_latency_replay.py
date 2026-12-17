import asyncio
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from capture_latency_replay import capture  # noqa: E402


def test_capture_uses_seed_snapshot_time_for_contiguous_depth_warmup():
    start = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=1)
    seed_time = start - timedelta(seconds=5)

    class FakeClient:
        def __init__(self):
            self.calls = []

        async def query(self, sql, parameters):
            self.calls.append((sql, parameters))
            if "FROM trade_ticks" in sql:
                return SimpleNamespace(
                    result_rows=[
                        (start + timedelta(seconds=1), 1001, 100.0, 0.5, "BUY", 0)
                    ]
                )
            if "FROM market_event_versions" in sql:
                return SimpleNamespace(
                    result_rows=[
                        (
                            start,
                            99.0,
                            102.0,
                            98.0,
                            101.0,
                            1000.0,
                            100100.0,
                            50,
                            600.0,
                            60060.0,
                        )
                    ]
                )
            if "FROM order_book_snapshots" in sql:
                return SimpleNamespace(
                    result_rows=[(seed_time, "[[100.0, 5.0]]", "[[101.0, 4.0]]", 500)]
                )
            if "FROM depth_events" in sql:
                return SimpleNamespace(
                    result_rows=[
                        (
                            start + timedelta(seconds=1),
                            501,
                            500,
                            json.dumps({"U": 501, "u": 501, "pu": 500}),
                        )
                    ]
                )
            raise AssertionError(f"unexpected query: {sql}")

    client = FakeClient()
    report = asyncio.run(
        capture(
            client,
            symbols=["BTCUSDT"],
            start=start,
            end=end,
            timeframe="1m",
            limit=100,
        )
    )

    depth_call = next(call for call in client.calls if "FROM depth_events" in call[0])
    assert depth_call[1]["start"] == seed_time
    symbol = report["symbols"]["BTCUSDT"]
    assert report["complete_for_replay"] is True
    assert symbol["complete_for_replay"] is True
    assert symbol["counts"] == {
        "trade_ticks": 1,
        "depth_events": 1,
        "klines": 1,
        "book_seed": 1,
    }
    assert symbol["depth_sequence_gaps"] == []


def test_capture_accepts_contiguous_pre_window_depth_warmup():
    from capture_latency_replay import _build_symbol_capture

    start = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=1)
    report = _build_symbol_capture(
        "BTCUSDT",
        start,
        end,
        "1m",
        trade_rows=[
            (start + timedelta(seconds=1), 1001, 100.0, 0.5, "BUY", 0),
        ],
        depth_rows=[
            (
                start - timedelta(seconds=2),
                501,
                500,
                '{"U":501,"u":501,"pu":500}',
            ),
            (
                start + timedelta(seconds=1),
                502,
                501,
                '{"U":502,"u":502,"pu":501}',
            ),
        ],
        kline_rows=[
            (start, 99.0, 102.0, 98.0, 101.0, 1000.0, 100100.0, 50, 600.0, 60060.0),
        ],
        seed_rows=[
            (
                start - timedelta(seconds=5),
                "[[100.0, 5.0]]",
                "[[101.0, 4.0]]",
                500,
            ),
        ],
        limit=100,
    )

    assert report["complete_for_replay"] is True
    assert report["misaligned_sources"] == []
    assert report["depth_sequence_gaps"] == []
    assert report["counts"]["depth_events"] == 2


def test_capture_fails_closed_on_depth_sequence_gap_and_missing_sources():
    from capture_latency_replay import _build_symbol_capture

    start = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=1)
    report = _build_symbol_capture(
        "LTCUSDT",
        start,
        end,
        "1m",
        trade_rows=[],
        depth_rows=[
            (start, 502, 501, '{"u":502,"pu":501}'),
        ],
        kline_rows=[],
        seed_rows=[
            (start - timedelta(seconds=1), "[[100.0, 1.0]]", "[[101.0, 1.0]]", 500)
        ],
        limit=1,
    )

    assert report["complete_for_replay"] is False
    assert report["missing_sources"] == ["trade_ticks", "closed_websocket_klines"]
    assert report["truncated_sources"] == ["depth_events"]
    assert report["depth_sequence_gaps"] == [
        {
            "index": 0,
            "expected_previous_update_id": 500,
            "actual_previous_update_id": 501,
            "final_update_id": 502,
        }
    ]


def test_capture_rejects_kline_gaps_and_out_of_window_market_rows():
    from capture_latency_replay import _build_symbol_capture

    start = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=1)
    seed_time = start - timedelta(seconds=1)
    report = _build_symbol_capture(
        "BTCUSDT",
        start,
        end,
        "1m",
        trade_rows=[
            (start, 1001, 100.0, 0.5, "BUY", 0),
        ],
        depth_rows=[
            (
                end + timedelta(seconds=1),
                501,
                500,
                '{"U":501,"u":501,"pu":500}',
            ),
        ],
        kline_rows=[
            (start, 99.0, 102.0, 98.0, 101.0, 1000.0, 100100.0, 50, 600.0, 60060.0),
            (
                start + timedelta(minutes=2),
                101.0,
                103.0,
                100.0,
                102.0,
                900.0,
                91800.0,
                45,
                500.0,
                51000.0,
            ),
        ],
        seed_rows=[
            (seed_time, "[[100.0, 5.0]]", "[[101.0, 4.0]]", 500),
        ],
        limit=100,
    )

    assert report["complete_for_replay"] is False
    assert len(report["kline_gaps"]) == 1
    assert report["kline_gaps"][0]["actual_delta_seconds"] == 120.0
    assert report["misaligned_sources"] == [
        {
            "source": "depth_events",
            "index": 0,
            "source_time": (end + timedelta(seconds=1)).isoformat(),
        },
        {
            "source": "closed_websocket_klines",
            "index": 1,
            "source_time": (start + timedelta(minutes=2)).isoformat(),
        },
    ]


def test_monthly_kline_alignment_uses_calendar_month_boundaries():
    from capture_latency_replay import _next_kline_time

    previous = datetime(2026, 1, 31, tzinfo=timezone.utc)

    assert _next_kline_time(previous, "1M") == datetime(
        2026, 2, 28, tzinfo=timezone.utc
    )
