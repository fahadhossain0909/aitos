from datetime import datetime, timezone

import pytest

from aitos.exchange.orderbook import (
    DepthUpdate,
    LocalOrderBook,
    OrderBookSequenceError,
)
from aitos.models.market import OrderBookSnapshot


def _snapshot(update_id: int = 100) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        symbol="BTCUSDT",
        bids=((100.0, 1.0),),
        asks=((101.0, 1.0),),
        last_update_id=update_id,
        timestamp=datetime.now(timezone.utc),
    )


def _update(first: int, final: int, previous: int = 0) -> DepthUpdate:
    return DepthUpdate(
        first_update_id=first,
        final_update_id=final,
        previous_update_id=previous,
        bids=((100.0, 2.0),),
        asks=(),
        event_time_ms=int(datetime.now(timezone.utc).timestamp() * 1000),
    )


def test_bootstrap_discards_diffs_already_covered_by_rest_snapshot():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(_snapshot(100))

    result = book.apply(_update(95, 100))

    assert result is None
    assert book.last_update_id == 100
    assert book.forensics_snapshot()["stale_updates"] == 1
    # Covered websocket diffs must not complete the bootstrap bridge.
    assert book.forensics_snapshot()["awaiting_first_update"] is True


def test_bootstrap_accepts_first_diff_that_bridges_rest_snapshot():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(_snapshot(100))

    assert book.apply(_update(95, 100)) is None
    # Bridging update: first_update_id=101 > last_update_id=100, previous_update_id=100 matches
    result = book.apply(_update(101, 102, previous=100))

    assert result is not None
    assert result.last_update_id == 102
    assert result.bids == ((100.0, 2.0),)
    assert book.forensics_snapshot()["awaiting_first_update"] is False


def test_bootstrap_rejects_first_new_diff_that_does_not_bridge_snapshot():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(_snapshot(100))

    assert book.apply(_update(95, 100)) is None
    with pytest.raises(OrderBookSequenceError, match="does not bridge snapshot"):
        book.apply(_update(105, 106, previous=104))

    diagnostics = book.forensics_snapshot()
    assert diagnostics["sequence_errors"] == 1
    assert diagnostics["awaiting_first_update"] is True


def test_bootstrap_accepts_pu_bridge_when_first_update_id_jumps():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(_snapshot(514796861774))

    # Observed Binance USD-M futures diff after a REST seed: update IDs jump
    # because IDs are allocated beyond depth changes, but `pu` equals the
    # snapshot's last update id so the chain is contiguous.
    result = book.apply(_update(514796868279, 514796869175, previous=514796861774))

    assert result is not None
    assert result.last_update_id == 514796869175
    assert result.bids == ((100.0, 2.0),)
    assert book.forensics_snapshot()["awaiting_first_update"] is False
    assert book.forensics_snapshot()["sequence_errors"] == 0


def test_bootstrap_rejects_mismatched_pu_even_when_range_overlaps_snapshot():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(_snapshot(100))

    # A non-zero pu that disagrees with the snapshot is authoritative and
    # must not be masked by a U/u range that happens to include 101.
    with pytest.raises(OrderBookSequenceError, match="does not bridge snapshot"):
        book.apply(_update(101, 102, previous=99))
    assert book.forensics_snapshot()["sequence_gap_count"] == 1


def test_bootstrap_accepts_diff_straddling_rest_snapshot_last_update_id():
    book = LocalOrderBook("FXSUSDT", max_levels=20)
    book.seed(_snapshot(517006315859))

    # Observed Binance futures REST/WS race: snapshot lastUpdateId falls
    # inside the first buffered diff's [U, u] range while pu precedes S.
    result = book.apply(_update(517006315271, 517006316407, previous=517006315162))

    assert result is not None
    assert result.last_update_id == 517006316407
    assert result.bids == ((100.0, 2.0),)
    diagnostics = book.forensics_snapshot()
    assert diagnostics["awaiting_first_update"] is False
    assert diagnostics["sequence_errors"] == 0


def test_orderbook_recovery_metrics_record_snapshot_to_first_bridge():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(_snapshot(100))

    pending = book.forensics_snapshot()
    assert pending["recovery_count"] == 1
    assert pending["recovery_in_progress"] is True
    assert pending["recovery_success_count"] == 0

    assert book.apply(_update(101, 102, previous=100)) is not None

    recovered = book.forensics_snapshot()
    assert recovered["recovery_in_progress"] is False
    assert recovered["recovery_success_count"] == 1
    assert recovered["last_recovery_duration_ms"] >= 0
    assert recovered["sequence_gap_rate"] == 0.0


def test_orderbook_recovery_metrics_count_sequence_gap():
    book = LocalOrderBook("BTCUSDT", max_levels=20)
    book.seed(_snapshot(100))

    with pytest.raises(OrderBookSequenceError, match="does not bridge snapshot"):
        book.apply(_update(105, 106, previous=104))

    diagnostics = book.forensics_snapshot()
    assert diagnostics["sequence_gap_count"] == 1
    assert diagnostics["recovery_failure_count"] == 1
    assert diagnostics["sequence_gap_rate"] == 1.0
