import pytest

from aitos.intelligence.scanner import OpportunityScanner, ScanCandidate
from aitos.models.trade import TradeSide


class _Ranker:
    def rank(self, candidates, limit):
        return candidates[:limit]


@pytest.mark.asyncio
async def test_scanner_score_and_top_n_rejections_are_funnel_attributed():
    scanner = object.__new__(OpportunityScanner)
    scanner._min_score_threshold = 60.0
    scanner._top_n = 1
    scanner._ranking_hysteresis = _Ranker()
    events = []

    async def record(**event):
        events.append(event)

    scanner._record_funnel = record
    candidates = [
        ScanCandidate(
            "BTCUSDT", TradeSide.LONG, 80.0, {}, {}, [], 100.0, 1.0, "trending"
        ),
        ScanCandidate(
            "ETHUSDT", TradeSide.SHORT, 70.0, {}, {}, [], 50.0, 1.0, "ranging"
        ),
        ScanCandidate(
            "SOLUSDT", TradeSide.LONG, 55.0, {}, {}, [], 25.0, 1.0, "unknown"
        ),
    ]

    ranked = await scanner.rank(candidates)

    assert [item.symbol for item in ranked] == ["BTCUSDT"]
    indexed = {(item["symbol"], item["stage"]): item for item in events}
    assert indexed[("SOLUSDT", "scanner_score_gate")]["accepted"] is False
    assert indexed[("ETHUSDT", "scanner_score_gate")]["accepted"] is True
    assert indexed[("ETHUSDT", "ranking_gate")]["accepted"] is False
    assert indexed[("BTCUSDT", "ranking_gate")]["accepted"] is True


@pytest.mark.asyncio
async def test_scanner_funnel_persists_active_trace_id():
    from aitos.intelligence import scanner as scanner_module

    class Store:
        def __init__(self):
            self.events = []

        def record(self, **event):
            self.events.append(event)

    instance = object.__new__(OpportunityScanner)
    instance._directional_funnel = Store()
    token = scanner_module._ACTIVE_SCAN_TRACE_ID.set("md:BTCUSDT:event-123")
    try:
        await instance._record_funnel(
            symbol="BTCUSDT",
            side="LONG",
            stage="directional_gate",
            accepted=False,
            reason="cvd_below_directional_threshold",
            details={"cvd_score": 4.0},
        )
    finally:
        scanner_module._ACTIVE_SCAN_TRACE_ID.reset(token)

    assert instance._directional_funnel.events[0]["details"] == {
        "cvd_score": 4.0,
        "trace_id": "md:BTCUSDT:event-123",
    }


def test_scan_trace_id_survives_opportunity_conversion():
    scanner = OpportunityScanner(
        event_bus=None,
        exchange=None,
        symbols=[],
    )
    candidate = ScanCandidate(
        "BTCUSDT",
        TradeSide.LONG,
        80.0,
        {},
        {},
        [],
        100.0,
        1.0,
        "trending",
        trace_id="md:BTCUSDT:event-456",
    )
    opportunity = scanner.to_opportunity(candidate)
    assert opportunity.agent_consensus["trace_id"] == "md:BTCUSDT:event-456"


@pytest.mark.asyncio
async def test_funnel_persistence_is_queued_off_scanner_decision_path():
    import asyncio
    import threading
    import time
    from collections import deque

    instance = object.__new__(OpportunityScanner)
    instance._funnel_queue = asyncio.Queue(maxsize=2)
    instance._funnel_batch_size = 8
    instance._funnel_batch_window_seconds = 0.001
    instance._funnel_enqueued = 0
    instance._funnel_persisted = 0
    instance._funnel_errors = 0
    instance._decision_attribution_errors = 0
    instance._funnel_batch_count = 0
    instance._funnel_queue_wait_ms = deque(maxlen=2048)
    instance._funnel_processing_ms = deque(maxlen=2048)
    instance._decision_attribution_wait_ms = deque(maxlen=2048)
    instance._decision_ledger_processing_ms = deque(maxlen=2048)
    instance._funnel_store_processing_ms = deque(maxlen=2048)
    instance._funnel_batch_sizes = deque(maxlen=2048)
    instance._funnel_batch_processing_ms = deque(maxlen=2048)
    persisted = threading.Event()
    ledger_events = []

    class SlowFunnel:
        def record_many(self, events):
            time.sleep(0.2)
            persisted.set()

    class Ledger:
        def record_decisions(self, decisions):
            ledger_events.extend(decisions)
            return [True for _ in decisions]

    instance._directional_funnel = SlowFunnel()
    instance._decision_outcome_ledger = Ledger()
    instance._funnel_worker_task = asyncio.create_task(
        instance._run_funnel_persistence()
    )

    started = time.perf_counter()
    await instance._record_funnel(
        symbol="BTCUSDT",
        side="LONG",
        stage="directional_gate",
        accepted=True,
        reason="accepted",
    )
    enqueue_elapsed = time.perf_counter() - started

    # The durable ledger batch completes before the caller returns; the slower
    # optional funnel projection remains in the background.
    assert enqueue_elapsed < 0.1
    assert not persisted.is_set()
    assert instance._funnel_queue.qsize() == 0
    await asyncio.wait_for(instance._funnel_queue.join(), timeout=1.0)
    assert persisted.is_set()
    assert len(ledger_events) == 1
    assert instance._funnel_persisted == 1
    assert len(instance._funnel_queue_wait_ms) == 1
    assert len(instance._funnel_processing_ms) == 1
    assert instance._funnel_batch_count == 1

    instance._funnel_worker_task.cancel()
    await asyncio.gather(instance._funnel_worker_task, return_exceptions=True)
