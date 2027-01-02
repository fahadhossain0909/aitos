from __future__ import annotations

import asyncio
import threading
import time
from collections import deque
from types import SimpleNamespace

import pytest

from aitos.intelligence import scanner as scanner_module


class _Funnel:
    def record(self, **_event):
        return None


class _Ledger:
    def __init__(self):
        self.decision_ids = []

    def record_decision(self, decision_id, **_kwargs):
        self.decision_ids.append(decision_id)
        return True


@pytest.mark.asyncio
async def test_funnel_worker_batches_durable_and_secondary_sqlite_writes():
    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )

    class BatchLedger:
        def __init__(self):
            self.batches = []

        def record_decisions(self, decisions):
            self.batches.append(list(decisions))
            return [True for _ in decisions]

    class BatchFunnel:
        def __init__(self):
            self.batches = []

        def record_many(self, events):
            self.batches.append([dict(event) for event in events])

    instance._decision_outcome_ledger = BatchLedger()
    instance._directional_funnel = BatchFunnel()
    instance._funnel_queue = asyncio.Queue(maxsize=16)
    instance._funnel_batch_size = 8
    instance._funnel_batch_window_seconds = 0.01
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
    instance._funnel_worker_task = asyncio.create_task(
        instance._run_funnel_persistence()
    )

    try:
        await instance._record_funnel_many(
            [
                {
                    "symbol": f"SYM{index}USDT",
                    "side": "SHORT",
                    "stage": "kernel_gate",
                    "accepted": index % 2 == 0,
                    "reason": "batch-test",
                }
                for index in range(4)
            ]
        )
        await instance._funnel_queue.join()
    finally:
        instance._funnel_worker_task.cancel()
        await asyncio.gather(instance._funnel_worker_task, return_exceptions=True)

    assert len(instance._decision_outcome_ledger.batches) == 1
    assert len(instance._decision_outcome_ledger.batches[0]) == 4
    assert len(instance._directional_funnel.batches) == 1
    assert len(instance._directional_funnel.batches[0]) == 4
    assert instance._funnel_enqueued == 4
    assert instance._funnel_persisted == 4
    assert instance._funnel_batch_count == 1
    assert list(instance._funnel_batch_sizes) == [4]


@pytest.mark.asyncio
async def test_repeated_gate_evaluations_share_entity_but_have_unique_decision_ids():
    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )
    instance._directional_funnel = _Funnel()
    instance._decision_outcome_ledger = _Ledger()

    token = scanner_module._ACTIVE_SCAN_TRACE_ID.set("md:ETHUSDT:replayed-market-event")
    try:
        await instance._record_funnel(
            symbol="ETHUSDT",
            side="LONG",
            stage="directional_gate",
            accepted=False,
            reason="first evaluation",
        )
        await instance._record_funnel(
            symbol="ETHUSDT",
            side="LONG",
            stage="directional_gate",
            accepted=True,
            reason="second evaluation",
        )
    finally:
        scanner_module._ACTIVE_SCAN_TRACE_ID.reset(token)

    assert len(instance._decision_outcome_ledger.decision_ids) == 2
    assert len(set(instance._decision_outcome_ledger.decision_ids)) == 2
    assert all(
        decision_id.startswith(
            "md:ETHUSDT:replayed-market-event:ETHUSDT:LONG:directional_gate:"
        )
        for decision_id in instance._decision_outcome_ledger.decision_ids
    )


class _CandidateOutcomes:
    def __init__(self):
        self.markouts = []
        self.completed_queries = []

    def record_rejection(self, _candidate, _reason):
        return "rejection-1"

    def completed_markouts(self, *, horizon_seconds, after_rowid=None):
        assert horizon_seconds == 900
        self.completed_queries.append(after_rowid)
        return [
            row
            for row in self.markouts
            if after_rowid is None or int(row["cursor_id"]) > after_rowid
        ]


class _FinancialML:
    def reject_candidate(self, *_args):
        return True

    def has_candidate(self, _candidate_id):
        # A Financial-ML candidate must not suppress its independent 15m markout.
        return True


class _CandidateRotation:
    def record_rejection(self, *_args):
        return None


class _AttributionLedger:
    def __init__(self):
        self.decisions = []
        self.resolutions = []

    def record_decision(self, decision_id, **kwargs):
        self.decisions.append((decision_id, kwargs))
        return True

    def entity_outcome_states(self, entity_ids):
        states = {}
        for entity_id in entity_ids:
            decisions = [
                kwargs
                for _decision_id, kwargs in self.decisions
                if kwargs["entity_id"] == entity_id
            ]
            resolutions = [
                row for row in self.resolutions if row["entity_id"] == entity_id
            ]
            if decisions:
                states[entity_id] = (len(decisions), len(resolutions))
        return states

    def resolve_entity(self, entity_id, **kwargs):
        self.resolutions.append({"entity_id": entity_id, **kwargs})
        return 1


def test_rejected_candidate_markout_has_separate_horizon_entity():
    from types import SimpleNamespace

    from aitos.models.trade import TradeSide

    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )
    instance._financial_ml = _FinancialML()
    instance._candidate_outcomes = _CandidateOutcomes()
    instance._decision_outcome_ledger = _AttributionLedger()
    instance._candidate_rotation = _CandidateRotation()
    instance._lightweight_fingerprints = {}
    candidate = SimpleNamespace(
        candidate_id="candidate-1",
        trace_id="trace-1",
        market_snapshot_version="snapshot-1",
        symbol="BTCUSDT",
        direction=TradeSide.LONG,
        composite_score=75.0,
        regime="trending",
        world_intelligence_shadow={
            "event_ids": ["event-1"],
            "policy": "shadow_only_no_execution_or_sizing_authority",
        },
    )

    instance.record_candidate_rejection(candidate, "risk_gate")
    assert [item[0] for item in instance._decision_outcome_ledger.decisions] == [
        "rejection-1:REJECTION",
        "rejection-1:MARKOUT:900",
    ]
    assert instance._decision_outcome_ledger.decisions[0][1]["payload"][
        "world_intelligence_shadow"
    ]["event_ids"] == ["event-1"]
    assert (
        instance._decision_outcome_ledger.decisions[1][1]["entity_id"]
        == "candidate-1:MARKOUT:900"
    )

    instance._candidate_outcomes.markouts = [
        {
            "cursor_id": 1,
            "attribution_id": "candidate-1",
            "candidate_id": "candidate-1",
            "signed_return_pct": 1.25,
            "observed_at": 1901.0,
            "price": 101.25,
            "mae_pct": 0.1,
            "mfe_pct": 1.4,
            "reason": "risk_gate",
        }
    ]
    assert instance._reconcile_candidate_markouts() == 1
    assert instance._reconcile_candidate_markouts() == 0
    assert instance._candidate_outcomes.completed_queries == [None, 1]
    resolved = instance._decision_outcome_ledger.resolutions[0]
    assert resolved["entity_id"] == "candidate-1:MARKOUT:900"
    assert {
        row["entity_id"] for row in instance._decision_outcome_ledger.resolutions
    } == {"candidate-1:MARKOUT:900", "candidate-1"}
    assert resolved["outcome_provenance"] == (
        "COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT"
    )


def test_live_trade_analytics_reconciliation_is_interval_gated():
    """Per-event ingestion runs every trade; ledger reconciliation is throttled."""
    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )
    counts = {"ingest": 0, "price": 0, "update": 0, "labels": 0, "markouts": 0}
    instance._financial_ml = SimpleNamespace(
        ingest_market_event=lambda *_: counts.__setitem__(
            "ingest", counts["ingest"] + 1
        ),
        observe_price=lambda *_: counts.__setitem__("price", counts["price"] + 1),
    )
    instance._candidate_outcomes = SimpleNamespace(
        update_price=lambda *_: counts.__setitem__("update", counts["update"] + 1)
    )
    instance._reconcile_financial_ml_labels = lambda: counts.__setitem__(
        "labels", counts["labels"] + 1
    )
    instance._reconcile_candidate_markouts = lambda: counts.__setitem__(
        "markouts", counts["markouts"] + 1
    )
    work = ("BTCUSDT", object(), 100.0, time.time())
    for _ in range(10):
        instance._process_live_trade_analytics(work)

    assert counts["ingest"] == 10
    assert counts["price"] == 10
    assert counts["update"] == 10
    assert counts["labels"] == 1
    assert counts["markouts"] == 1

    instance._financial_ml_last_reconcile_at = time.monotonic() - 6.0
    instance._process_live_trade_analytics(work)
    assert counts["labels"] == 2
    assert counts["markouts"] == 2


def test_candidate_markout_reconciliation_deduplicates_ledger_lookups():
    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )
    instance._candidate_outcomes = _CandidateOutcomes()
    instance._candidate_outcomes.markouts = [
        {
            "cursor_id": 1,
            "attribution_id": "cand-1",
            "candidate_id": "cand-1",
            "signed_return_pct": 1.25,
            "observed_at": 1901.0,
            "price": 101.25,
            "mae_pct": 0.1,
            "mfe_pct": 1.4,
            "reason": "risk_gate",
            "symbol": "BTCUSDT",
        }
    ]
    lookups = []

    class Ledger:
        def entity_outcome_states(self, entity_ids):
            lookups.append(tuple(entity_ids))
            return {}

        def resolve_entity(self, entity_id, **_kwargs):
            return 1

    instance._decision_outcome_ledger = Ledger()
    assert instance._reconcile_candidate_markouts() == 1
    assert instance._reconcile_candidate_markouts() == 0
    assert instance._candidate_outcomes.completed_queries == [None, 1]
    assert lookups == [("cand-1:MARKOUT:900", "cand-1")]


def test_rejected_candidate_markout_resolves_intermediate_gate_decisions():
    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )
    instance._candidate_outcomes = SimpleNamespace(
        completed_markouts=lambda **_: [
            {
                "attribution_id": "cand-2",
                "candidate_id": "cand-2",
                "signed_return_pct": -0.75,
                "observed_at": 1901.0,
                "price": 99.25,
                "mae_pct": 1.1,
                "mfe_pct": 0.2,
                "reason": "liquidity_gate",
            }
        ]
    )

    class Ledger:
        def __init__(self):
            self.resolutions = []

        def entity_outcome_states(self, entity_ids):
            return {entity_id: (1, 0) for entity_id in entity_ids}

        def resolve_entity(self, entity_id, **kwargs):
            self.resolutions.append({"entity_id": entity_id, **kwargs})
            return 1

    instance._decision_outcome_ledger = Ledger()
    assert instance._reconcile_candidate_markouts() == 1
    resolved_ids = [
        row["entity_id"] for row in instance._decision_outcome_ledger.resolutions
    ]
    assert resolved_ids == ["cand-2:MARKOUT:900", "cand-2"]
    assert all(
        row["outcome_value"] == -0.0075
        and row["outcome_provenance"] == "COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT"
        for row in instance._decision_outcome_ledger.resolutions
    )


@pytest.mark.asyncio
async def test_expensive_health_snapshots_are_cached_and_off_event_loop():
    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )
    calls = {"count": 0, "thread_ids": set()}
    event_loop_thread = threading.get_ident()

    class Counter:
        def snapshot(self, **_kwargs):
            calls["count"] += 1
            calls["thread_ids"].add(threading.get_ident())
            return {"calls": calls["count"]}

    instance._candidate_rotation = Counter()
    instance._candidate_outcomes = Counter()
    instance._decision_outcome_ledger = Counter()
    instance._financial_ml = Counter()
    instance._directional_funnel = Counter()
    instance._ranking_hysteresis = Counter()

    first = await instance._cached_expensive_health_snapshots()
    second = await instance._cached_expensive_health_snapshots()
    assert first == second
    assert calls["count"] == 6
    assert calls["thread_ids"]
    assert event_loop_thread not in calls["thread_ids"]


def test_rejected_candidate_markout_does_not_overwrite_barrier_outcome():
    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )
    instance._candidate_outcomes = SimpleNamespace(
        completed_markouts=lambda **_: [
            {
                "attribution_id": "cand-3",
                "candidate_id": "cand-3",
                "signed_return_pct": -0.75,
                "observed_at": 1901.0,
                "price": 99.25,
                "mae_pct": 1.1,
                "mfe_pct": 0.2,
                "reason": "liquidity_gate",
            }
        ]
    )

    class Ledger:
        def __init__(self):
            self.resolutions = []

        def entity_outcome_states(self, entity_ids):
            return {
                entity_id: (
                    1,
                    1 if entity_id == "cand-3" else 0,
                )
                for entity_id in entity_ids
            }

        def resolve_entity(self, entity_id, **kwargs):
            self.resolutions.append({"entity_id": entity_id, **kwargs})
            return 1

    instance._decision_outcome_ledger = Ledger()
    assert instance._reconcile_candidate_markouts() == 1
    assert [
        row["entity_id"] for row in instance._decision_outcome_ledger.resolutions
    ] == ["cand-3:MARKOUT:900"]


@pytest.mark.asyncio
async def test_funnel_worker_runs_independent_sqlite_writes_concurrently():
    instance = scanner_module.OpportunityScanner.__new__(
        scanner_module.OpportunityScanner
    )
    barrier = threading.Barrier(2, timeout=1.0)

    class ConcurrentLedger:
        def record_decisions(self, _decisions):
            barrier.wait()
            return [True]

    class ConcurrentFunnel:
        def record_many(self, _events):
            barrier.wait()

    instance._decision_outcome_ledger = ConcurrentLedger()
    instance._directional_funnel = ConcurrentFunnel()
    instance._funnel_queue = asyncio.Queue(maxsize=4)
    instance._funnel_batch_size = 4
    instance._funnel_batch_window_seconds = 0.01
    instance._funnel_enqueued = 0
    instance._funnel_persisted = 0
    instance._funnel_errors = 0
    instance._decision_attribution_errors = 0
    instance._funnel_batch_count = 0
    instance._funnel_queue_wait_ms = deque(maxlen=16)
    instance._funnel_processing_ms = deque(maxlen=16)
    instance._decision_attribution_wait_ms = deque(maxlen=16)
    instance._decision_ledger_processing_ms = deque(maxlen=16)
    instance._funnel_store_processing_ms = deque(maxlen=16)
    instance._funnel_batch_sizes = deque(maxlen=16)
    instance._funnel_batch_processing_ms = deque(maxlen=16)
    instance._funnel_worker_task = asyncio.create_task(
        instance._run_funnel_persistence()
    )

    try:
        await instance._record_funnel(
            symbol="NEWUSDT",
            side="LONG",
            stage="mtf_gate",
            accepted=True,
            reason="parallel-write-test",
        )
        await instance._funnel_queue.join()
    finally:
        instance._funnel_worker_task.cancel()
        await asyncio.gather(instance._funnel_worker_task, return_exceptions=True)

    assert instance._funnel_persisted == 1
    assert instance._funnel_batch_count == 1
