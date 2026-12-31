import json
from types import SimpleNamespace

import pytest

from aitos.intelligence.opportunity_outcomes import CandidateOutcomeStore
from aitos.models.trade import TradeSide
from aitos.statistics.decision_ledger import DecisionOutcomeLedger


def test_rejected_candidate_15m_markout_resolves_trace_linked_decisions(tmp_path):
    candidate_store = CandidateOutcomeStore(tmp_path / "candidate-outcomes.sqlite3")
    ledger = DecisionOutcomeLedger(tmp_path / "decision-outcomes.sqlite3")
    candidate = SimpleNamespace(
        entry_price=100.0,
        direction=TradeSide.LONG,
        component_scores={"flow": 8.0},
        component_availability={"flow": True},
        regime="trending",
        rationale=["flow confirmation"],
        symbol="BTCUSDT",
        composite_score=82.0,
        trace_id="scan-abc",
    )
    rejection_id = candidate_store.record_rejection(
        candidate, "risk_gate", timestamp=1000
    )
    attribution_id = f"{candidate.trace_id}:{candidate.direction.value}"
    ledger.record_decision(
        "scan-abc:BTCUSDT:LONG:liquidity_gate",
        entity_id=attribution_id,
        symbol="BTCUSDT",
        side="LONG",
        decision_type="GATE",
        accepted=False,
        reason="liquidity_gate",
        decision_at="2026-11-07T00:00:00+00:00",
    )
    ledger.record_decision(
        f"{rejection_id}:REJECTION",
        entity_id=attribution_id,
        symbol="BTCUSDT",
        side="LONG",
        decision_type="REJECTION",
        accepted=False,
        reason="risk_gate",
        decision_at="2026-11-07T00:00:00+00:00",
    )

    candidate_store.update_price("BTCUSDT", 101.0, timestamp=1901)
    markouts = candidate_store.completed_markouts(horizon_seconds=900)
    assert len(markouts) == 1
    assert markouts[0]["attribution_id"] == attribution_id
    assert markouts[0]["signed_return_pct"] == pytest.approx(1.0)

    assert (
        ledger.resolve_entity(
            attribution_id,
            outcome_value=markouts[0]["signed_return_pct"] / 100.0,
            outcome_at="2026-11-07T00:15:01+00:00",
            outcome={"counterfactual": True, "horizon_seconds": 900},
        )
        == 2
    )
    rows = ledger.list_decisions(entity_id=attribution_id)
    assert len(rows) == 2
    assert all(row["outcome"]["counterfactual"] for row in rows)


def test_rejected_candidate_records_all_forward_markout_horizons(tmp_path):
    store = CandidateOutcomeStore(tmp_path / "candidate-outcomes.sqlite3")
    candidate = SimpleNamespace(
        entry_price=100.0,
        direction=TradeSide.SHORT,
        component_scores={"flow": -4.0},
        component_availability={"flow": True},
        regime="volatile",
        rationale=["sell pressure"],
        symbol="ETHUSDT",
        composite_score=61.0,
        trace_id="scan-xyz",
    )
    rejection_id = store.record_rejection(candidate, "entry_gate", timestamp=1000)
    store.update_price("ETHUSDT", 99.0, timestamp=1901)
    markouts = [
        row
        for horizon in store.HORIZONS_SECONDS
        for row in store.completed_markouts(horizon_seconds=horizon)
        if row["rejection_id"] == rejection_id
    ]
    markouts.sort(key=lambda row: row["horizon_seconds"])
    assert [row["horizon_seconds"] for row in markouts] == [60, 300, 900]
    assert all(row["signed_return_pct"] == pytest.approx(1.0) for row in markouts)


def test_completed_markouts_support_incremental_rowid_cursor(tmp_path):
    store = CandidateOutcomeStore(tmp_path / "candidate-outcomes.sqlite3")

    def candidate(symbol, trace_id):
        return SimpleNamespace(
            entry_price=100.0,
            direction=TradeSide.LONG,
            component_scores={"flow": 8.0},
            component_availability={"flow": True},
            regime="trending",
            rationale=["flow confirmation"],
            symbol=symbol,
            composite_score=80.0,
            trace_id=trace_id,
        )

    store.record_rejection(candidate("BTCUSDT", "first"), "risk_gate", timestamp=1000)
    store.update_price("BTCUSDT", 101.0, timestamp=1901)
    store.record_rejection(candidate("ETHUSDT", "second"), "risk_gate", timestamp=2000)
    store.update_price("ETHUSDT", 101.0, timestamp=2901)

    first = store.completed_markouts(horizon_seconds=900, after_rowid=0, limit=1)
    assert len(first) == 1
    assert first[0]["cursor_id"] > 0
    second = store.completed_markouts(
        horizon_seconds=900, after_rowid=first[0]["cursor_id"]
    )
    assert len(second) == 1
    assert second[0]["cursor_id"] > first[0]["cursor_id"]
    assert second[0]["rejection_id"] != first[0]["rejection_id"]
    assert (
        store.completed_markouts(
            horizon_seconds=900, after_rowid=second[0]["cursor_id"]
        )
        == ()
    )


def test_health_snapshot_defers_full_world_intelligence_attribution(
    tmp_path, monkeypatch
):
    store = CandidateOutcomeStore(tmp_path / "candidate-outcomes.sqlite3")

    def fail_if_called(**_kwargs):
        raise AssertionError("health snapshot must not decode full markout history")

    monkeypatch.setattr(store, "world_intelligence_attribution_report", fail_if_called)
    snapshot = store.snapshot(include_world_intelligence_attribution=False)
    assert snapshot["world_intelligence_attribution"]["status"] == (
        "deferred_from_health_snapshot"
    )
    assert snapshot["world_intelligence_attribution"]["interpretation"] == (
        "observational_not_causal"
    )


def test_world_intelligence_lineage_is_reported_with_counterfactual_markouts(tmp_path):
    store = CandidateOutcomeStore(tmp_path / "candidate-outcomes.sqlite3")
    candidate = SimpleNamespace(
        entry_price=100.0,
        direction=TradeSide.LONG,
        component_scores={"flow": 8.0},
        component_availability={"flow": True},
        regime="news_driven",
        rationale=["verified event context"],
        symbol="BTCUSDT",
        composite_score=80.0,
        trace_id="scan-wiats",
        candidate_id="candidate-wiats",
        world_intelligence_shadow={
            "event_ids": ["event-a", "event-b"],
            "narrative_ids": ["narrative-a"],
            "source_ids": ["source-sec", "source-rss"],
        },
    )
    store.record_rejection(candidate, "risk_gate", timestamp=1000)
    store.update_price("BTCUSDT", 101.0, timestamp=1901)

    report = store.world_intelligence_attribution_report(horizon_seconds=900)
    assert report["scope"] == "rejected_candidate_counterfactuals"
    assert report["interpretation"] == "observational_not_causal"
    assert report["world_intelligence_attributed_samples"] == 1
    assert report["dimensions"]["event"]["event-a"]["samples"] == 1
    assert report["dimensions"]["narrative"]["narrative-a"][
        "mean_signed_return_pct"
    ] == pytest.approx(1.0)
    assert report["dimensions"]["source"]["source-sec"][
        "missed_opportunity_rate"
    ] == pytest.approx(1.0)


def test_rejection_persists_kernel_gate_diagnostics(tmp_path):
    store = CandidateOutcomeStore(tmp_path / "candidate-outcomes.sqlite3")
    candidate = SimpleNamespace(
        entry_price=100.0,
        direction=TradeSide.SHORT,
        component_scores={"order_flow_bias": 8.5},
        component_availability={"order_flow_bias": True},
        regime="trending",
        rationale=["short flow confirmation"],
        symbol="ETHUSDT",
        composite_score=58.0,
        trace_id="short-kernel-gate",
        candidate_id="short-kernel-candidate",
    )
    diagnostics = {
        "candidate_direction": "short",
        "kernel_direction": "short",
        "direction_matches": True,
        "kernel_confidence": 0.57,
        "kernel_min_confidence": 0.60,
        "confidence_passes": False,
    }

    rejection_id = store.record_rejection(
        candidate,
        "kernel_rejection",
        timestamp=1_000,
        diagnostics=diagnostics,
    )
    row = store._conn.execute(
        "SELECT features_json FROM candidate_rejections WHERE rejection_id = ?",
        (rejection_id,),
    ).fetchone()

    assert row is not None
    assert json.loads(row[0])["gate_diagnostics"] == diagnostics
