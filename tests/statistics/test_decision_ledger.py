import pytest

from aitos.statistics.decision_ledger import DecisionOutcomeLedger


def test_decision_ledger_links_gate_entry_hold_exit_to_net_outcome(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "decisions.sqlite3")
    entity = "scan-trace-123"
    for decision_id, kind, accepted in (
        ("gate-1", "GATE", False),
        ("entry-1", "ENTRY", True),
        ("hold-1", "HOLD", False),
        ("manage-1", "MANAGE", True),
        ("exit-1", "EXIT", True),
        ("execution-failure-1", "EXECUTION_FAILURE", False),
        ("rejection-1", "REJECTION", False),
    ):
        assert ledger.record_decision(
            decision_id,
            entity_id=entity,
            symbol="BTCUSDT",
            side="LONG",
            decision_type=kind,
            accepted=accepted,
            reason=f"{kind.lower()} reason",
            payload={"trace_id": entity},
            decision_at="2026-11-07T10:00:00+00:00",
        )
    assert not ledger.record_decision(
        "entry-1",
        entity_id=entity,
        symbol="BTCUSDT",
        side="LONG",
        decision_type="ENTRY",
        accepted=True,
        reason="entry reason",
        payload={"trace_id": entity},
        decision_at="2026-11-07T10:00:00+00:00",
    )
    assert (
        ledger.resolve_entity(
            entity,
            outcome_value=0.012,
            outcome_at="2026-11-07T11:00:00+00:00",
            outcome={"net_pnl_usd": 1.2},
        )
        == 7
    )
    rows = ledger.list_decisions(entity_id=entity)
    assert len(rows) == 7
    assert all(row["outcome_value"] == pytest.approx(0.012) for row in rows)
    assert ledger.list_decisions(entity_id=entity, unresolved_only=True) == ()


def test_decision_ledger_bulk_records_are_atomic_and_idempotent(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "bulk-decisions.sqlite3")
    first = {
        "decision_id": "bulk-1",
        "entity_id": "candidate-1",
        "symbol": "BTCUSDT",
        "side": "LONG",
        "decision_type": "REJECTION",
        "accepted": False,
        "reason": "mtf veto",
        "payload": {"trace_id": "trace-1"},
        "decision_at": "2026-12-31T00:00:00+00:00",
        "candidate_id": "candidate-1",
    }
    second = {
        **first,
        "decision_id": "bulk-2",
        "entity_id": "candidate-1:MARKOUT:900",
        "payload": {"label_horizon_seconds": 900},
        "outcome_provenance": "COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT",
    }

    assert ledger.record_decisions([first, second]) == [True, True]
    assert ledger.record_decisions([first, second]) == [False, False]

    new_row = {**first, "decision_id": "must-rollback", "entity_id": "rollback"}
    conflict = {**first, "reason": "different reason"}
    with pytest.raises(ValueError):
        ledger.record_decisions([new_row, conflict])
    assert ledger.list_decisions(entity_id="rollback") == ()
    assert len(ledger.list_decisions(entity_id="candidate-1")) == 1
    assert len(ledger.list_decisions(entity_id="candidate-1:MARKOUT:900")) == 1


def test_decision_ledger_detects_conflicting_ids_and_outcomes(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "decisions.sqlite3")
    args = dict(
        entity_id="trade-1",
        symbol="ETHUSDT",
        side="SHORT",
        decision_type="REJECTION",
        accepted=False,
        reason="risk veto",
    )
    ledger.record_decision("decision-1", **args)
    with pytest.raises(ValueError):
        ledger.record_decision("decision-1", **{**args, "reason": "different"})
    ledger.resolve_entity(
        "trade-1", outcome_value=-0.01, outcome_at="2026-11-07T11:00:00Z"
    )
    with pytest.raises(ValueError):
        ledger.resolve_entity(
            "trade-1", outcome_value=0.01, outcome_at="2026-11-07T12:00:00Z"
        )


def test_decision_ledger_validates_types_and_limits(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "decisions.sqlite3")
    with pytest.raises(ValueError):
        ledger.record_decision(
            "x",
            entity_id="e",
            symbol="BTC",
            side="LONG",
            decision_type="UNKNOWN",
            accepted=False,
            reason="bad",
        )
    with pytest.raises(ValueError):
        ledger.list_decisions(limit=0)


def test_entity_outcome_states_returns_counts_without_decoding_payloads(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "entity-outcome-states.sqlite3")
    for decision_id, entity_id in (
        ("decision-a1", "entity-a"),
        ("decision-a2", "entity-a"),
        ("decision-b1", "entity-b"),
    ):
        ledger.record_decision(
            decision_id,
            entity_id=entity_id,
            symbol="BTCUSDT",
            side="LONG",
            decision_type="REJECTION",
            accepted=False,
            reason="test",
            payload={"large_payload": {"nested": [1, 2, 3]}},
        )
    ledger.resolve_entity(
        "entity-a",
        outcome_value=0.01,
        outcome_at="2026-11-08T12:00:00+00:00",
    )

    assert ledger.entity_outcome_states(("entity-a", "entity-b")) == {
        "entity-a": (2, 2),
        "entity-b": (1, 0),
    }
    assert ledger.entity_outcome_states(()) == {}
    with pytest.raises(ValueError):
        ledger.entity_outcome_states("entity-a")
    with pytest.raises(ValueError):
        ledger.entity_outcome_states(("entity-a", ""))


def test_decision_ledger_persists_candidate_and_resolution_provenance(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "candidate-decisions.sqlite3")
    candidate_id = "a" * 32
    assert ledger.record_decision(
        "candidate-entry",
        entity_id=candidate_id,
        symbol="BTCUSDT",
        side="LONG",
        decision_type="ENTRY",
        accepted=True,
        reason="paper fill",
        payload={"candidate_id": candidate_id, "trace_id": "trace-1"},
        candidate_id=candidate_id,
    )
    assert (
        ledger.resolve_entity(
            candidate_id,
            outcome_value=0.012,
            outcome_at="2026-11-08T12:00:00+00:00",
            outcome={"provenance": "EXECUTED_TRADE_NET_OUTCOME"},
            candidate_id=candidate_id,
            outcome_provenance="EXECUTED_TRADE_NET_OUTCOME",
        )
        == 1
    )
    row = ledger.list_decisions(entity_id=candidate_id)[0]
    assert row["candidate_id"] == candidate_id
    assert row["label_resolution_time"] == "2026-11-08T12:00:00+00:00"
    assert row["outcome_provenance"] == "EXECUTED_TRADE_NET_OUTCOME"


def test_decision_ledger_migrates_legacy_schema_without_data_loss(tmp_path):
    import sqlite3

    path = tmp_path / "legacy.sqlite3"
    connection = sqlite3.connect(path)
    connection.execute(
        """CREATE TABLE decision_outcomes (
            decision_id TEXT PRIMARY KEY, entity_id TEXT NOT NULL,
            symbol TEXT NOT NULL, side TEXT NOT NULL, decision_type TEXT NOT NULL,
            decision_at TEXT NOT NULL, accepted INTEGER NOT NULL, reason TEXT NOT NULL,
            payload_json TEXT NOT NULL, outcome_value REAL, outcome_at TEXT,
            outcome_json TEXT
        )"""
    )
    connection.execute(
        """INSERT INTO decision_outcomes
        (decision_id,entity_id,symbol,side,decision_type,decision_at,accepted,
         reason,payload_json) VALUES (?,?,?,?,?,?,?,?,?)""",
        (
            "legacy-1",
            "legacy-entity",
            "ETHUSDT",
            "SHORT",
            "REJECTION",
            "2026-11-01T00:00:00Z",
            0,
            "legacy reason",
            "{}",
        ),
    )
    connection.commit()
    connection.close()

    ledger = DecisionOutcomeLedger(path)
    row = ledger.list_decisions(entity_id="legacy-entity")[0]
    assert row["decision_id"] == "legacy-1"
    assert row["candidate_id"] is None
    assert row["label_resolution_time"] is None


def test_decision_ledger_snapshot_reports_resolution_and_provenance_counts(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "snapshot.sqlite3")
    for decision_id, kind in (("gate-1", "GATE"), ("reject-1", "REJECTION")):
        ledger.record_decision(
            decision_id,
            entity_id="candidate-1",
            symbol="BTCUSDT",
            side="LONG",
            decision_type=kind,
            accepted=False,
            reason="test",
            candidate_id="candidate-1",
        )
    ledger.record_decision(
        "reject-pending",
        entity_id="candidate-2:MARKOUT:900",
        symbol="ETHUSDT",
        side="SHORT",
        decision_type="REJECTION",
        accepted=False,
        reason="pending markout",
        candidate_id="candidate-2",
        outcome_provenance="COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT",
    )
    ledger.resolve_entity(
        "candidate-1",
        outcome_value=-0.002,
        outcome_at="2026-11-08T12:15:00+00:00",
        outcome={"counterfactual": True},
        candidate_id="candidate-1",
        outcome_provenance="COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT",
    )
    snapshot = ledger.snapshot()
    assert snapshot["decisions_total"] == 3
    assert snapshot["resolved_total"] == 2
    assert snapshot["unresolved_total"] == 1
    assert snapshot["by_type"]["GATE"] == {"count": 1, "resolved": 1}
    assert snapshot["by_type"]["REJECTION"] == {"count": 2, "resolved": 1}
    assert snapshot["by_provenance"] == {"COUNTERFACTUAL_REJECTED_CANDIDATE_MARKOUT": 2}


def test_executed_trade_world_intelligence_lineage_report(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "wiats-entry-attribution.sqlite3")
    entity_id = "trade-attribution-1"
    ledger.record_decision(
        "trade-attribution-1:ENTRY",
        entity_id=entity_id,
        symbol="BTCUSDT",
        side="LONG",
        decision_type="ENTRY",
        accepted=True,
        reason="entry filled",
        payload={
            "candidate_id": "candidate-1",
            "world_intelligence_shadow": {
                "event_ids": ["event-1"],
                "narrative_ids": ["narrative-1"],
                "source_ids": ["source-sec"],
            },
        },
    )
    ledger.resolve_entity(
        entity_id,
        outcome_value=0.025,
        outcome_at="2026-11-14T12:15:00+00:00",
        outcome={
            "provenance": "EXECUTED_TRADE_NET_OUTCOME",
            "net_pnl_usd": 2.5,
            "fees_paid_usd": 0.2,
            "funding_pnl_usd": 0.1,
        },
        outcome_provenance="EXECUTED_TRADE_NET_OUTCOME",
    )

    report = ledger.world_intelligence_attribution_report()
    assert report["scope"] == "executed_trade_outcomes"
    assert report["interpretation"] == "observational_not_causal"
    assert report["world_intelligence_attributed_trades"] == 1
    event = report["dimensions"]["event"]["event-1"]
    assert event["trades"] == 1
    assert event["mean_net_return_pct"] == pytest.approx(2.5)
    assert event["mean_net_pnl_usd"] == pytest.approx(2.5)
    assert event["mean_fees_paid_usd"] == pytest.approx(0.2)
    assert event["mean_funding_pnl_usd"] == pytest.approx(0.1)


def test_executed_trade_world_intelligence_report_limit_is_bounded(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "wiats-limit.sqlite3")
    with pytest.raises(ValueError, match="attribution limit"):
        ledger.world_intelligence_attribution_report(limit=0)


def test_expire_stale_gate_decisions_records_explicit_unresolved_reason(tmp_path):
    from datetime import datetime, timedelta, timezone

    ledger = DecisionOutcomeLedger(tmp_path / "gate-expiry.sqlite3")
    old = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    recent = datetime.now(timezone.utc).isoformat()
    with ledger._connect() as connection:
        connection.executemany(
            """INSERT INTO decision_outcomes
            (decision_id, entity_id, symbol, side, decision_type, decision_at,
             accepted, reason, payload_json)
            VALUES (?, ?, 'BTCUSDT', 'LONG', ?, ?, 0, 'diagnostic', '{}')""",
            [
                ("old-gate", "trace-old", "GATE", old),
                ("recent-gate", "trace-recent", "GATE", recent),
                ("old-rejection", "cand-old", "REJECTION", old),
            ],
        )

    assert ledger.expire_stale_gate_decisions(older_than_seconds=900) == 1
    assert ledger.expire_stale_gate_decisions(older_than_seconds=900) == 0
    snapshot = ledger.snapshot()
    assert snapshot["explicitly_unresolved_total"] == 1
    assert snapshot["unresolved_total"] == 2
    assert snapshot["by_unresolved_reason"] == {
        "expired_intermediate_gate_diagnostic": 1
    }


def test_expire_stale_rejection_diagnostics_records_explicit_reason(tmp_path):
    from datetime import datetime, timedelta, timezone

    ledger = DecisionOutcomeLedger(tmp_path / "rejection-expiry.sqlite3")
    old = (datetime.now(timezone.utc) - timedelta(hours=4)).isoformat()
    recent = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    with ledger._connect() as connection:
        connection.executemany(
            """INSERT INTO decision_outcomes
            (decision_id, entity_id, symbol, side, decision_type, decision_at,
             accepted, reason, payload_json)
            VALUES (?, ?, 'BTCUSDT', 'LONG', ?, ?, 0, 'diagnostic', '{}')""",
            [
                ("old-rejection", "cand-old", "REJECTION", old),
                ("recent-rejection", "cand-recent", "REJECTION", recent),
                ("old-gate", "trace-old", "GATE", old),
            ],
        )

    with pytest.raises(ValueError, match="at least 900"):
        ledger.expire_stale_rejection_diagnostics(older_than_seconds=600)
    assert ledger.expire_stale_rejection_diagnostics(older_than_seconds=3600) == 1
    assert ledger.expire_stale_rejection_diagnostics(older_than_seconds=3600) == 0
    snapshot = ledger.snapshot()
    assert snapshot["explicitly_unresolved_total"] == 1
    assert snapshot["unresolved_total"] == 2
    assert snapshot["by_unresolved_reason"] == {
        "expired_unmarked_rejection_diagnostic": 1
    }


def test_decision_ledger_uses_wal_normal_sync_and_expiry_index(tmp_path):
    ledger = DecisionOutcomeLedger(tmp_path / "decision-ledger-performance.sqlite3")

    with ledger._connect() as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert connection.execute("PRAGMA synchronous").fetchone()[0] == 1
        indexes = {
            row[1] for row in connection.execute("PRAGMA index_list(decision_outcomes)")
        }

    assert "idx_decision_unresolved_expiry" in indexes
