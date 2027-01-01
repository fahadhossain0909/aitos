from aitos.intelligence.opportunity_outcomes import DirectionalFunnelStore


def test_directional_funnel_persists_and_aggregates_gate_events(tmp_path):
    path = tmp_path / "directional-funnel.sqlite3"
    store = DirectionalFunnelStore(path)
    store.record(
        symbol="BTCUSDT",
        side="LONG",
        stage="directional_gate",
        accepted=True,
        reason="accepted",
        details={"cvd_score": 8.0},
    )
    store.record(
        symbol="BTCUSDT",
        side="SHORT",
        stage="directional_gate",
        accepted=False,
        reason="cvd_below_directional_threshold",
        details={"cvd_score": 8.0},
    )
    store.record(
        symbol="BTCUSDT",
        side="LONG",
        stage="mtf_gate",
        accepted=False,
        reason="countertrend_without_confirmed_reversal",
    )
    store.record(
        symbol="XRPUSDT",
        side="SHORT",
        stage="capital_gate",
        accepted=False,
        reason="loss_probability_above_limit",
    )
    before_close = store.snapshot()
    assert before_close["events_retained"] == 4
    assert (
        before_close["stages"]["capital_gate"]["by_symbol"]["XRPUSDT"]["rejected"] == 1
    )
    assert (
        before_close["stages"]["directional_gate"]["by_side"]["LONG"]["accepted"] == 1
    )
    assert (
        before_close["stages"]["directional_gate"]["by_side"]["SHORT"]["rejected"] == 1
    )
    store.close()

    reopened = DirectionalFunnelStore(path)
    after_reopen = reopened.snapshot()
    assert after_reopen == before_close
    assert after_reopen["stages"]["mtf_gate"]["by_side"]["LONG"]["rejected"] == 1
    reopened.close()


def test_directional_funnel_record_many_uses_bounded_recent_snapshot(tmp_path):
    store = DirectionalFunnelStore(tmp_path / "funnel-batch.sqlite3", max_events=1000)
    store.record_many(
        [
            {
                "symbol": "BTCUSDT",
                "side": "LONG",
                "stage": "direction_selection",
                "accepted": True,
                "reason": "long",
            },
            {
                "symbol": "ETHUSDT",
                "side": "SHORT",
                "stage": "direction_selection",
                "accepted": True,
                "reason": "short",
            },
            {
                "symbol": "XRPUSDT",
                "side": "LONG",
                "stage": "capital_gate",
                "accepted": False,
                "reason": "edge",
            },
        ]
    )

    snapshot = store.snapshot(summary_limit=2)

    assert snapshot["events_retained"] == 3
    assert snapshot["events_summarized"] == 2
    assert snapshot["summary_limit"] == 2
    assert snapshot["stages"]["direction_selection"]["events"] == 1
    assert snapshot["stages"]["capital_gate"]["events"] == 1
    store.close()


def test_directional_funnel_rejects_unknown_side_and_missing_stage(tmp_path):
    store = DirectionalFunnelStore(tmp_path / "funnel.sqlite3")
    try:
        import pytest

        with pytest.raises(ValueError, match="side"):
            store.record(
                symbol="BTCUSDT",
                side="BUY",
                stage="directional_gate",
                accepted=False,
            )
        with pytest.raises(ValueError, match="symbol and stage"):
            store.record(
                symbol="BTCUSDT",
                side="LONG",
                stage="",
                accepted=False,
            )
    finally:
        store.close()
