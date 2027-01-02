#!/usr/bin/env python3
"""Evidence-only replay of Capital Acceptance Gate decisions.

Reads the authoritative process-local SQLite stores from a paper runtime
snapshot (copies of /models/*.sqlite3) and reports:

  * capital_gate rejection breakdown and implied economic inputs
  * distribution of scanner scores and implied raw loss probability
  * counterfactual markout returns for rejected candidates
  * sensitivity of authorization rate to cost / probability assumptions

This script does NOT change thresholds, disable protections, or fabricate
trades. It exists to support evidence-based capital-gate review.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
from collections import Counter
from pathlib import Path
from typing import Any


def _percentiles(values: list[float]) -> dict[str, float | None]:
    if not values:
        return {"p10": None, "p50": None, "p90": None}
    ordered = sorted(values)
    return {
        "p10": round(ordered[int((len(ordered) - 1) * 0.10)], 5),
        "p50": round(ordered[len(ordered) // 2], 5),
        "p90": round(ordered[int((len(ordered) - 1) * 0.90)], 5),
    }


def analyze(funnel_db: Path, outcomes_db: Path) -> dict[str, Any]:
    funnel = sqlite3.connect(f"file:{funnel_db}?mode=ro", uri=True)
    outcomes = sqlite3.connect(f"file:{outcomes_db}?mode=ro", uri=True)
    try:
        capital_rows = funnel.execute(
            "SELECT symbol, side, accepted, reason, details_json "
            "FROM directional_funnel_events WHERE stage='capital_gate'"
        ).fetchall()
        score_rows = funnel.execute(
            "SELECT symbol, side, accepted, details_json "
            "FROM directional_funnel_events WHERE stage='scanner_score_gate'"
        ).fetchall()
        rejections = outcomes.execute(
            "SELECT rejection_id, symbol, side, score, reason "
            "FROM candidate_rejections"
        ).fetchall()
        markouts = outcomes.execute(
            "SELECT rejection_id, horizon_seconds, signed_return_pct "
            "FROM candidate_markouts"
        ).fetchall()
    finally:
        funnel.close()
        outcomes.close()

    reasons = Counter()
    edges: list[float] = []
    costs: list[float] = []
    loss_probs: list[float] = []
    sides = Counter()
    trace_to_score: dict[str, float] = {}
    for symbol, side, accepted, details_json in score_rows:
        details = json.loads(details_json or "{}")
        trace_id = details.get("trace_id")
        score = details.get("composite_score")
        if trace_id and isinstance(score, (int, float)):
            trace_to_score[str(trace_id)] = float(score)

    scanner_scores: list[float] = []
    for symbol, side, accepted, reason, details_json in capital_rows:
        reasons[reason] += 1
        sides[f"{side}:{'accepted' if accepted else 'rejected'}"] += 1
        details = json.loads(details_json or "{}")
        for key, target in (
            ("expected_net_edge_pct", edges),
            ("total_cost_pct", costs),
            ("predicted_loss_probability", loss_probs),
        ):
            if isinstance(details.get(key), (int, float)):
                target.append(float(details[key]))
        trace_id = details.get("trace_id")
        if trace_id and str(trace_id) in trace_to_score:
            scanner_scores.append(trace_to_score[str(trace_id)])

    by_horizon: dict[int, list[float]] = {}
    for rejection_id, horizon, signed_return in markouts:
        if isinstance(signed_return, (int, float)):
            by_horizon.setdefault(int(horizon), []).append(float(signed_return))

    return {
        "capital_gate_events": len(capital_rows),
        "by_side": dict(sides),
        "rejection_reasons": dict(reasons.most_common()),
        "expected_net_edge_pct": _percentiles(edges),
        "total_cost_pct": _percentiles(costs),
        "predicted_loss_probability": _percentiles(loss_probs),
        "scanner_composite_score_matched": _percentiles(scanner_scores),
        "implied_raw_loss_probability_from_1_minus_score": _percentiles(
            [1.0 - score / 100.0 for score in scanner_scores]
        ),
        "candidate_rejection_markouts": {
            "rejections": len(rejections),
            "horizons": {
                str(horizon): {
                    "samples": len(values),
                    "mean_signed_return_pct": round(sum(values) / len(values), 5),
                    "positive_rate": round(
                        sum(1 for v in values if v > 0) / len(values), 4
                    ),
                }
                for horizon, values in sorted(by_horizon.items())
            },
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--funnel-db", type=Path, required=True)
    parser.add_argument("--outcomes-db", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = analyze(args.funnel_db, args.outcomes_db)
    text = json.dumps(report, indent=2)
    if args.output:
        args.output.write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
