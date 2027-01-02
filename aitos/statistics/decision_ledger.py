"""Durable decision-to-outcome attribution for entries, gates, HOLD and exits."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


class DecisionOutcomeLedger:
    """Append-only decision journal with idempotent outcome reconciliation."""

    DECISION_TYPES = {
        "GATE",
        "ENTRY",
        "REJECTION",
        "HOLD",
        "MANAGE",
        "EXIT",
        "EXECUTION_FAILURE",
    }

    def __init__(self, database_path: str | Path, *, busy_timeout_ms: int = 10000):
        self.database_path = str(database_path)
        self.busy_timeout_ms = int(busy_timeout_ms)
        if self.busy_timeout_ms < 0:
            raise ValueError("busy_timeout_ms must be non-negative")
        Path(self.database_path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS decision_outcomes (
                    decision_id TEXT PRIMARY KEY,
                    entity_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    decision_type TEXT NOT NULL,
                    decision_at TEXT NOT NULL,
                    accepted INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    outcome_value REAL,
                    outcome_at TEXT,
                    outcome_json TEXT,
                    candidate_id TEXT,
                    label_resolution_time TEXT,
                    outcome_provenance TEXT,
                    unresolved_reason TEXT
                )
                """
            )
            columns = {
                row["name"]
                for row in connection.execute("PRAGMA table_info(decision_outcomes)")
            }
            for name in (
                "candidate_id",
                "label_resolution_time",
                "outcome_provenance",
                "unresolved_reason",
            ):
                if name not in columns:
                    connection.execute(
                        f"ALTER TABLE decision_outcomes ADD COLUMN {name} TEXT"
                    )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_decision_candidate "
                "ON decision_outcomes(candidate_id, decision_at)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_decision_entity "
                "ON decision_outcomes(entity_id, decision_at)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_decision_cohort "
                "ON decision_outcomes(symbol, side, decision_type, decision_at)"
            )
            # Expiry workers filter by decision type/time and unresolved state;
            # a partial index avoids repeatedly scanning the full attribution
            # history while the scanner is persisting new gate events.
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_decision_unresolved_expiry "
                "ON decision_outcomes(decision_type, decision_at) "
                "WHERE outcome_value IS NULL AND unresolved_reason IS NULL"
            )

    # WAL mode is persisted in the SQLite file header; re-issuing
    # PRAGMA journal_mode=WAL on every short-lived connection takes a write
    # lock and showed up as ~15% of worker CPU in a 20s py-spy profile.
    _WAL_INITIALIZED: set[str] = set()

    def _connect(self):
        connection = sqlite3.connect(
            self.database_path, timeout=self.busy_timeout_ms / 1000
        )
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms}")
        if self.database_path not in self._WAL_INITIALIZED:
            connection.execute("PRAGMA journal_mode=WAL")
            self._WAL_INITIALIZED.add(self.database_path)
        # This is a research/decision-attribution journal, not the financial
        # system of record. PostgreSQL OMS remains authoritative for trades.
        # WAL + NORMAL retains atomic consistency while avoiding a full fsync
        # for every small scanner-gate batch.
        connection.execute("PRAGMA synchronous=NORMAL")
        connection.execute("PRAGMA cache_size=-8192")
        connection.execute("PRAGMA temp_store=MEMORY")
        return connection

    def record_decisions(self, decisions: list[Mapping[str, Any]]) -> list[bool]:
        """Atomically append a group of idempotent decisions in one SQLite transaction."""
        prepared: list[tuple[str, tuple[Any, ...]]] = []
        for decision in decisions:
            decision_id = decision.get("decision_id")
            entity_id = decision.get("entity_id")
            symbol = decision.get("symbol")
            side = decision.get("side")
            decision_type = decision.get("decision_type")
            if not all(
                isinstance(value, str) and value.strip()
                for value in (decision_id, entity_id, symbol, side, decision_type)
            ):
                raise ValueError("decision identity fields are required")
            kind = decision_type.upper()
            if kind not in self.DECISION_TYPES:
                raise ValueError(f"unsupported decision_type: {decision_type}")
            payload = decision.get("payload")
            if payload is not None and not isinstance(payload, Mapping):
                raise ValueError("decision payload must be a mapping")
            timestamp = (
                decision.get("decision_at") or datetime.now(timezone.utc).isoformat()
            )
            body = json.dumps(dict(payload or {}), sort_keys=True, allow_nan=False)
            values = (
                entity_id,
                symbol.upper(),
                side.upper(),
                kind,
                str(timestamp),
                int(bool(decision.get("accepted"))),
                str(decision.get("reason", "")),
                body,
                decision.get("candidate_id"),
                decision.get("outcome_provenance"),
            )
            prepared.append((decision_id, values))

        if not prepared:
            return []

        results: list[bool] = []
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                for decision_id, values in prepared:
                    row = connection.execute(
                        """SELECT entity_id,symbol,side,decision_type,decision_at,accepted,
                        reason,payload_json,candidate_id,outcome_provenance
                        FROM decision_outcomes WHERE decision_id=?""",
                        (decision_id,),
                    ).fetchone()
                    if row is not None:
                        if tuple(row) != values:
                            raise ValueError(
                                "decision_id already exists with different decision data"
                            )
                        results.append(False)
                        continue
                    connection.execute(
                        """INSERT INTO decision_outcomes
                        (decision_id,entity_id,symbol,side,decision_type,decision_at,accepted,
                         reason,payload_json,candidate_id,outcome_provenance)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                        (decision_id, *values),
                    )
                    results.append(True)
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
        return results

    def record_decision(
        self,
        decision_id: str,
        *,
        entity_id: str,
        symbol: str,
        side: str,
        decision_type: str,
        accepted: bool,
        reason: str,
        payload: Mapping[str, Any] | None = None,
        decision_at: str | None = None,
        candidate_id: str | None = None,
        outcome_provenance: str | None = None,
    ) -> bool:
        """Append one decision using the same atomic/idempotent bulk writer."""
        return self.record_decisions(
            [
                {
                    "decision_id": decision_id,
                    "entity_id": entity_id,
                    "symbol": symbol,
                    "side": side,
                    "decision_type": decision_type,
                    "accepted": accepted,
                    "reason": reason,
                    "payload": payload,
                    "decision_at": decision_at,
                    "candidate_id": candidate_id,
                    "outcome_provenance": outcome_provenance,
                }
            ]
        )[0]

    def resolve_entity(
        self,
        entity_id: str,
        *,
        outcome_value: float,
        outcome_at: str,
        outcome: Mapping[str, Any] | None = None,
        candidate_id: str | None = None,
        outcome_provenance: str | None = None,
    ) -> int:
        import math

        value = float(outcome_value)
        if not math.isfinite(value):
            raise ValueError("outcome_value must be finite")
        outcome_payload = dict(outcome or {})
        provenance = outcome_provenance or str(
            outcome_payload.get("provenance")
            or (
                "COUNTERFACTUAL_REPLAY"
                if outcome_payload.get("counterfactual")
                else "EXECUTED_TRADE"
            )
        )
        body = json.dumps(outcome_payload, sort_keys=True, allow_nan=False)
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                """SELECT decision_id,outcome_value,outcome_at,outcome_json,
                candidate_id,label_resolution_time,outcome_provenance
                FROM decision_outcomes WHERE entity_id=?""",
                (entity_id,),
            ).fetchall()
            updated = 0
            for row in rows:
                if row["outcome_value"] is not None:
                    if (
                        row["outcome_value"],
                        row["outcome_at"],
                        row["outcome_json"],
                        row["candidate_id"],
                        row["label_resolution_time"],
                        row["outcome_provenance"],
                    ) != (
                        value,
                        outcome_at,
                        body,
                        candidate_id or row["candidate_id"],
                        outcome_at,
                        provenance,
                    ):
                        connection.execute("ROLLBACK")
                        raise ValueError(
                            "decision outcome already resolved differently"
                        )
                    continue
                connection.execute(
                    """UPDATE decision_outcomes SET outcome_value=?,outcome_at=?,
                    outcome_json=?,candidate_id=COALESCE(?,candidate_id),
                    label_resolution_time=?,outcome_provenance=?
                    WHERE decision_id=? AND outcome_value IS NULL""",
                    (
                        value,
                        outcome_at,
                        body,
                        candidate_id,
                        outcome_at,
                        provenance,
                        row["decision_id"],
                    ),
                )
                updated += 1
            connection.execute("COMMIT")
            return updated

    def entity_outcome_states(
        self, entity_ids: tuple[str, ...] | list[str]
    ) -> dict[str, tuple[int, int]]:
        """Return per-entity decision and resolved counts without decoding payloads.

        Markout reconciliation only needs to know whether an entity exists and
        whether any of its decisions already have an outcome. Reading complete
        decision rows repeatedly parsed payload_json and needlessly contended
        with the live decision writer. This bounded aggregate uses the existing
        entity_id index and leaves the full list_decisions API unchanged.
        """
        if isinstance(entity_ids, str):
            raise ValueError("entity_ids must be a collection of non-empty strings")
        normalized = tuple(dict.fromkeys(entity_ids))
        if any(not isinstance(item, str) or not item.strip() for item in normalized):
            raise ValueError("entity_ids must contain non-empty strings")
        if not normalized:
            return {}
        states: dict[str, tuple[int, int]] = {}
        with self._connect() as connection:
            for entity_id in normalized:
                row = connection.execute(
                    """
                    SELECT COUNT(*) AS total_count,
                           SUM(
                               CASE WHEN outcome_value IS NOT NULL THEN 1 ELSE 0 END
                           ) AS resolved_count
                    FROM decision_outcomes
                    WHERE entity_id=?
                    """,
                    (entity_id,),
                ).fetchone()
                total_count = int(row["total_count"])
                if total_count:
                    states[entity_id] = (
                        total_count,
                        int(row["resolved_count"] or 0),
                    )
        return states

    def list_decisions(
        self,
        *,
        entity_id: str | None = None,
        symbol: str | None = None,
        decision_type: str | None = None,
        unresolved_only: bool = False,
        limit: int = 1000,
    ) -> tuple[dict[str, Any], ...]:
        if limit <= 0:
            raise ValueError("limit must be positive")
        normalized_symbol = symbol.upper() if symbol is not None else None
        normalized_type = decision_type.upper() if decision_type is not None else None
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT * FROM decision_outcomes
                WHERE (? IS NULL OR entity_id = ?)
                  AND (? IS NULL OR symbol = ?)
                  AND (? IS NULL OR decision_type = ?)
                  AND (? = 0 OR outcome_value IS NULL)
                ORDER BY decision_at ASC
                LIMIT ?
                """,
                (
                    entity_id,
                    entity_id,
                    normalized_symbol,
                    normalized_symbol,
                    normalized_type,
                    normalized_type,
                    int(unresolved_only),
                    limit,
                ),
            ).fetchall()
        return tuple(
            {
                **dict(row),
                "accepted": bool(row["accepted"]),
                "payload": json.loads(row["payload_json"]),
                "outcome": (
                    None
                    if row["outcome_json"] is None
                    else json.loads(row["outcome_json"])
                ),
            }
            for row in rows
        )

    def world_intelligence_attribution_report(
        self, *, limit: int = 5000
    ) -> dict[str, Any]:
        """Aggregate executed trade outcomes by WIATS event/narrative/source lineage.

        The result is observational attribution, not causal proof or a strategy input.
        """
        if not 1 <= limit <= 20000:
            raise ValueError("attribution limit must be between 1 and 20000")
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT payload_json, outcome_value, outcome_json
                FROM decision_outcomes
                WHERE decision_type = 'ENTRY'
                  AND accepted = 1
                  AND outcome_value IS NOT NULL
                  AND outcome_provenance = 'EXECUTED_TRADE_NET_OUTCOME'
                ORDER BY outcome_at ASC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()

        dimensions = {"event": {}, "narrative": {}, "source": {}}
        attributed_trades = 0
        for row in rows:
            try:
                payload = json.loads(row["payload_json"])
                outcome = json.loads(row["outcome_json"] or "{}")
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            shadow = payload.get("world_intelligence_shadow") or {}
            references = {
                "event": shadow.get("event_ids") or [],
                "narrative": shadow.get("narrative_ids") or [],
                "source": shadow.get("source_ids") or [],
            }
            if any(references.values()):
                attributed_trades += 1
            return_pct = float(row["outcome_value"]) * 100.0
            net_pnl = float(outcome.get("net_pnl_usd") or 0.0)
            fees = float(outcome.get("fees_paid_usd") or 0.0)
            funding = float(outcome.get("funding_pnl_usd") or 0.0)
            for dimension, identifiers in references.items():
                for identifier in set(str(value) for value in identifiers if value):
                    bucket = dimensions[dimension].setdefault(
                        identifier,
                        {
                            "trades": 0,
                            "return_sum_pct": 0.0,
                            "net_pnl_sum_usd": 0.0,
                            "fees_sum_usd": 0.0,
                            "funding_sum_usd": 0.0,
                            "wins": 0,
                        },
                    )
                    bucket["trades"] += 1
                    bucket["return_sum_pct"] += return_pct
                    bucket["net_pnl_sum_usd"] += net_pnl
                    bucket["fees_sum_usd"] += fees
                    bucket["funding_sum_usd"] += funding
                    bucket["wins"] += int(return_pct > 0.0)

        summaries = {}
        for dimension, buckets in dimensions.items():
            summaries[dimension] = {}
            for identifier, bucket in buckets.items():
                trades = bucket["trades"]
                summaries[dimension][identifier] = {
                    "trades": trades,
                    "mean_net_return_pct": round(bucket["return_sum_pct"] / trades, 6),
                    "win_rate": round(bucket["wins"] / trades, 4),
                    "mean_net_pnl_usd": round(bucket["net_pnl_sum_usd"] / trades, 6),
                    "mean_fees_paid_usd": round(bucket["fees_sum_usd"] / trades, 6),
                    "mean_funding_pnl_usd": round(
                        bucket["funding_sum_usd"] / trades, 6
                    ),
                }
        return {
            "scope": "executed_trade_outcomes",
            "interpretation": "observational_not_causal",
            "entry_decisions_scanned": len(rows),
            "world_intelligence_attributed_trades": attributed_trades,
            "dimensions": summaries,
        }

    def expire_stale_gate_decisions(
        self,
        *,
        older_than_seconds: int = 900,
        reason: str = "expired_intermediate_gate_diagnostic",
    ) -> int:
        """Explicitly expire stale intermediate GATE diagnostics.

        Funnel stage events are diagnostics, not terminal decisions awaiting
        an outcome. Mark them expired with a recorded reason after the
        counterfactual horizon instead of leaving them permanently unresolved.
        Never touches rows with an outcome or an existing unresolved reason.
        """
        if older_than_seconds < 60:
            raise ValueError("older_than_seconds must be at least 60")
        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=older_than_seconds)
        ).isoformat()
        with self._connect() as connection:
            cursor = connection.execute(
                """UPDATE decision_outcomes
                SET unresolved_reason = ?
                WHERE decision_type = 'GATE'
                  AND outcome_value IS NULL
                  AND unresolved_reason IS NULL
                  AND decision_at < ?""",
                (reason, cutoff),
            )
            return int(cursor.rowcount or 0)

    def expire_stale_rejection_diagnostics(
        self,
        *,
        older_than_seconds: int = 3600,
        reason: str = "expired_unmarked_rejection_diagnostic",
    ) -> int:
        """Explicitly expire terminal rejections that never produced a markout.

        Rejected candidates are evaluated through the 900-second counterfactual
        markout pipeline. Once the horizon plus grace period has elapsed with
        no markout and no outcome, the decision will never be resolved by a
        late label; record why instead of leaving it indefinitely pending.
        Never touches rows with an outcome or an existing unresolved reason.
        """
        if older_than_seconds < 900:
            raise ValueError("older_than_seconds must be at least 900")
        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=older_than_seconds)
        ).isoformat()
        with self._connect() as connection:
            cursor = connection.execute(
                """UPDATE decision_outcomes
                SET unresolved_reason = ?
                WHERE decision_type = 'REJECTION'
                  AND outcome_value IS NULL
                  AND unresolved_reason IS NULL
                  AND decision_at < ?""",
                (reason, cutoff),
            )
            return int(cursor.rowcount or 0)

    def snapshot(self) -> dict[str, Any]:
        """Return bounded aggregate counts for runtime health and canary evidence."""
        with self._connect() as connection:
            totals = connection.execute(
                """
                SELECT COUNT(*) AS decisions_total,
                       SUM(CASE WHEN outcome_value IS NOT NULL THEN 1 ELSE 0 END)
                           AS resolved_total,
                       SUM(CASE WHEN outcome_value IS NULL
                                 AND unresolved_reason IS NOT NULL
                                THEN 1 ELSE 0 END)
                           AS explicitly_unresolved_total
                FROM decision_outcomes
                """
            ).fetchone()
            by_type = connection.execute(
                """
                SELECT decision_type, COUNT(*) AS count,
                       SUM(CASE WHEN outcome_value IS NOT NULL THEN 1 ELSE 0 END)
                           AS resolved
                FROM decision_outcomes
                GROUP BY decision_type ORDER BY decision_type
                """
            ).fetchall()
            by_provenance = connection.execute(
                """
                SELECT outcome_provenance, COUNT(*) AS count
                FROM decision_outcomes
                WHERE outcome_provenance IS NOT NULL
                  AND outcome_value IS NOT NULL
                GROUP BY outcome_provenance ORDER BY outcome_provenance
                """
            ).fetchall()
            by_unresolved_reason = connection.execute(
                """
                SELECT unresolved_reason, COUNT(*) AS count
                FROM decision_outcomes
                WHERE outcome_value IS NULL AND unresolved_reason IS NOT NULL
                GROUP BY unresolved_reason ORDER BY unresolved_reason
                """
            ).fetchall()
        decisions_total = int(totals["decisions_total"] or 0)
        resolved_total = int(totals["resolved_total"] or 0)
        explicitly_unresolved_total = int(totals["explicitly_unresolved_total"] or 0)
        return {
            "decisions_total": decisions_total,
            "resolved_total": resolved_total,
            "explicitly_unresolved_total": explicitly_unresolved_total,
            "unresolved_total": (
                decisions_total - resolved_total - explicitly_unresolved_total
            ),
            "by_type": {
                str(row["decision_type"]): {
                    "count": int(row["count"]),
                    "resolved": int(row["resolved"] or 0),
                }
                for row in by_type
            },
            "by_provenance": {
                str(row["outcome_provenance"]): int(row["count"])
                for row in by_provenance
            },
            "by_unresolved_reason": {
                str(row["unresolved_reason"]): int(row["count"])
                for row in by_unresolved_reason
            },
            "world_intelligence_attribution": (
                self.world_intelligence_attribution_report()
            ),
        }
