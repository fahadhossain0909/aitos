"""Fresh-install ClickHouse schema must satisfy scoped runtime verification."""

from __future__ import annotations

import re
from pathlib import Path

from scripts.migrate_scoped_clickhouse_state import _ddl

SCHEMA_PATH = Path("docker/clickhouse/init.d/01_aitos_schema.sql")


def _parse_table(sql: str, table: str) -> tuple[list[str], str]:
    match = re.search(
        rf"CREATE TABLE IF NOT EXISTS aitos\.{table} \((.*?)\)\s*ENGINE = ([A-Za-z]+)(.*?);",
        sql,
        re.DOTALL,
    )
    assert match is not None, f"missing {table} DDL"
    columns = []
    for line in match.group(1).splitlines():
        line = line.strip().rstrip(",")
        if not line:
            continue
        columns.append(line.split()[0])
    return columns, match.group(2)


def _ddl_columns(table: str, *, runtime: bool) -> list[str]:
    match = re.search(
        rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\) ENGINE = MergeTree",
        _ddl(table, runtime=runtime),
        re.DOTALL,
    )
    assert match is not None
    return [
        line.strip().split()[0] for line in match.group(1).splitlines() if line.strip()
    ]


def test_fresh_init_creates_atomic_database():
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    assert re.search(r"CREATE DATABASE IF NOT EXISTS aitos ENGINE = Atomic;", sql)


def test_fresh_init_runtime_table_matches_scoped_v2_contract():
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    columns, engine = _parse_table(sql, "trade_runtime_state")

    assert engine == "MergeTree"
    assert columns == _ddl_columns("trade_runtime_state_v2", runtime=True)
    assert (
        "ReplacingMergeTree"
        not in sql.split("CREATE TABLE IF NOT EXISTS aitos.trade_runtime_state")[
            1
        ].split(";", 1)[0]
    )
    assert re.search(
        r"ORDER BY \(account_scope, trade_id, updated_at, source_fingerprint, source_occurrence\)",
        sql,
    )


def test_fresh_init_closed_ledger_table_matches_scoped_v2_contract():
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    columns, engine = _parse_table(sql, "paper_closed_trade_ledger")

    assert engine == "MergeTree"
    assert columns == _ddl_columns("paper_closed_trade_ledger_v2", runtime=False)
    assert "symbol" not in columns
    assert "state" not in columns


def test_migration_ddl_remains_compatible_with_fresh_init_columns():
    runtime = _ddl_columns("trade_runtime_state", runtime=True)
    closed = _ddl_columns("paper_closed_trade_ledger", runtime=False)
    assert "account_scope" == runtime[0]
    assert "account_scope" == closed[0]
    assert "source_fingerprint" in runtime and "payload_sha256" in runtime
    assert "source_fingerprint" in closed and "payload_sha256" in closed
