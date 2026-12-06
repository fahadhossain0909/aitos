from pathlib import Path


def test_clickhouse_runtime_forensics_covers_merge_disk_parts_and_slow_queries():
    source = Path("scripts/clickhouse_runtime_forensics.sh").read_text(encoding="utf-8")

    assert "system.disks" in source
    assert "system.merges" in source
    assert "system.parts" in source
    assert "toUInt64OrZero(toString(rows))" in source
    assert "system.query_log" in source
    assert "query_id" in source
    assert "Recent insert query IDs" in source
    assert "written_rows" in source
    assert "system.asynchronous_insert_log" in source
    assert "AITOS_CLICKHOUSE_CONTAINER" in source
    assert "formatReadableSize" in source
