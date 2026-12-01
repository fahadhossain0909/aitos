#!/usr/bin/env bash
set -euo pipefail

CONTAINER="${AITOS_CLICKHOUSE_CONTAINER:-aitos-clickhouse}"
WINDOW_MINUTES="${AITOS_DIAGNOSTIC_LOG_MINUTES:-30}"
CLIENT=(docker exec "$CONTAINER" clickhouse-client --format=PrettyCompactMonoBlock)

if ! docker inspect "$CONTAINER" >/dev/null 2>&1; then
  echo "BLOCKER: ClickHouse container unavailable: $CONTAINER"
  exit 1
fi

query() {
  local label="$1" sql="$2"
  echo "--- $label ---"
  "${CLIENT[@]}" --query "$sql" 2>&1 || {
    echo "WARNING: query unavailable (version/table/permission dependent): $label"
    return 0
  }
}

echo "--- ClickHouse runtime forensics ---"
echo "Container: $CONTAINER; window: $WINDOW_MINUTES minutes"

query "Storage disks" "
SELECT name, path, formatReadableSize(total_space) AS total,
       formatReadableSize(free_space) AS free,
       round(100 * (total_space - free_space) / nullIf(total_space, 0), 2) AS used_pct
FROM system.disks ORDER BY name"

query "Active merges" "
SELECT database, table, elapsed, progress, num_parts,
       formatReadableSize(memory_usage) AS memory,
       result_part_name
FROM system.merges ORDER BY elapsed DESC LIMIT 50"

query "Active parts by table" "
SELECT database, table, count() AS active_parts,
       sum(rows) AS rows,
       formatReadableSize(sum(bytes_on_disk)) AS bytes_on_disk,
       max(modification_time) AS latest_part
FROM system.parts WHERE active
GROUP BY database, table ORDER BY sum(bytes_on_disk) DESC LIMIT 50"

query "Recent slow queries" "
SELECT event_time, query_duration_ms, read_rows, written_rows,
       formatReadableSize(memory_usage) AS memory,
       exception_code, left(exception, 240) AS exception,
       left(normalizeQuery(query), 300) AS query
FROM system.query_log
WHERE event_time >= now() - INTERVAL $WINDOW_MINUTES MINUTE
  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
  AND query_duration_ms >= 100
ORDER BY query_duration_ms DESC LIMIT 100"

if "${CLIENT[@]}" --query "EXISTS TABLE system.asynchronous_insert_log" 2>/dev/null | grep -q '^1$'; then
  query "Recent asynchronous insert outcomes" "
  SELECT event_time, database, table, status, flush_time,
         rows, bytes, exception
  FROM system.asynchronous_insert_log
  WHERE event_time >= now() - INTERVAL $WINDOW_MINUTES MINUTE
  ORDER BY event_time DESC LIMIT 100"
else
  echo "INFO: system.asynchronous_insert_log is unavailable on this ClickHouse version."
fi

query "Selected runtime metrics" "
SELECT metric, value
FROM system.metrics
WHERE metric ILIKE '%Merge%' OR metric ILIKE '%Insert%' OR
      metric ILIKE '%Background%' OR metric ILIKE '%Disk%'
ORDER BY metric"

echo "--- ClickHouse forensic snapshot complete ---"
