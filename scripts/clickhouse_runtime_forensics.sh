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
       sum(toUInt64OrZero(toString(rows))) AS rows,
       formatReadableSize(sum(toUInt64OrZero(toString(bytes_on_disk)))) AS bytes_on_disk,
       max(modification_time) AS latest_part
FROM system.parts WHERE active
GROUP BY database, table ORDER BY sum(toUInt64OrZero(toString(bytes_on_disk))) DESC LIMIT 50"

query "Recent slow queries" "
SELECT event_time, query_id, query_duration_ms, read_rows, written_rows,
       formatReadableSize(memory_usage) AS memory,
       exception_code, left(exception, 240) AS exception,
       left(normalizeQuery(query), 300) AS query
FROM system.query_log
WHERE event_time >= now() - INTERVAL $WINDOW_MINUTES MINUTE
  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
  AND query_duration_ms >= 100
ORDER BY query_duration_ms DESC LIMIT 100"

query "Recent insert query IDs" "
SELECT event_time, query_id, query_duration_ms, written_rows,
       formatReadableSize(written_bytes) AS written_bytes,
       left(normalizeQuery(query), 300) AS query
FROM system.query_log
WHERE event_time >= now() - INTERVAL $WINDOW_MINUTES MINUTE
  AND type = 'QueryFinish'
  AND current_database = 'aitos'
  AND positionCaseInsensitive(query, 'INSERT') > 0
ORDER BY event_time DESC LIMIT 200"

if "${CLIENT[@]}" --query "EXISTS TABLE system.asynchronous_insert_log" 2>/dev/null | grep -q '^1$'; then
  query "Recent asynchronous insert outcomes" "
  SELECT event_time, query_id, database, table, status, flush_time,
         rows, bytes, exception
  FROM system.asynchronous_insert_log
  WHERE event_time >= now() - INTERVAL $WINDOW_MINUTES MINUTE
  ORDER BY event_time DESC LIMIT 100"
else
  echo "INFO: system.asynchronous_insert_log is unavailable on this ClickHouse version."
fi

query "Insert latency by minute" "
SELECT toStartOfMinute(event_time) AS minute,
       count() AS insert_queries,
       quantile(0.50)(query_duration_ms) AS p50_ms,
       quantile(0.95)(query_duration_ms) AS p95_ms,
       max(query_duration_ms) AS max_ms,
       sum(toUInt64OrZero(toString(written_rows))) AS rows_written,
       formatReadableSize(sum(toUInt64OrZero(toString(written_bytes)))) AS bytes_written
FROM system.query_log
WHERE event_time >= now() - INTERVAL $WINDOW_MINUTES MINUTE
  AND type = 'QueryFinish'
  AND (query ILIKE 'INSERT%' OR query ILIKE '% INSERT INTO %')
GROUP BY minute ORDER BY minute"

query "Merge pressure by minute (part_log)" "
SELECT toStartOfMinute(event_time) AS minute,
       countIf(event_type = 'MergeParts') AS completed_merges,
       quantileIf(0.95)(duration_ms, event_type = 'MergeParts') AS merge_p95_ms,
       sumIf(toUInt64OrZero(toString(rows)), event_type = 'MergeParts') AS merged_rows,
       formatReadableSize(sumIf(toUInt64OrZero(toString(size_in_bytes)), event_type = 'MergeParts')) AS merged_bytes
FROM system.part_log
WHERE event_time >= now() - INTERVAL $WINDOW_MINUTES MINUTE
GROUP BY minute ORDER BY minute"

echo "--- Host block-device I/O sample (requires sysstat/iostat on host) ---"
if command -v iostat >/dev/null 2>&1; then
  iostat -dx 1 5
else
  echo "INFO: iostat not installed; use docker stats and host /proc/diskstats during the same window."
fi
echo "--- ClickHouse container resource sample ---"
docker stats --no-stream --format 'name={{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}} mem_pct={{.MemPerc}} block_io={{.BlockIO}} pids={{.PIDs}}' "$CONTAINER" 2>/dev/null || true

query "Selected runtime metrics" "
SELECT metric, value
FROM system.metrics
WHERE metric ILIKE '%Merge%' OR metric ILIKE '%Insert%' OR
      metric ILIKE '%Background%' OR metric ILIKE '%Disk%'
ORDER BY metric"

echo "--- ClickHouse forensic snapshot complete ---"
