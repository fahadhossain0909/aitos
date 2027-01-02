# Staging Readiness Report (2026-12-23)

Read-only assessment of the audited VPS. **No infrastructure mutation was
performed**: no data deleted, no service restarted or repaired, no migration.
Staging deployment is **NO-GO** until the blocking items below are resolved
with explicit authorization.

## Verified

- Repository/PR baseline: `perf/latency-remediation-2026-12-22`, PR #285,
  base `9fa17b19`, mergeable; paper image `aitos-audit:9fa17b1` built from
  that source (running Paper container matches PR #285 code).
- CPU-aware worker allocation implemented and unit-tested across 1/2/4/6/8/
  12/16 effective CPUs plus cgroup quota and throttling detection.
- Redis persistence status (AOF/RDB/loading) now surfaces in EventBus health;
  trimmed-unread stream entries are counted and warned instead of reporting a
  healthy backlog.
- Full test suite run on the branch (see final report for the exact result);
  no new non-integration failures versus the pristine baseline.

## Blocking findings (NO-GO)

| # | Finding | Evidence | Required action (needs authorization) |
| --- | --- | --- | --- |
| 1 | Redis crash-loop from corrupted AOF | `Bad file format reading the append only file appendonly.aof.369.incr.aof`; 1210 restarts | Verified backup first, then `redis-check-aof` on a copy; never repair live data in place |
| 2 | Authoritative data on tmpfs | `/tmp` 5.9G 100% full; eventbus 4.2G, databases 519M under `/tmp/opencode/...` | Migrate to persistent storage (`/opt/aitos-staging`) using the runbook below |
| 3 | No backups | No cron/timer backup job for AITOS data | Configure and verify backup/restore before any migration |
| 4 | Memory pressure | 10 GiB / 11 GiB used, no swap | Right-size services/limits; confirm no OOM risk |
| 5 | Missing services | `aitos-learning`, `aitos-storage-maintenance`, `redis-dlq-retention`, `redis-stream-archive` not running | Decide intentionally: start, or document as disabled |
| 6 | ClickHouse restarts | 16 restarts on `aitos-clickhouse` | Inspect cause before staging |
| 7 | OS/dependency updates | Pending apt upgrades | Planned maintenance window, reboot requires approval |
| 8 | Image pinning | Only one image tag in use; no rollback image recorded | Record deploy and rollback SHAs before rollout |

## Migration runbook (proposal only - not executed)

1. **Verified backup**: snapshot Redis (AOF manifest + base RDB), ClickHouse,
   Neo4j and the runtime data dir to a disk-backed location; checksum and
   restore-test on a separate directory.
2. **Capacity check**: source and destination sizes; `/opt` must hold at
   least 2x current data plus headroom.
3. **Consistency checks**: Redis AOF/RDB integrity on copies, ClickHouse
   `system.parts` audit, Neo4j consistency check.
4. **Safe shutdown**: stop writers (Paper, learning, archive/retention)
   after draining; confirm no in-flight ACKs.
5. **Data copy**: `rsync`/`cp -a` with checksums; preserve AOF manifest
   relationships (base + incr files together).
6. **Ownership/permissions**: match container UIDs/GIDs (Redis 999, app 1001).
7. **Mount verification**: update compose to point at the persistent root;
   verify `docker inspect` mount sources.
8. **Restore validation**: start dependencies only, run
   `redis-check-aof`/`redis-check-rdb` on the copy, verify key counts and
   ClickHouse row counts against the backup.
9. **Restart and health checks**: `/live`, `/health`, `/ready`, Redis
   persistence status ok, no MISCONF, ClickHouse queries.
10. **Rollback**: stop staging, point compose back to the old root (kept
    intact until acceptance), restart, verify. No source data is deleted.

## Code-level staging prerequisites

- Merge PR #285 after CI review.
- Pin the deploy image SHA and the previous rollback SHA.
- Run the acceptance soak from a clean stream state and archive the JSON
  samples with the report.
- Keep `REDIS_MAX_CONNECTIONS`, `AITOS_SCANNER_CPU_WORKERS` and stream
  `MAXLEN` overrides explicit per environment.
