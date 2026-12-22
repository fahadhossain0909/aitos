#!/usr/bin/env python3
"""Crash-safe Redis Stream archival with durable per-stream file cursors."""
from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from typing import Any

import redis.asyncio as redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

HOST = os.getenv("REDIS_HOST", "redis")
PORT = int(os.getenv("REDIS_PORT", "6379"))
PASSWORD = os.getenv("REDIS_PASSWORD")
ROOT = Path(os.getenv("REDIS_ARCHIVE_DIR", "/archive"))
CURSOR_FILE = ROOT / ".cursors.json"
POLL = max(0.1, float(os.getenv("REDIS_ARCHIVE_POLL_SECONDS", "1")))
RETRY = max(0.5, float(os.getenv("REDIS_ARCHIVE_RETRY_SECONDS", "2")))
BATCH = max(1, int(os.getenv("REDIS_ARCHIVE_BATCH_SIZE", "1000")))
ARCHIVE_MAX_FILE_BYTES = max(
    1024, int(os.getenv("REDIS_ARCHIVE_MAX_FILE_BYTES", str(64 * 1024 * 1024)))
)
ARCHIVE_MAX_TOTAL_BYTES = max(
    ARCHIVE_MAX_FILE_BYTES,
    int(os.getenv("REDIS_ARCHIVE_MAX_TOTAL_BYTES", str(8 * 1024 * 1024 * 1024))),
)
ARCHIVE_RETENTION_SECONDS = max(
    0, int(os.getenv("REDIS_ARCHIVE_RETENTION_SECONDS", str(7 * 24 * 60 * 60)))
)
TRIM_INTERVAL_SECONDS = max(
    1.0, float(os.getenv("REDIS_STREAM_TRIM_INTERVAL_SECONDS", "30"))
)
STREAM_SCAN_INTERVAL_SECONDS = max(
    POLL, float(os.getenv("REDIS_ARCHIVE_SCAN_INTERVAL_SECONDS", "5"))
)
DEFAULT_MAXLEN = max(1, int(os.getenv("REDIS_STREAM_MAXLEN_DEFAULT", "5000")))
STREAM_MAXLEN = {
    "stream:market.trade.": 10000,
    "stream:market.orderbook.": 10000,
    "stream:market.liquidity.": 20000,
    "stream:market.live_state.": 10000,
    "stream:market.orderflow.": 10000,
    "stream:market.kline.": 10000,
    "stream:market.opportunity_scanned": 5000,
    "stream:decision.": 10000,
    "stream:journal.": 10000,
    "stream:trade.": 10000,
    "stream:risk.": 10000,
    "stream:intel.": 10000,
    "stream:dlq": 25000,
}


def maxlen_for(key: str) -> int:
    for prefix, maxlen in STREAM_MAXLEN.items():
        if key.startswith(prefix):
            return maxlen
    return DEFAULT_MAXLEN


def safe_name(key: str) -> str:
    return key.removeprefix("stream:").replace("/", "_").replace("..", "_")


def decode(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class ArchiveWriter:
    def __init__(self) -> None:
        self.root = ROOT
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str, previous: dict[str, Any] | None = None) -> Path:
        directory = self.root / safe_name(key)
        directory.mkdir(parents=True, exist_ok=True)
        previous_path = Path(str(previous.get("file", ""))) if previous else None
        if (
            previous_path
            and previous_path.parent == directory
            and previous_path.exists()
        ):
            if previous_path.stat().st_size < ARCHIVE_MAX_FILE_BYTES:
                return previous_path
        base = directory / "archive.jsonl"
        if not base.exists():
            return base
        return directory / f"archive-{time.time_ns()}.jsonl"

    def append_and_checkpoint(
        self,
        key: str,
        entries: list[tuple[Any, dict[Any, Any]]],
        cursors: dict[str, dict[str, Any]],
    ) -> None:
        if not entries:
            return
        records = []
        for entry_id, fields in entries:
            record = {
                "stream": key,
                "stream_id": decode(entry_id),
                "fields": {decode(k): decode(v) for k, v in fields.items()},
            }
            records.append(
                json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
            )
        payload = "".join(records)
        previous = cursors.get(key)
        path = self._path(key, previous)
        if path.exists() and previous and previous.get("file") == str(path):
            offset = int(previous.get("offset", 0))
            with path.open("r+b") as handle:
                handle.seek(0, os.SEEK_END)
                size = handle.tell()
                if size < offset:
                    raise RuntimeError(
                        f"archive file is shorter than checkpoint: {path}"
                    )
                if size > offset:
                    handle.truncate(offset)
                    handle.flush()
                    os.fsync(handle.fileno())
        if (
            path.exists()
            and path.stat().st_size + len(payload.encode("utf-8"))
            > ARCHIVE_MAX_FILE_BYTES
        ):
            path = path.parent / f"archive-{time.time_ns()}.jsonl"
        with path.open("a", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
            end_offset = handle.tell()
        cursors[key] = {
            "id": decode(entries[-1][0]),
            "file": str(path),
            "offset": end_offset,
        }
        self.save(cursors)
        self.prune(cursors)

    def prune(self, cursors: dict[str, dict[str, Any]]) -> None:
        """Bound archive storage while retaining durable stream IDs in cursors."""
        now = time.time()
        files = sorted(
            (p for p in self.root.glob("*/*.jsonl") if p.is_file()),
            key=lambda p: (p.stat().st_mtime, str(p)),
        )
        total = sum(path.stat().st_size for path in files)
        removed_bytes = 0
        removed_files = 0
        for path in files:
            expired = ARCHIVE_RETENTION_SECONDS == 0 or (
                now - path.stat().st_mtime > ARCHIVE_RETENTION_SECONDS
            )
            # The cursor stores the last archived stream ID independently of the
            # file. Evicting an active segment is safe: the next append creates a
            # fresh segment and continues strictly after that ID.
            if expired or total > ARCHIVE_MAX_TOTAL_BYTES:
                size = path.stat().st_size
                path.unlink(missing_ok=True)
                total -= size
                removed_bytes += size
                removed_files += 1
        if removed_files:
            print(
                "Redis archive retention evicted "
                f"{removed_files} file(s), {removed_bytes} bytes; "
                f"{total} bytes remain",
                flush=True,
            )

    def save(self, cursors: dict[str, dict[str, Any]]) -> None:
        tmp = CURSOR_FILE.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as handle:
            json.dump(cursors, handle, sort_keys=True, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, CURSOR_FILE)

    def load(self) -> dict[str, Any]:
        try:
            value = json.loads(CURSOR_FILE.read_text(encoding="utf-8"))
            return value if isinstance(value, dict) else {}
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return {}

    def recover(self, cursors: dict[str, Any]) -> dict[str, dict[str, Any]]:
        changed = False
        normalized = {}
        for key, value in cursors.items():
            if isinstance(value, dict) and {"id", "file", "offset"}.issubset(value):
                path = Path(value["file"])
                if path.exists():
                    with path.open("r+b") as handle:
                        handle.seek(0, os.SEEK_END)
                        size = handle.tell()
                        offset = int(value["offset"])
                        if size < offset:
                            raise RuntimeError(
                                f"archive file is shorter than checkpoint: {path}"
                            )
                        if size > offset:
                            handle.truncate(offset)
                            handle.flush()
                            os.fsync(handle.fileno())
                normalized[key] = value
                continue
            target = str(value)
            found = False
            directory = self.root / safe_name(key)
            for path in (
                sorted(directory.glob("*.jsonl")) if directory.exists() else []
            ):
                with path.open("rb") as handle:
                    while True:
                        line = handle.readline()
                        if not line:
                            break
                        try:
                            record = json.loads(line.decode("utf-8"))
                        except (UnicodeDecodeError, json.JSONDecodeError):
                            continue
                        if str(record.get("stream_id")) == target:
                            normalized[key] = {
                                "id": target,
                                "file": str(path),
                                "offset": handle.tell(),
                            }
                            found = True
                            break
                if found:
                    break
            if found:
                changed = True
            else:
                normalized[key] = {
                    "id": target,
                    "file": "",
                    "offset": 0,
                    "legacy": True,
                }
        if changed:
            self.save(normalized)
        return normalized


async def _trim_stream_if_due(
    r: redis.Redis, key: str, last_trim_at: dict[str, float]
) -> None:
    now = time.monotonic()
    if now - last_trim_at.get(key, 0.0) >= TRIM_INTERVAL_SECONDS:
        await r.xtrim(key, maxlen=maxlen_for(key), approximate=True)
        last_trim_at[key] = now


async def archive_stream(
    r: redis.Redis,
    writer: ArchiveWriter,
    key: str,
    cursors: dict[str, dict[str, Any]],
    last_trim_at: dict[str, float],
) -> bool:
    state = cursors.get(key, {})
    cursor = str(state.get("id", "0-0"))
    response = await r.xread({key: cursor}, count=BATCH)
    if response:
        _, entries = response[0]
        writer.append_and_checkpoint(key, entries, cursors)
        await _trim_stream_if_due(r, key, last_trim_at)
        return True
    if state.get("legacy"):
        return False
    await _trim_stream_if_due(r, key, last_trim_at)
    # Return True only when an archive batch was written. A successful XTRIM
    # must not keep the 20-batch drain loop spinning on an empty stream.
    return False


async def archive_forever(
    r: redis.Redis, writer: ArchiveWriter, cursors: dict[str, dict[str, Any]]
) -> None:
    last_trim_at: dict[str, float] = {}
    stream_keys: list[str] = []
    last_scan_at = 0.0
    while True:
        try:
            now = time.monotonic()
            if now - last_scan_at >= STREAM_SCAN_INTERVAL_SECONDS:
                stream_keys = []
                async for raw_key in r.scan_iter(match="stream:*", count=200):
                    stream_keys.append(decode(raw_key))
                stream_keys.sort()
                last_scan_at = time.monotonic()
            for key in stream_keys:
                for _ in range(20):
                    if not await archive_stream(r, writer, key, cursors, last_trim_at):
                        break
            await asyncio.sleep(POLL)
        except (RedisConnectionError, RedisTimeoutError) as exc:
            print(
                f"Redis unavailable; retrying archive connection: {exc!r}", flush=True
            )
            await asyncio.sleep(RETRY)


async def main() -> None:
    writer = ArchiveWriter()
    cursors = writer.recover(writer.load())
    while True:
        r = redis.Redis(host=HOST, port=PORT, password=PASSWORD, decode_responses=False)
        try:
            await r.ping()
            print("Redis archive connection established", flush=True)
            await archive_forever(r, writer, cursors)
        except (RedisConnectionError, RedisTimeoutError) as exc:
            print(f"Redis unavailable; retrying: {exc!r}", flush=True)
            await asyncio.sleep(RETRY)
        finally:
            await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
