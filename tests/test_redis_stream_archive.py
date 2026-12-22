import time
from pathlib import Path

import pytest

import scripts.redis_stream_archive as archive
from scripts.redis_stream_archive import ArchiveWriter, maxlen_for


def test_known_stream_families_are_bounded() -> None:
    assert maxlen_for("stream:market.trade.BTCUSDT") == 10_000
    assert maxlen_for("stream:market.orderbook.BTCUSDT") == 10_000
    assert maxlen_for("stream:market.liquidity.BTCUSDT") == 20_000
    assert maxlen_for("stream:market.orderflow.BTCUSDT") == 10_000
    assert maxlen_for("stream:decision.generated") == 10_000
    assert maxlen_for("stream:journal.decision_recorded") == 10_000
    assert maxlen_for("stream:trade.position_opened") == 10_000
    assert maxlen_for("stream:risk.score_update") == 10_000


def test_unknown_streams_have_a_safe_default_bound() -> None:
    assert maxlen_for("stream:future.new_topic") == 5_000


def test_cursor_checkpoint_is_atomic(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(archive, "ROOT", tmp_path)
    monkeypatch.setattr(archive, "CURSOR_FILE", tmp_path / ".cursors.json")
    writer = ArchiveWriter()
    writer.save({"stream:test": "123-0"})
    assert writer.load() == {"stream:test": "123-0"}


def test_archive_contains_stream_id_before_checkpoint(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(archive, "ROOT", tmp_path)
    monkeypatch.setattr(archive, "CURSOR_FILE", tmp_path / ".cursors.json")
    writer = ArchiveWriter()
    cursors = {}
    writer.append_and_checkpoint("stream:test", [("1-0", {"value": "ok"})], cursors)
    files = list(tmp_path.rglob("*.jsonl"))
    assert files
    assert '"stream_id":"1-0"' in files[0].read_text()
    assert cursors["stream:test"]["id"] == "1-0"
    assert writer.load()["stream:test"]["id"] == "1-0"


@pytest.mark.asyncio
async def test_empty_stream_trim_is_rate_limited_and_does_not_repeat_drain():
    class FakeRedis:
        def __init__(self):
            self.trim_calls = 0

        async def xread(self, streams, count):
            return []

        async def xtrim(self, key, maxlen, approximate):
            self.trim_calls += 1
            return 1

    redis_client = FakeRedis()
    last_trim_at = {}
    writer = object()

    assert not await archive.archive_stream(
        redis_client, writer, "stream:test", {}, last_trim_at
    )
    assert redis_client.trim_calls == 1

    assert not await archive.archive_stream(
        redis_client, writer, "stream:test", {}, last_trim_at
    )
    assert redis_client.trim_calls == 1

    last_trim_at["stream:test"] = time.monotonic() - 61
    assert not await archive.archive_stream(
        redis_client, writer, "stream:test", {}, last_trim_at
    )
    assert redis_client.trim_calls == 2


@pytest.mark.asyncio
async def test_archive_batch_does_not_trim_stream_in_same_pass(tmp_path, monkeypatch):
    monkeypatch.setattr(archive, "ROOT", tmp_path)
    monkeypatch.setattr(archive, "CURSOR_FILE", tmp_path / ".cursors.json")

    class FakeRedis:
        def __init__(self):
            self.trim_calls = 0

        async def xread(self, streams, count):
            return [(b"stream:test", [(b"1-0", {b"value": b"ok"})])]

        async def xtrim(self, key, maxlen, approximate):
            self.trim_calls += 1
            return 1

    redis_client = FakeRedis()
    writer = ArchiveWriter()
    cursors = {}
    last_trim_at = {"stream:test": time.monotonic()}

    assert await archive.archive_stream(
        redis_client, writer, "stream:test", cursors, last_trim_at
    )
    assert redis_client.trim_calls == 0
    assert cursors["stream:test"]["id"] == "1-0"


@pytest.mark.asyncio
async def test_archive_batch_trims_when_retention_interval_is_due(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(archive, "ROOT", tmp_path)
    monkeypatch.setattr(archive, "CURSOR_FILE", tmp_path / ".cursors.json")

    class FakeRedis:
        def __init__(self):
            self.trim_calls = 0

        async def xread(self, streams, count):
            return [(b"stream:test", [(b"1-0", {b"value": b"ok"})])]

        async def xtrim(self, key, maxlen, approximate):
            self.trim_calls += 1
            return 1

    redis_client = FakeRedis()
    writer = ArchiveWriter()
    cursors = {}

    assert await archive.archive_stream(
        redis_client, writer, "stream:test", cursors, {}
    )
    assert redis_client.trim_calls == 1



def test_archive_rotates_files_and_enforces_total_size_cap(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(archive, "ROOT", tmp_path)
    monkeypatch.setattr(archive, "CURSOR_FILE", tmp_path / ".cursors.json")
    monkeypatch.setattr(archive, "ARCHIVE_MAX_FILE_BYTES", 1024)
    monkeypatch.setattr(archive, "ARCHIVE_MAX_TOTAL_BYTES", 1024)
    monkeypatch.setattr(archive, "ARCHIVE_RETENTION_SECONDS", 7 * 24 * 60 * 60)
    writer = ArchiveWriter()
    cursors = {}

    writer.append_and_checkpoint(
        "stream:test", [("1-0", {"value": "a" * 700})], cursors
    )
    first_path = Path(cursors["stream:test"]["file"])
    assert first_path.name == "archive.jsonl"

    writer.append_and_checkpoint(
        "stream:test", [("2-0", {"value": "b" * 700})], cursors
    )
    second_path = Path(cursors["stream:test"]["file"])
    assert second_path != first_path
    assert second_path.exists()
    assert not first_path.exists()
    assert cursors["stream:test"]["id"] == "2-0"
    assert writer.load()["stream:test"]["file"] == str(second_path)


def test_archive_retention_can_evict_active_file_without_losing_cursor(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(archive, "ROOT", tmp_path)
    monkeypatch.setattr(archive, "CURSOR_FILE", tmp_path / ".cursors.json")
    monkeypatch.setattr(archive, "ARCHIVE_MAX_FILE_BYTES", 1024)
    monkeypatch.setattr(archive, "ARCHIVE_MAX_TOTAL_BYTES", 1024)
    monkeypatch.setattr(archive, "ARCHIVE_RETENTION_SECONDS", 7 * 24 * 60 * 60)
    writer = ArchiveWriter()
    active = tmp_path / "test" / "archive.jsonl"
    active.parent.mkdir()
    active.write_text("x" * 2048, encoding="utf-8")
    cursors = {
        "stream:test": {
            "id": "1-0",
            "file": str(active),
            "offset": active.stat().st_size,
        }
    }

    writer.save(cursors)
    writer.prune(cursors)

    assert not active.exists()
    recovered = writer.recover(writer.load())
    assert recovered["stream:test"]["id"] == "1-0"
    writer.append_and_checkpoint(
        "stream:test", [("2-0", {"v": "next"})], recovered
    )
    assert recovered["stream:test"]["id"] == "2-0"
    assert Path(recovered["stream:test"]["file"]).exists()
