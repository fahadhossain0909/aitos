import asyncio
from datetime import date, datetime, timezone
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

from aitos.data.incremental import (
    DownloadItem,
    DownloadManifest,
    IncrementalDownloader,
)
from aitos.data.ingestion_pipeline import DatasetIngestionPipeline
from aitos.data.schema import CanonicalTrade


def test_pipeline_writes_canonical_partition(tmp_path: Path, monkeypatch):
    raw = tmp_path / "raw.csv"
    raw.write_text("x", encoding="utf-8")
    parquet_root = tmp_path / "normalized"
    manifest = DownloadManifest(tmp_path / "manifest.json")
    downloader = IncrementalDownloader(manifest, parquet_root)

    class FakeResponse(BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback):
            self.close()

    def fake_urlopen(url, timeout):
        assert url == "https://example.invalid/raw.csv"
        assert timeout == 30
        return FakeResponse(raw.read_bytes())

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    item = DownloadItem(
        "trades",
        "binance",
        "futures_um",
        "BTCUSDT",
        date(2026, 1, 1),
        "https://example.invalid/raw.csv",
        tmp_path / "download.csv",
    )

    def normalize(path, item):
        yield CanonicalTrade(
            "binance",
            "futures_um",
            "BTCUSDT",
            "1",
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            95000.0,
            0.1,
            "buy",
        )

    result = DatasetIngestionPipeline(
        downloader, parquet_root, {"trades": normalize}
    ).run([item])
    assert result.downloaded
    assert result.written
    assert result.written[0].exists()


def test_existing_partition_skips_raw_download(tmp_path: Path):
    parquet_root = tmp_path / "normalized"
    target = (
        parquet_root
        / "trades"
        / "exchange=binance"
        / "market=futures_um"
        / "symbol=BTCUSDT"
        / "date=2026-01-01"
    )
    target.mkdir(parents=True)
    (target / "part-000000.parquet").write_bytes(b"already canonical")

    manifest = DownloadManifest(tmp_path / "manifest.json")
    downloader = IncrementalDownloader(manifest, parquet_root)
    item = DownloadItem(
        "trades",
        "binance",
        "futures_um",
        "BTCUSDT",
        date(2026, 1, 1),
        "https://invalid.example/raw",
        tmp_path / "raw.csv",
    )

    result = DatasetIngestionPipeline(downloader, parquet_root, {}).run([item])
    assert result.downloaded == ()
    assert result.written == ()


def test_live_kline_and_orderbook_subscriptions_keep_anchor_separate_from_candidates():
    from aitos.data.ingestion import (
        LIVE_KLINE_SYMBOLS,
        LIVE_TRADE_SYMBOLS,
        DataIngestionService,
    )

    class Runtime:
        def __init__(self):
            self.trade_symbols = []
            self.kline_symbols = []
            self.orderbook_symbols = []

        async def update_trade_symbols(self, symbols):
            self.trade_symbols = list(symbols)
            return True

        async def update_kline_symbols(self, symbols):
            self.kline_symbols = list(symbols)
            return True

        async def update_orderbook_symbols(self, symbols):
            self.orderbook_symbols = list(symbols)
            return True

    async def run():
        runtime = Runtime()
        candidates = [f"S{i}USDT" for i in range(50)]
        service = SimpleNamespace(
            _symbols=["BTCUSDT", *candidates],
            _canonical_runtime=runtime,
            _live_trade_symbols=[],
            _live_kline_symbols=[],
        )
        changed = await DataIngestionService.update_live_trade_symbols(
            service, candidates
        )
        assert changed is True
        assert len(runtime.trade_symbols) == LIVE_TRADE_SYMBOLS == 50
        assert runtime.trade_symbols[0] == "BTCUSDT"
        assert "S49USDT" not in runtime.trade_symbols

        changed = await DataIngestionService.update_live_kline_symbols(
            service,
            ["ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT", "ADAUSDT"],
        )
        assert changed is True
        assert runtime.kline_symbols == [
            "BTCUSDT",
            "ETHUSDT",
            "SOLUSDT",
            "XRPUSDT",
            "BNBUSDT",
            "ADAUSDT",
        ]
        assert len(runtime.kline_symbols) == LIVE_KLINE_SYMBOLS == 6

        changed = await DataIngestionService.update_live_deep_orderbooks(
            service, ["FXSUSDT", "XRPUSDT"]
        )
        assert changed is True
        assert runtime.orderbook_symbols == ["BTCUSDT", "FXSUSDT", "XRPUSDT"]

    asyncio.run(run())
