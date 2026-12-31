from aitos.intelligence.live_scanner import LiveScannerCache


def test_live_scanner_cache_tracks_only_the_current_dynamic_top50():
    cache = LiveScannerCache(None, ["BTCUSDT", "ETHUSDT"])
    cache._cache("BTCUSDT")
    cache._cache("ETHUSDT")

    cache.update_symbols(["BTCUSDT", "XRPUSDT", "SOLUSDT"])

    assert cache._symbols == {"BTCUSDT", "XRPUSDT", "SOLUSDT"}
    assert cache.snapshot("BTCUSDT") is not None
    assert cache.snapshot("ETHUSDT") is None

    # A newly promoted symbol is accepted into the live cache on its first event.
    assert cache._cache("XRPUSDT") is not None
    assert set(cache._state) == {"BTCUSDT", "XRPUSDT"}
