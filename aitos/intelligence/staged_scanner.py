"""Staged scanner orchestration for a bounded market-data workload."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

from aitos.intelligence import indicators
from aitos.intelligence.advanced_context import build_advanced_context
from aitos.intelligence.historical_market_intelligence import (
    OnDemandHistoricalIntelligence,
    fetch_historical_klines,
)
from aitos.logging_setup import get_logger

logger = get_logger("aitos.intelligence.staged_scanner")

TOP_50 = 50
TOP_25 = 25
TOP_10 = 10
TOP_5 = 5
TOP_2 = 2
CHEAP_KLINE_CONCURRENCY = 6

SubscriptionCallback = Callable[[list[str], str], Awaitable[None]]


async def _rank_live_universe(scanner: Any, universe: Any) -> list[tuple[str, float]]:
    """Rank configured symbols and preserve the scanner's cooldown policy."""
    allowed = set(getattr(scanner, "_aitos_discovery_symbols", scanner._symbols))
    configured_anchor = getattr(scanner, "_reference_symbol", None) or "BTCUSDT"
    anchor = "BTCUSDT" if "BTCUSDT" in allowed else configured_anchor
    fingerprints = getattr(scanner, "_lightweight_fingerprints", None)
    if fingerprints is None:
        fingerprints = {}
        scanner._lightweight_fingerprints = fingerprints
    snapshots = await universe.snapshot()
    ranked: list[tuple[str, float]] = []
    for symbol, row in snapshots.items():
        if symbol not in allowed:
            continue
        score = float(universe.score(row))
        if score < 0:
            continue
        fingerprints[symbol] = (
            f"{round(float(row.get('last_price', 0.0)), 10)}:"
            f"{round(float(row.get('change_pct_24h', 0.0)), 5)}:"
            f"{round(float(row.get('quote_volume_24h', 0.0)), 2)}:"
            f"{round(float(row.get('momentum_1m_pct', 0.0)), 5)}:"
            f"{round(float(row.get('momentum_5m_pct', 0.0)), 5)}:"
            f"{round(float(row.get('range_1m_pct', 0.0)), 5)}"
        )
        ranked.append((symbol, score))
    ranked.sort(key=lambda item: (-item[1], item[0]))
    # Reserve one of the 50 API-key symbol slots for the stable BTC market
    # reference. The remaining 49 slots continue to be selected dynamically
    # from the complete eligible Futures universe by opportunity score.
    if not any(symbol == anchor for symbol, _score in ranked):
        if any(symbol == configured_anchor for symbol, _score in ranked):
            anchor = configured_anchor
    anchor_row = next(
        ((symbol, score) for symbol, score in ranked if symbol == anchor), None
    )
    if anchor_row is not None:
        ranked = [anchor_row] + [item for item in ranked if item[0] != anchor]
        scanner._reference_symbol = anchor
    scanner._last_universe_snapshot_count = len(snapshots)
    scanner._last_universe_ranked_count = len(ranked)
    scanner._last_universe_ranked_top50_symbols = tuple(
        symbol for symbol, _score in ranked[:TOP_50]
    )
    scanner._last_universe_ranked_top25_symbols = tuple(
        symbol for symbol, _score in ranked[:TOP_25]
    )
    scanner._last_universe_ranked_top10_symbols = tuple(
        symbol for symbol, _score in ranked[:TOP_10]
    )
    scanner._last_universe_ranked_top5_symbols = tuple(
        symbol for symbol, _score in ranked[:TOP_5]
    )
    return ranked


def _select_deep_symbols(scanner: Any, ranked_top10: list[str]) -> list[str]:
    """Keep the reference anchor and rotate the second deep slot fairly.

    The previous implementation always returned the first two Top-5 symbols.
    Stable liquidity rankings therefore starved lower-ranked symbols even
    when they remained in Top-10. A bounded round-robin cursor gives each
    Top-10 challenger a deep-analysis turn while preserving rejection
    cooldowns and the reference-symbol anchor.
    """
    ranked = list(dict.fromkeys(ranked_top10))
    # BTC is the stable market-wide reference whenever it is eligible.
    # A stale/custom configured reference (previously FXSUSDT in staging)
    # must not monopolise one of only two deep-analysis slots.
    configured_anchor = getattr(scanner, "_reference_symbol", None) or "BTCUSDT"
    anchor = "BTCUSDT" if "BTCUSDT" in ranked else configured_anchor
    rotation = getattr(scanner, "_candidate_rotation", None)
    fingerprints = getattr(scanner, "_lightweight_fingerprints", {})
    pool = [symbol for symbol in ranked if symbol != anchor]
    scanner._aitos_deep_rotation_pool_symbols = tuple(pool)
    selected: list[str] = [anchor] if anchor in ranked else []
    if not pool:
        scanner._aitos_deep_rotation_last_symbol = None
        return selected[:TOP_2]

    cursor = int(getattr(scanner, "_aitos_deep_rotation_cursor", 0)) % len(pool)
    last_index: int | None = None
    for offset in range(len(pool)):
        index = (cursor + offset) % len(pool)
        symbol = pool[index]
        if rotation is not None and rotation.should_skip(
            symbol, fingerprints.get(symbol, "")
        ):
            continue
        selected.append(symbol)
        last_index = index
        if len(selected) >= TOP_2:
            break

    if last_index is not None:
        scanner._aitos_deep_rotation_cursor = (last_index + 1) % len(pool)
        scanner._aitos_deep_rotation_last_symbol = pool[last_index]
    else:
        # Advance even when every challenger is temporarily cooling down.
        # Otherwise one rejected cohort can pin the cursor indefinitely.
        scanner._aitos_deep_rotation_cursor = (cursor + 1) % len(pool)
        scanner._aitos_deep_rotation_last_symbol = None
    scanner._aitos_deep_rotation_cycles = (
        int(getattr(scanner, "_aitos_deep_rotation_cycles", 0)) + 1
    )
    return selected[:TOP_2]


async def _scan_deep_symbols(
    scanner: Any,
    symbols: list[str],
    reference_klines: list[Any] | None,
    *,
    failure_message: str,
) -> list[Any]:
    """Run independent deep scans concurrently within the scanner's CPU budget.

    The staged path previously awaited each selected symbol serially and
    bypassed the scanner semaphore used by the regular candidate path. Reuse
    that semaphore and adaptive gate so two independent symbols can progress
    in parallel without exceeding the configured expensive-analysis budget.
    """

    semaphore = getattr(scanner, "_scan_semaphore", None)
    if semaphore is None:
        semaphore = asyncio.Semaphore(1)
    adaptive_gate = getattr(scanner, "_aitos_adaptive_concurrency_gate", None)
    analysis = getattr(getattr(scanner, "_tuning", None), "analysis", None)
    timeout = getattr(analysis, "timeout_seconds", None)

    async def scan_one(symbol: str) -> Any | None:
        async def bounded_scan() -> Any | None:
            async with semaphore:
                try:
                    scan = scanner.scan_symbol(symbol, reference_klines)
                    if timeout is not None and float(timeout) > 0:
                        return await asyncio.wait_for(scan, timeout=float(timeout))
                    return await scan
                except Exception as exc:
                    logger.error(
                        failure_message,
                        extra={"aitos_extra": {"symbol": symbol, "error": str(exc)}},
                    )
                    return None

        if adaptive_gate is None:
            return await bounded_scan()
        async with adaptive_gate.slot():
            return await bounded_scan()

    results = await asyncio.gather(*(scan_one(symbol) for symbol in symbols))
    return [candidate for candidate in results if candidate is not None]


def _select_top5_cohort(
    scanner: Any, ranked_top10: list[str], deep_symbols: list[str]
) -> list[str]:
    """Keep the top-ranked core and warm Klines for the rotating challenger."""
    selected: list[str] = []

    def add(symbol: str) -> None:
        if symbol in ranked_top10 and symbol not in selected and len(selected) < TOP_5:
            selected.append(symbol)

    # Deep selections must always have their live Kline stream warmed, even
    # when the reference anchor is outside the ranked Top-10 cohort.
    for symbol in deep_symbols:
        add(symbol)
    for symbol in ranked_top10:
        add(symbol)
    return selected[:TOP_5]


def _select_staged_cohort(
    scanner: Any, ranked_top10: list[str]
) -> tuple[list[str], list[str]]:
    deep = _select_deep_symbols(scanner, ranked_top10)
    return _select_top5_cohort(scanner, ranked_top10, deep), deep


async def _enrich_promoted_candidates(scanner: Any, candidates: list[Any]) -> None:
    if not candidates:
        return
    service = getattr(scanner, "_aitos_historical_intelligence", None)
    if service is None:

        async def historical_fetcher(symbol: str, timeframe: str, *, limit: int):
            return await fetch_historical_klines(
                symbol,
                timeframe,
                limit=limit,
                exchange_fetcher=scanner._exchange.fetch_klines,
                repository=getattr(scanner, "_aitos_historical_repository", None),
                minimum_history=(2 * 20 + 12 + 1),
            )

        service = OnDemandHistoricalIntelligence(
            historical_fetcher,
            redis_client=getattr(scanner, "_aitos_historical_redis", None),
            evidence_store=getattr(scanner, "_aitos_historical_evidence_store", None),
        )
        scanner._aitos_historical_intelligence = service

    async def enrich(candidate: Any) -> None:
        try:
            analyze_multi_timeframe = getattr(service, "analyze_multi_timeframe", None)
            analyze = analyze_multi_timeframe or service.analyze
            rows, evidence = await analyze(
                candidate.symbol,
                scanner._timeframe,
                limit=max(300, min(1000, int(scanner._kline_lookback) * 2)),
            )
            import uuid

            candidate_id = str(
                getattr(candidate, "candidate_id", "")
                or getattr(candidate, "_aitos_candidate_id", "")
                or uuid.uuid4().hex
            )
            object.__setattr__(candidate, "_aitos_candidate_id", candidate_id)
            evidence = {**evidence, "candidate_id": candidate_id}
            object.__setattr__(candidate, "_aitos_historical_context", evidence)
            if rows and len(rows) >= 20:
                object.__setattr__(candidate, "_aitos_klines", tuple(rows))
                scores = getattr(candidate, "component_scores", {}) or {}
                try:
                    advanced = build_advanced_context(
                        rows,
                        current_cvd_score=float(scores.get("order_flow_bias", 5.0)),
                        oi_change=None,
                    )
                    object.__setattr__(candidate, "_aitos_advanced_context", advanced)
                except (AttributeError, TypeError, ValueError):
                    pass
            evidence_id = None
            try:
                evidence_id = await service.persist(candidate_id, evidence)
            except Exception as exc:
                logger.warning(
                    "historical evidence snapshot persistence failed",
                    extra={
                        "aitos_extra": {"symbol": candidate.symbol, "error": str(exc)}
                    },
                )
            if evidence_id:
                object.__setattr__(
                    candidate, "_aitos_historical_evidence_id", evidence_id
                )
            record = getattr(scanner, "_record_funnel", None)
            if callable(record):
                try:
                    await record(
                        symbol=candidate.symbol,
                        side=getattr(
                            getattr(candidate, "direction", None), "value", "UNKNOWN"
                        ),
                        stage="historical_intelligence",
                        accepted=True,
                        reason=(
                            "historical_evidence_available"
                            if evidence.get("available")
                            else str(
                                evidence.get("reason")
                                or "historical_evidence_unavailable"
                            )
                        ),
                        details={
                            "candidate_id": candidate_id,
                            "historical_evidence_id": evidence_id,
                            "historical_available": bool(evidence.get("available")),
                            "sample_count": int(evidence.get("sample_count", 0)),
                            "analogue_count": int(evidence.get("analogue_count", 0)),
                            "evidence_only": True,
                        },
                    )
                except Exception as exc:
                    logger.warning(
                        "historical evidence decision attribution failed",
                        extra={
                            "aitos_extra": {
                                "symbol": candidate.symbol,
                                "error": str(exc),
                            }
                        },
                    )
        except Exception as exc:
            logger.warning(
                "promoted candidate historical enrichment unavailable",
                extra={"aitos_extra": {"symbol": candidate.symbol, "error": str(exc)}},
            )

    await asyncio.gather(*(enrich(candidate) for candidate in candidates))


def _cheap_score(klines: list[Any]) -> float:
    """Candle-only score; deliberately avoids order-flow/book REST calls."""
    if len(klines) < 20:
        return -1.0
    try:
        momentum = float(indicators.momentum_score(klines))
        atr_percentile = float(indicators.atr_percentile(klines))
        adx = min(10.0, float(indicators.adx(klines)) / 10.0)
        regime = indicators.classify_regime(klines)
        regime_bonus = {
            "trending": 2.0,
            "expansion": 1.5,
            "compression": 0.75,
            "ranging": 0.5,
            "volatile": 0.25,
        }.get(regime, 0.0)
        volatility_fit = max(0.0, 10.0 - abs(atr_percentile - 60.0) / 6.0)
        return round(
            0.40 * momentum + 0.25 * volatility_fit + 0.25 * adx + 0.10 * regime_bonus,
            6,
        )
    except Exception:
        return -1.0


def _medium_score(klines: list[Any], cheap_score: float) -> float:
    """Add candle-volume quality without order-flow/book REST calls."""
    if cheap_score < 0 or len(klines) < 20:
        return -1.0
    try:
        recent = klines[-20:]
        volumes = [max(0.0, float(getattr(k, "volume", 0.0))) for k in recent]
        average = sum(volumes) / max(1, len(volumes))
        ratio = min(3.0, volumes[-1] / average) if average else 0.0
        volume_score = min(10.0, ratio * 4.0)
        return round(0.75 * cheap_score + 0.25 * volume_score, 6)
    except Exception:
        return cheap_score


async def install_staged_scan(
    scanner: Any,
    on_subscription_change: SubscriptionCallback,
) -> None:
    """Install the ALL→50→25→10→5→2 scanner pipeline.

    BTC is always retained as the deep anchor and is analyzed with the
    expensive scanner even when it would not rank inside the non-BTC cohort.
    Returned trading candidates are the final Top-2 scored candidates; BTC's
    anchor status controls transport retention, not whether it may be a
    legitimate trading candidate.
    """
    if getattr(scanner, "_staged_scan_installed", False):
        return

    async def _fetch_klines(symbol: str) -> tuple[str, list[Any]]:
        try:
            return symbol, await scanner._exchange.fetch_klines(
                symbol, scanner._timeframe, limit=scanner._kline_lookback
            )
        except Exception as exc:
            logger.warning(
                "staged kline fetch failed",
                extra={"aitos_extra": {"symbol": symbol, "error": str(exc)}},
            )
            return symbol, []

    async def _staged_scan_all() -> list[Any]:
        scanner._last_candidate_count = 0
        scanner._last_candidate_symbols = ()
        universe = getattr(scanner, "_aitos_universe_market_context", None)
        if universe is not None:
            # Production path: full-universe live tickers, no historical candle fan-out.
            ranked = await _rank_live_universe(scanner, universe)
            if not ranked:
                logger.warning("no fresh all-market ticker context; skipping scan")
                scanner._last_scan_at = datetime.now(timezone.utc).isoformat()
                scanner._last_candidate_count = 0
                scanner._last_candidate_symbols = ()
                return []
            anchor = scanner._reference_symbol or "BTCUSDT"
            top50 = [symbol for symbol, _ in ranked[:TOP_50]]
            await on_subscription_change(top50, "TOP_50")
            top25 = top50[:TOP_25]
            await on_subscription_change(top25, "TOP_25")
            reference_klines = None
            if anchor:
                try:
                    reference_klines = await scanner._exchange.fetch_klines(
                        anchor, scanner._timeframe, limit=scanner._kline_lookback
                    )
                except Exception as exc:
                    logger.warning(
                        "live-universe reference candle unavailable",
                        extra={"aitos_extra": {"symbol": anchor, "error": str(exc)}},
                    )
            top10_symbols = top25[:TOP_10]
            top5_symbols, deep = _select_staged_cohort(scanner, top10_symbols)
            scanner._aitos_ranked_top10_symbols = tuple(top10_symbols)
            scanner._aitos_ranked_top5_symbols = tuple(top5_symbols)
            scanner._aitos_ranked_top2_symbols = tuple(deep)
            await on_subscription_change(top10_symbols, "TOP_10")
            await on_subscription_change(top5_symbols, "TOP_5")
            await on_subscription_change(deep, "TOP_2")
            candidates = await _scan_deep_symbols(
                scanner,
                deep,
                reference_klines,
                failure_message="live-context candidate analysis failed",
            )
            candidates.sort(key=lambda item: float(item.composite_score), reverse=True)
            top2 = candidates[:TOP_2]
            await _enrich_promoted_candidates(scanner, top2)
            scanner._last_scan_at = datetime.now(timezone.utc).isoformat()
            scanner._last_candidate_count = len(top2)
            scanner._last_candidate_symbols = tuple(
                sorted({candidate.symbol for candidate in top2})
            )
            return top2

        symbols = list(dict.fromkeys(scanner._symbols))
        anchor = scanner._reference_symbol or "BTCUSDT"
        reference_klines = None
        if anchor:
            try:
                reference_klines = await scanner._exchange.fetch_klines(
                    anchor, scanner._timeframe, limit=scanner._kline_lookback
                )
            except Exception as exc:
                logger.warning(
                    "reference kline fetch failed",
                    extra={"aitos_extra": {"error": str(exc)}},
                )

        semaphore = asyncio.Semaphore(CHEAP_KLINE_CONCURRENCY)

        async def fetch_limited(symbol: str) -> tuple[str, list[Any]]:
            async with semaphore:
                return await _fetch_klines(symbol)

        fetched = await asyncio.gather(*(fetch_limited(s) for s in symbols))
        kline_map = dict(fetched)
        cheap_scores = {symbol: _cheap_score(klines) for symbol, klines in fetched}

        top50 = [
            symbol
            for symbol, score in sorted(
                cheap_scores.items(), key=lambda item: item[1], reverse=True
            )
            if score >= 0
        ][:TOP_50]
        await on_subscription_change(top50, "TOP_50")

        medium_scores = {
            symbol: _medium_score(
                kline_map.get(symbol, []), cheap_scores.get(symbol, -1.0)
            )
            for symbol in top50
        }
        top25 = [
            symbol
            for symbol, score in sorted(
                medium_scores.items(), key=lambda item: item[1], reverse=True
            )
            if score >= 0
        ][:TOP_25]
        await on_subscription_change(top25, "TOP_25")

        # Subscribe the ranked tiers first, then spend expensive analysis only
        # on the final Top-2 candidates.
        top10 = top25[:TOP_10]
        top5 = top10[:TOP_5]
        deep_symbols = top5[:TOP_2]
        scanner._aitos_ranked_top2_symbols = tuple(deep_symbols)
        await on_subscription_change(top10, "TOP_10")
        await on_subscription_change(top5, "TOP_5")
        await on_subscription_change(deep_symbols, "TOP_2")

        expensive = await _scan_deep_symbols(
            scanner,
            deep_symbols,
            reference_klines,
            failure_message="staged expensive scan failed",
        )

        expensive.sort(key=lambda candidate: candidate.composite_score, reverse=True)
        top2 = expensive[:TOP_2]
        await _enrich_promoted_candidates(scanner, top2)

        scanner._last_scan_at = datetime.now(timezone.utc).isoformat()
        scanner._last_candidate_count = len(top2)
        scanner._last_candidate_symbols = tuple(
            sorted({candidate.symbol for candidate in top2})
        )
        logger.info(
            "staged scan complete",
            extra={
                "aitos_extra": {
                    "stage_counts": {
                        "ALL": len(symbols),
                        "TOP_50": len(top50),
                        "TOP_25": len(top25),
                        "TOP_10": len(top10),
                        "TOP_5": len(top5),
                        "TOP_2": len(top2),
                    },
                    "anchor": anchor,
                    "top2": [c.symbol for c in top2],
                }
            },
        )
        return top2

    # Paper runtime consumes iter_candidate_batches(), not scan_all().  The
    # original staged hook only replaced scan_all(), so live subscriptions
    # silently stayed on the bootstrap anchor while the actual scanner ranked
    # other symbols.  Wire the same ranked symbol lifecycle into the methods
    # used by the production/paper scan loop.
    original_lightweight_rank = getattr(scanner, "_lightweight_rank_symbols", None)
    if callable(original_lightweight_rank):

        async def _rank_and_subscribe(*args: Any, **kwargs: Any) -> list[str]:
            universe = getattr(scanner, "_aitos_universe_market_context", None)
            if universe is not None:
                ranked = await _rank_live_universe(scanner, universe)
                ranked_symbols = [symbol for symbol, _score in ranked]
                top50 = ranked_symbols[:TOP_50]
            else:
                rank_args = list(args)
                rank_kwargs = dict(kwargs)
                if rank_args:
                    rank_args[0] = TOP_50
                    rank_kwargs.pop("limit", None)
                else:
                    rank_kwargs["limit"] = TOP_50
                ranked_symbols = await original_lightweight_rank(
                    *rank_args, **rank_kwargs
                )
                top50 = list(ranked_symbols[:TOP_50])
            top25 = top50[:TOP_25]
            top10 = top25[:TOP_10]
            top5, top2 = _select_staged_cohort(scanner, top10)
            scanner._aitos_ranked_top2_symbols = tuple(top2)
            await on_subscription_change(top50, "TOP_50")
            await on_subscription_change(top25, "TOP_25")
            await on_subscription_change(top10, "TOP_10")
            await on_subscription_change(top5, "TOP_5")
            await on_subscription_change(top2, "TOP_2")
            return top2

        scanner._lightweight_rank_symbols = _rank_and_subscribe

    original_iter_candidate_batches = getattr(scanner, "iter_candidate_batches", None)
    if callable(original_iter_candidate_batches):

        async def _iter_candidate_batches_with_subscriptions(*args: Any, **kwargs: Any):
            scanner._last_candidate_count = 0
            scanner._last_candidate_symbols = ()
            scanner._aitos_ranked_top2_symbols = ()
            batches: list[list[Any]] = []
            candidates: list[Any] = []
            async for batch in original_iter_candidate_batches(*args, **kwargs):
                current = list(batch)
                batches.append(current)
                candidates.extend(current)
            if candidates:
                ranked = sorted(
                    candidates,
                    key=lambda item: float(item.composite_score),
                    reverse=True,
                )
                top2 = ranked[:TOP_2]
                scanner._last_candidate_count = len(top2)
                scanner._last_candidate_symbols = tuple(
                    sorted({item.symbol for item in top2})
                )
                # The ranked Top-2 subscription was applied before scanning.
                # Do not shrink it to only candidates that survived scan_symbol():
                # a rejected/stale candidate must remain subscribed so its live
                # order book can recover and be reconsidered on the next cycle.
                if not getattr(scanner, "_aitos_ranked_top2_symbols", ()):
                    await on_subscription_change(
                        [item.symbol for item in top2], "TOP_2"
                    )

                def candidate_key(item: Any) -> str:
                    return str(
                        getattr(item, "candidate_id", None)
                        or getattr(item, "_aitos_candidate_id", None)
                        or getattr(item, "symbol", "unknown")
                    )

                promoted = {candidate_key(item) for item in top2}
                for item in candidates:
                    candidate_id = candidate_key(item)
                    if candidate_id not in promoted:
                        object.__setattr__(
                            item,
                            "_aitos_historical_context",
                            {
                                "available": False,
                                "reason": "not_promoted_for_deep_history",
                                "candidate_id": candidate_id,
                                "evidence_only": True,
                            },
                        )
                await _enrich_promoted_candidates(scanner, top2)
            for batch in batches:
                yield batch

        scanner.iter_candidate_batches = _iter_candidate_batches_with_subscriptions
    scanner.scan_all = _staged_scan_all
    scanner._staged_scan_installed = True
