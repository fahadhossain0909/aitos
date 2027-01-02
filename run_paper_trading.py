#!/usr/bin/env python3
"""Paper runtime; learning experience capture is consumed by the dedicated worker."""

from __future__ import annotations

import asyncio
import math
import os
import socket
from contextlib import AsyncExitStack

from aitos.agents import LearningAgent, MarketAgent, PortfolioAgent, RiskAgent
from aitos.app import (
    PaperPortfolioTracker,
    build_system,
    initialize_all,
    restart_unhealthy_modules,
    run_scan_and_trade_cycle,
    shutdown_all,
)
from aitos.config.paths import get_model_data_dir
from aitos.config.settings import get_settings, resolve_postgres_oms_dsn
from aitos.data.market_os_persistence import MarketOSPersistence
from aitos.data.protected_position_monitor import (
    install_protected_position_monitor,
    set_open_position_provider,
)
from aitos.exchange.binance import BinanceFuturesAdapter
from aitos.execution.order_executor import SimulatedOrderExecutor
from aitos.execution.postgres_intents import PostgresCanonicalExecutionIntentStore
from aitos.execution.postgres_oms import PostgresCanonicalOMS
from aitos.execution.postgres_outbox_projector import PostgresOMSOutboxProjector
from aitos.health_server import HealthServer
from aitos.intelligence.deep_rl_policy import DeepValueRLScorer
from aitos.learning.recorder import LearningExperienceRecorder
from aitos.learning.worker import ContinualLearningWorker
from aitos.logging_setup import configure_logging, get_logger
from aitos.market_data.universe import resolve_live_universe
from aitos.runtime_connections import (
    connect_clickhouse_repositories,
    connect_redis_with_retry,
    try_connect_neo4j,
)
from aitos.runtime_signals import install_signal_handlers
from aitos.storage.postgres_migrations import (
    apply_postgres_migrations,
    verify_postgres_schema,
)
from aitos.trading.persistent_state import (
    DurableTradingStateStore,
    IdempotentOrderExecutor,
    TradeStatePersistence,
    restored_position_feeds_ready,
)
from aitos.xai.attention_explainer import AttentionExplainer
from aitos.xai.ml_explainer import TradeOutcomeClassifier
from aitos.xai.persistence import load_attention_model, save_attention_model

logger = get_logger("aitos.run_paper_trading")
SCAN_INTERVAL_SECONDS = get_settings().tuning.scanner.refresh_interval_seconds
KLINE_TIMEFRAME = "15m"
STARTING_EQUITY_USD = 1_000.0
HEALTH_SERVER_PORT = 8090
HEALTH_PROBE_PORT = int(os.getenv("AITOS_PAPER_HEALTH_PROBE_PORT", "8092"))
PAPER_MIN_SCORE_THRESHOLD = 50.0
STALE_POSITION_MAX_MARK_AGE_SECONDS = 300.0
STALE_POSITION_MAX_HOURS = get_settings().tuning.positions.stale_position_max_hours
DEAD_CANDLE_MAX_PROGRESS_R = get_settings().tuning.positions.dead_candle_max_progress_r
DEAD_CANDLE_ENTRY_BAND_PCT = get_settings().tuning.positions.dead_candle_entry_band_pct


async def _close_stale_positions(components) -> None:
    """Close open trades held longer than STALE_POSITION_MAX_HOURS."""
    from datetime import datetime, timezone

    from aitos.models.trade import TradeLifecycleState

    now = datetime.now(timezone.utc)
    for trade in list(components.trade_lifecycle.get_open_trades()):
        if trade.state != TradeLifecycleState.POSITION_OPENED:
            continue
        try:
            entry_dt = datetime.fromisoformat(trade.entry_time)
            if entry_dt.tzinfo is None:
                entry_dt = entry_dt.replace(tzinfo=timezone.utc)
            age_hours = (now - entry_dt).total_seconds() / 3600
            if age_hours >= STALE_POSITION_MAX_HOURS:
                # This paper-runtime backstop is deliberately limited to a
                # verified flatline. Active positions and recovered positions
                # without excursion evidence must remain under EIE monitoring.
                last_price = getattr(trade, "last_marked_price", None)
                if (
                    not isinstance(last_price, (int, float))
                    or not math.isfinite(last_price)
                    or last_price <= 0
                ):
                    logger.warning(
                        "dead-candle timeout deferred: no valid marked price",
                        extra={
                            "aitos_extra": {
                                "trade_id": trade.trade_id,
                                "symbol": trade.symbol,
                                "age_hours": round(age_hours, 1),
                            }
                        },
                    )
                    continue

                last_marked_at = getattr(trade, "last_marked_at", None)
                try:
                    mark_dt = datetime.fromisoformat(
                        str(last_marked_at).replace("Z", "+00:00")
                    )
                    if mark_dt.tzinfo is None:
                        mark_dt = mark_dt.replace(tzinfo=timezone.utc)
                    mark_age_seconds = (now - mark_dt).total_seconds()
                except (TypeError, ValueError):
                    mark_age_seconds = float("inf")
                if (
                    not math.isfinite(mark_age_seconds)
                    or mark_age_seconds < 0
                    or mark_age_seconds > STALE_POSITION_MAX_MARK_AGE_SECONDS
                ):
                    logger.warning(
                        "dead-candle timeout deferred: market mark is stale",
                        extra={
                            "aitos_extra": {
                                "trade_id": trade.trade_id,
                                "symbol": trade.symbol,
                                "mark_age_seconds": (
                                    round(mark_age_seconds, 1)
                                    if math.isfinite(mark_age_seconds)
                                    else None
                                ),
                            }
                        },
                    )
                    continue

                entry_price = float(getattr(trade, "entry_price", 0.0) or 0.0)
                mae_price = getattr(trade, "mae_price", None)
                mfe_price = getattr(trade, "mfe_price", None)
                mfe_r = getattr(trade, "mfe_r", None)
                # Missing path telemetry is not proof of a flatline.
                if (
                    not math.isfinite(entry_price)
                    or entry_price <= 0
                    or not isinstance(mfe_r, (int, float))
                    or not math.isfinite(mfe_r)
                    or not isinstance(mae_price, (int, float))
                    or not math.isfinite(mae_price)
                    or not isinstance(mfe_price, (int, float))
                    or not math.isfinite(mfe_price)
                ):
                    logger.warning(
                        "dead-candle timeout deferred: excursion evidence unavailable",
                        extra={
                            "aitos_extra": {
                                "trade_id": trade.trade_id,
                                "symbol": trade.symbol,
                                "age_hours": round(age_hours, 1),
                            }
                        },
                    )
                    continue

                max_excursion_pct = (
                    max(float(mae_price), float(mfe_price)) / entry_price
                )
                current_deviation_pct = (
                    abs(float(last_price) - entry_price) / entry_price
                )
                progress_r = float(mfe_r)
                if (
                    max_excursion_pct > DEAD_CANDLE_ENTRY_BAND_PCT
                    or current_deviation_pct > DEAD_CANDLE_ENTRY_BAND_PCT
                    or progress_r >= DEAD_CANDLE_MAX_PROGRESS_R
                ):
                    continue

                await components.trade_lifecycle.close_trade(
                    trade.trade_id, float(last_price), "time_decay_scratch"
                )
                logger.warning(
                    "dead flatline position scratch-closed",
                    extra={
                        "aitos_extra": {
                            "trade_id": trade.trade_id,
                            "symbol": trade.symbol,
                            "age_hours": round(age_hours, 1),
                            "max_excursion_pct": round(max_excursion_pct * 100.0, 4),
                            "current_deviation_pct": round(
                                current_deviation_pct * 100.0, 4
                            ),
                            "mfe_r": round(progress_r, 4),
                        }
                    },
                )
        except Exception:
            logger.exception(
                "stale position check failed",
                extra={"aitos_extra": {"trade_id": trade.trade_id}},
            )


async def _cancel_task(task: asyncio.Task) -> None:
    if not task.done():
        task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    except Exception:
        logger.exception("background task failed before shutdown")


async def _shutdown_event_bus_if_unowned(event_bus, ownership) -> None:
    if not ownership["components"]:
        await event_bus.shutdown()


def _embedded_learning_worker_enabled() -> bool:
    """Enable the in-process learner only for explicit single-process deployments."""
    return os.getenv(
        "AITOS_EMBEDDED_LEARNING_WORKER_ENABLED", "false"
    ).strip().lower() in {"1", "true", "yes", "on"}


async def _stop_learning_worker(worker, task: asyncio.Task) -> None:
    worker.request_stop()
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        logger.warning("continual-learning worker task was cancelled during shutdown")
    except Exception:
        logger.exception("continual-learning worker exited with an error")
    await asyncio.to_thread(worker.shutdown)


async def _shutdown_agents(agents) -> None:
    for agent in reversed(agents):
        try:
            await agent.shutdown()
        except Exception:
            logger.exception(
                "failed to shut down auxiliary agent",
                extra={
                    "aitos_extra": {"agent_id": getattr(agent, "module_id", "unknown")}
                },
            )


async def _start_optional_hawkes_bootstrap(components):
    """Fit and OOS-gate per-symbol Hawkes filters before live event scoring.

    This lifecycle is opt-in and requires an explicit symbol allow-list. Models
    that fail convergence, stationarity, sample sufficiency or held-out
    Poisson-baseline comparison are not registered.
    """
    enabled = os.getenv("AITOS_HAWKES_ENABLED", "false").strip().lower()
    if enabled not in {"1", "true", "yes", "on"}:
        return ()

    symbols = tuple(
        symbol.strip().upper()
        for symbol in os.getenv("AITOS_HAWKES_SYMBOLS", "").split(",")
        if symbol.strip()
    )
    if not symbols:
        raise RuntimeError(
            "AITOS_HAWKES_ENABLED is true but AITOS_HAWKES_SYMBOLS is empty"
        )
    scanner = next(
        (
            module
            for module in components.all_modules()
            if getattr(module, "module_id", None) == "opportunity-scanner"
        ),
        None,
    )
    if scanner is None:
        raise RuntimeError("opportunity-scanner unavailable for Hawkes bootstrap")

    from aitos.statistics.hawkes_runtime import bootstrap_hawkes_models

    decay_grid = tuple(
        float(value)
        for value in os.getenv("AITOS_HAWKES_DECAY_GRID", "0.05,0.1,0.2,0.5,1.0").split(
            ","
        )
        if value.strip()
    )
    results = await bootstrap_hawkes_models(
        scanner._exchange,
        scanner._a_stat_bridge.engine,
        symbols,
        sample_limit=int(os.getenv("AITOS_HAWKES_SAMPLE_LIMIT", "1000")),
        min_events=int(os.getenv("AITOS_HAWKES_MIN_EVENTS", "200")),
        holdout_fraction=float(os.getenv("AITOS_HAWKES_HOLDOUT_FRACTION", "0.2")),
        min_mark_events=int(os.getenv("AITOS_HAWKES_MIN_MARK_EVENTS", "20")),
        min_oos_gain_per_event=float(
            os.getenv("AITOS_HAWKES_MIN_OOS_GAIN_PER_EVENT", "0")
        ),
        decay_grid=decay_grid,
        max_iterations=int(os.getenv("AITOS_HAWKES_MAX_ITERATIONS", "120")),
    )
    logger.info(
        "A-Stat Hawkes bootstrap completed",
        extra={
            "aitos_extra": {
                "results": [
                    {
                        "symbol": item.symbol,
                        "status": item.status,
                        "events": item.events,
                        "training_events": item.training_events,
                        "holdout_events": item.holdout_events,
                        "oos_gain_per_event": item.oos_gain_per_event,
                        "branching_ratio": item.branching_ratio,
                        "reason": item.reason,
                    }
                    for item in results
                ],
                "decision_policy": "telemetry_only_until_separate_strategy_approval",
            }
        },
    )
    return results


async def _start_optional_statistical_drift_monitor(
    components, market_repo, settings, cleanup: AsyncExitStack
):
    """Start fail-closed drift monitoring only when explicitly configured.

    The feature allow-list is deployment-owned because learning experience
    schemas differ between strategies. No feature or alert endpoint is guessed.
    """
    enabled = os.getenv("AITOS_STATISTICAL_DRIFT_ENABLED", "false").strip().lower()
    if enabled not in {"1", "true", "yes", "on"}:
        return None, None

    feature_names = tuple(
        name.strip()
        for name in os.getenv("AITOS_STATISTICAL_DRIFT_FEATURES", "").split(",")
        if name.strip()
    )
    if not feature_names:
        raise RuntimeError(
            "statistical drift is enabled but AITOS_STATISTICAL_DRIFT_FEATURES "
            "is empty; refusing to monitor an undefined feature schema"
        )

    import clickhouse_connect

    from aitos.learning.clickhouse_store import ClickHouseExperienceStore
    from aitos.statistics.governance_runtime import StatisticalGovernanceRuntime
    from aitos.statistics.production_drift import (
        ClickHouseDriftFeatureBatchProvider,
        LoggingDriftAlertSink,
        WebhookDriftAlertSink,
    )
    from aitos.statistics.registry import StatisticalModelRegistry

    # Use a dedicated synchronous client because the provider is executed on
    # the scheduler's worker task and must not block the paper event loop.
    client = await asyncio.to_thread(
        clickhouse_connect.get_client, **market_repo._conn_params
    )
    cleanup.callback(client.close)
    store = ClickHouseExperienceStore(client, database=settings.clickhouse.database)
    provider = ClickHouseDriftFeatureBatchProvider(
        store,
        feature_names=feature_names,
        min_observations=int(
            os.getenv("AITOS_STATISTICAL_DRIFT_MIN_OBSERVATIONS", "200")
        ),
        sources=tuple(
            source.strip()
            for source in os.getenv("AITOS_STATISTICAL_DRIFT_SOURCES", "paper").split(
                ","
            )
            if source.strip()
        ),
    )
    scanner = next(
        (
            module
            for module in components.all_modules()
            if getattr(module, "module_id", None) == "opportunity-scanner"
        ),
        None,
    )
    if scanner is None:
        raise RuntimeError("opportunity-scanner unavailable for A-Stat drift lifecycle")

    registry = StatisticalModelRegistry(
        get_model_data_dir() / "statistical_model_registry.sqlite3"
    )
    governance = StatisticalGovernanceRuntime(registry)
    webhook_url = os.getenv("AITOS_STATISTICAL_DRIFT_WEBHOOK_URL", "").strip()
    webhook_token = os.getenv("AITOS_STATISTICAL_DRIFT_WEBHOOK_TOKEN", "").strip()
    if bool(webhook_url) != bool(webhook_token):
        raise RuntimeError(
            "both AITOS_STATISTICAL_DRIFT_WEBHOOK_URL and "
            "AITOS_STATISTICAL_DRIFT_WEBHOOK_TOKEN must be configured together"
        )
    alert_sink = (
        WebhookDriftAlertSink(webhook_url, bearer_token=webhook_token)
        if webhook_url
        else LoggingDriftAlertSink()
    )
    interval_seconds = float(
        os.getenv("AITOS_STATISTICAL_DRIFT_INTERVAL_SECONDS", "300")
    )
    engine = scanner._a_stat_bridge.engine
    await engine.start_drift_monitor(
        governance,
        provider,
        interval_seconds=interval_seconds,
        alert_callback=alert_sink,
    )
    cleanup.push_async_callback(engine.stop_drift_monitor)
    logger.info(
        "A-Stat drift monitor started",
        extra={
            "aitos_extra": {
                "features": list(feature_names),
                "sources": list(provider.sources),
                "interval_seconds": interval_seconds,
                "min_observations": provider.min_observations,
                "alert_sink": "webhook" if webhook_url else "structured_log",
                "promotion_policy": "operator_approval_required",
            }
        },
    )
    return engine, client


async def _run_paper_trading(cleanup: AsyncExitStack) -> None:
    from aitos.intelligence.scanner_cpu import (
        shutdown_scanner_cpu_executor,
        warm_scanner_cpu_executor,
    )

    cleanup.push_async_callback(asyncio.to_thread, shutdown_scanner_cpu_executor)
    settings = get_settings()
    if settings.tuning.mode != "paper":
        raise RuntimeError(
            "Trading entrypoint/configuration mode mismatch: run_paper_trading.py requires AITOS_MODE=paper"
        )
    configure_logging(settings.log_level)
    redis_client = await connect_redis_with_retry(settings, logger=logger)
    cleanup.push_async_callback(redis_client.close)
    from aitos.eventbus.factory import create_event_bus

    event_bus = create_event_bus(
        {
            "backend": os.getenv("AITOS_EVENTBUS_BACKEND", "redis"),
            "runtime_mode": "paper",
        },
        redis_client=redis_client,
    )
    await event_bus.initialize({})
    event_bus_cleanup_owner = {"components": False}
    drift_engine = None
    cleanup.push_async_callback(
        _shutdown_event_bus_if_unowned, event_bus, event_bus_cleanup_owner
    )
    market_repo, journal_repo = await connect_clickhouse_repositories(
        settings, logger=logger
    )
    cleanup.push_async_callback(market_repo.shutdown)
    cleanup.push_async_callback(journal_repo.shutdown)
    graph_driver = await try_connect_neo4j(settings, logger=logger)
    if graph_driver is not None:
        cleanup.push_async_callback(graph_driver.close)
    exchange = BinanceFuturesAdapter(
        environment="testnet" if settings.binance.testnet else "mainnet"
    )
    cleanup.push_async_callback(exchange.close)
    symbols = await resolve_live_universe(
        exchange,
        core_symbols=settings.tuning.scanner.core_symbols,
        min_quote_volume_usd=settings.tuning.scanner.min_quote_volume_usd,
        min_trade_count=settings.tuning.scanner.min_trade_count,
        min_contract_age_days=settings.tuning.scanner.min_contract_age_days,
        dynamic_limit=settings.tuning.scanner.dynamic_universe_limit,
        universe_limit=settings.tuning.scanner.universe_limit,
        discovery_limit=settings.tuning.scanner.discovery_universe_limit,
        include_all_eligible=True,
    )
    logger.info(
        "resolved dynamic paper-trading universe",
        extra={"aitos_extra": {"symbol_count": len(symbols)}},
    )
    rl_scorer = DeepValueRLScorer()
    rl_scorer.load_state()
    outcome_classifier = TradeOutcomeClassifier()
    outcome_classifier.load_state()
    attention_path = str(get_model_data_dir() / "online_ml" / "attention_explainer.pkl")
    attention_explainer = load_attention_model(attention_path) or AttentionExplainer()
    world_intelligence_provider = None
    if os.getenv("AITOS_WORLD_INTELLIGENCE_SHADOW_ENABLED", "false").lower() in {
        "1",
        "true",
        "yes",
        "on",
    }:
        from aitos.world_intelligence.context import ClickHouseAssetSnapshotProvider
        from aitos.world_intelligence.storage import ClickHouseIntelligenceStore

        intelligence_store = ClickHouseIntelligenceStore(market_repo._client)
        await intelligence_store.ensure_schema()
        world_intelligence_provider = ClickHouseAssetSnapshotProvider(
            intelligence_store,
            lookback_hours=float(
                os.getenv("AITOS_WORLD_INTELLIGENCE_LOOKBACK_HOURS", "72")
            ),
            max_events=int(os.getenv("AITOS_WORLD_INTELLIGENCE_MAX_EVENTS", "5000")),
            cache_ttl_seconds=float(
                os.getenv("AITOS_WORLD_INTELLIGENCE_CACHE_TTL_SECONDS", "5")
            ),
        )
        logger.info("WIATS scanner evidence enabled in shadow-only mode")
    paper_scope = (
        os.getenv("AITOS_PAPER_ACCOUNT_SCOPE", "paper:default").strip()
        or "paper:default"
    )
    try:
        postgres_dsn = resolve_postgres_oms_dsn()
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    import asyncpg

    postgres_pool = await asyncpg.create_pool(
        dsn=postgres_dsn,
        min_size=1,
        max_size=5,
        command_timeout=10,
    )
    cleanup.push_async_callback(postgres_pool.close)
    await apply_postgres_migrations(postgres_pool)
    await verify_postgres_schema(postgres_pool)
    postgres_oms = PostgresCanonicalOMS(postgres_pool)
    writer_id = f"paper:{socket.gethostname()}:{os.getpid()}"
    current_generation = await postgres_oms.writer_generation(paper_scope)
    writer_fence = await postgres_oms.acquire_writer(
        paper_scope,
        writer_id,
        expected_generation=current_generation,
    )
    canonical_intents = PostgresCanonicalExecutionIntentStore(
        postgres_oms, writer_fence
    )
    raw_order_executor = SimulatedOrderExecutor(execution_scope=paper_scope)
    raw_order_executor.bind_postgres_intent_store(canonical_intents)
    intent_cache = await raw_order_executor.refresh_canonical_intent_cache()
    logger.info(
        "paper PostgreSQL execution-intent cache refreshed",
        extra={"aitos_extra": intent_cache},
    )
    paper_order_executor = IdempotentOrderExecutor(raw_order_executor)

    components = await build_system(
        event_bus=event_bus,
        exchange=exchange,
        order_executor=paper_order_executor,
        symbols=symbols,
        kline_timeframe=KLINE_TIMEFRAME,
        scanner_timeframe=KLINE_TIMEFRAME,
        market_data_repository=market_repo,
        journal_repository=journal_repo,
        graph_driver=graph_driver,
        risk_limits=None,
        rl_scorer=rl_scorer,
        outcome_classifier=outcome_classifier,
        attention_explainer=attention_explainer,
        min_score_threshold=PAPER_MIN_SCORE_THRESHOLD,
        enable_exit_intelligence=True,
        world_intelligence_provider=world_intelligence_provider,
    )
    event_bus_cleanup_owner["components"] = True
    cleanup.push_async_callback(shutdown_all, components)
    logger.info(
        "paper trading thresholds",
        extra={
            "aitos_extra": {
                "scanner_min_score_threshold": PAPER_MIN_SCORE_THRESHOLD,
                "kernel_min_confidence": components.kernel.fusion_min_confidence,
                "ai_threshold_relaxed": False,
            }
        },
    )
    state_store = DurableTradingStateStore(
        market_repo,
        account_scope=paper_scope,
        require_scoped_schema=True,
    )
    # Explicitly opted-in shadow mirror only: legacy recovery remains authoritative.
    from aitos.trading.paper_shadow_runtime import (
        MirroredPaperStateStore,
        configured_shadow,
    )

    shadow = configured_shadow(os.environ, getattr(market_repo, "_client", None))
    health_server = HealthServer(
        components.all_modules(),
        # The health endpoint is intentionally container/network reachable.
        # nosec B104 - binding all interfaces is required for the Docker health check.
        host="0.0.0.0",  # nosec B104
        port=HEALTH_SERVER_PORT,
        health_probe_port=HEALTH_PROBE_PORT,
        console_token=os.getenv("AITOS_CONSOLE_TOKEN"),
        console_state_store=state_store,
        console_runtime_mode="paper",
        console_projection_observer=shadow,
        initially_ready=False,
    )
    cleanup.push_async_callback(health_server.stop)
    await health_server.start()
    persistence_store = state_store
    if shadow is not None:
        cleanup.push_async_callback(shadow.stop)
        await shadow.start()
        persistence_store = MirroredPaperStateStore(state_store, shadow)
    trade_state_persistence = TradeStatePersistence(
        event_bus, components.trade_lifecycle, persistence_store
    )
    cleanup.push_async_callback(trade_state_persistence.shutdown)
    # Install the projection callback and bind the PostgreSQL authority before
    # starting Redis event subscriptions. Otherwise a close/update event can be
    # ACKed by the ClickHouse-only fallback during the startup race.
    components.trade_lifecycle._execution_state_writer = (
        trade_state_persistence.persist_execution_state
    )
    components.trade_lifecycle.bind_postgres_canonical_oms(postgres_oms, writer_fence)
    canonical_writer = components.trade_lifecycle._postgres_canonical_oms_writer
    # Create the ClickHouse projection schema before reading legacy state.
    await trade_state_persistence.initialize()
    legacy_restored_count = await trade_state_persistence.restore()

    async def read_projected_trade_state():
        projected_open = await state_store.load_open_trades()
        projected_closed = await state_store.load_closed_trades()
        return [*projected_open, *projected_closed]

    outbox_projector = PostgresOMSOutboxProjector(
        postgres_oms,
        canonical_writer,
        worker_id=writer_id,
        batch_size=100,
        lease_seconds=60,
        projection_reader=read_projected_trade_state,
    )
    startup_projection = await outbox_projector.run_once()
    if startup_projection["failed"]:
        raise RuntimeError(
            "paper canonical OMS projection recovery failed; startup remains blocked"
        )
    canonical_restore = await canonical_writer.restore_lifecycle(
        components.trade_lifecycle
    )
    if legacy_restored_count > 0 and canonical_restore["open"] == 0:
        raise RuntimeError(
            "paper startup blocked: ClickHouse has open legacy trades but PostgreSQL "
            "OMS restored none; import/restore the canonical OMS before projection repair"
        )
    restored_count = canonical_restore["open"]
    logger.warning(
        "canonical PostgreSQL OMS restored paper lifecycle state",
        extra={
            "aitos_extra": {
                "legacy_clickhouse_open_trades": legacy_restored_count,
                **canonical_restore,
            }
        },
    )
    projection_audit = await outbox_projector.audit_and_repair_scope()
    if projection_audit["after"].get("in_sync") is not True:
        raise RuntimeError(
            "canonical PostgreSQL OMS and ClickHouse paper projections are not in sync"
        )
    if projection_audit["repaired"]:
        logger.warning(
            "repaired paper ClickHouse projection drift from canonical PostgreSQL OMS",
            extra={
                "aitos_extra": {
                    "before": projection_audit["before"],
                    "rebuild": projection_audit["rebuild"],
                }
            },
        )
    order_recovery = (
        await components.trade_lifecycle._order_executor.reconcile_pending_orders()
    )
    logger.info(
        "paper PostgreSQL execution-intent reconciliation complete",
        extra={"aitos_extra": order_recovery},
    )
    if order_recovery["filled_unlinked"]:
        raise RuntimeError(
            "unlinked paper fills require operator reconciliation before new entries"
        )
    await canonical_intents.assert_ready()
    set_open_position_provider(components.trade_lifecycle.get_open_trades)
    install_protected_position_monitor()
    scanner_worker_pids = await warm_scanner_cpu_executor()
    logger.info(
        "scanner CPU worker pool warmed before market streams",
        extra={"aitos_extra": {"worker_pids": scanner_worker_pids}},
    )
    await initialize_all(components)
    # Canonical market streams only become active during initialize_all().
    # Reconcile subscriptions afterwards and verify the effective symbol sets.
    position_subscription_result = (
        await trade_state_persistence.resubscribe_restored_positions()
    )
    expected_position_symbols = [
        getattr(trade, "symbol", None)
        for trade in components.trade_lifecycle.get_open_trades()
    ]
    position_recovery_ready = restored_position_feeds_ready(
        restored_count,
        position_subscription_result,
        expected_position_symbols,
    )
    if not position_recovery_ready:
        logger.critical(
            "paper startup blocked: restored positions lack verified market-data feeds",
            extra={
                "aitos_extra": {
                    "restored_open_trades": restored_count,
                    "subscription_result": position_subscription_result,
                    "new_entries_allowed": False,
                }
            },
        )

    # Register AI Kernel agents for multi-agent consensus
    market_agent = MarketAgent(event_bus=event_bus)
    risk_agent = RiskAgent(event_bus=event_bus)
    portfolio_agent = PortfolioAgent(event_bus=event_bus)
    learning_agent = LearningAgent(event_bus=event_bus)

    agents = (market_agent, risk_agent, portfolio_agent, learning_agent)
    health_server.register_modules(agents)
    for agent in agents:
        cleanup.push_async_callback(agent.shutdown)
        await agent.initialize({})
        await components.kernel.register_agent(agent)
        logger.info(
            "registered AI agent",
            extra={
                "aitos_extra": {
                    "agent_id": agent.module_id,
                    "weight": agent.consensus_weight,
                }
            },
        )
    logger.info(
        "AI Kernel agents registered",
        extra={
            "aitos_extra": {"agents": components.kernel._world_state.registered_agents}
        },
    )

    market_os_persistence = MarketOSPersistence(event_bus, market_repo)
    cleanup.push_async_callback(market_os_persistence.shutdown)
    health_server.register_modules([market_os_persistence])
    await market_os_persistence.initialize({})
    experience_recorder = LearningExperienceRecorder(
        event_bus, market_repo, source="paper"
    )
    cleanup.push_async_callback(experience_recorder.shutdown)
    health_server.register_modules([experience_recorder])
    await experience_recorder.initialize({})
    await _start_optional_hawkes_bootstrap(components)
    drift_engine, _ = await _start_optional_statistical_drift_monitor(
        components, market_repo, settings, cleanup
    )
    stop_event = asyncio.Event()

    # Self-healing: periodically re-initialize modules that have died
    async def _self_heal_loop() -> None:
        while not stop_event.is_set():
            await asyncio.sleep(300)  # Check every 5 minutes
            for module in components.all_modules():
                try:
                    health = await module.health_check()
                    if health.status.value == "unhealthy":
                        logger.warning(
                            "self-healing: restarting unhealthy module",
                            extra={"aitos_extra": {"module": module.module_id}},
                        )
                        await module.initialize({})
                except Exception as exc:
                    logger.error(
                        "self-healing: failed to re-initialize module",
                        extra={
                            "aitos_extra": {
                                "module": getattr(module, "module_id", "unknown"),
                                "error": str(exc),
                            }
                        },
                    )
            await restart_unhealthy_modules(auxiliary_modules)

    agents = (market_agent, risk_agent, portfolio_agent, learning_agent)
    auxiliary_modules = [
        experience_recorder,
        market_os_persistence,
        *agents,
    ]

    heal_task = asyncio.create_task(_self_heal_loop())
    cleanup.push_async_callback(_cancel_task, heal_task)
    from aitos.config.settings import get_settings as _get_settings
    from aitos.intelligence.position_runtime import get_tracked_lifecycles
    from aitos.trading.price_safety_net import PositionPriceSafetyNet

    _settings = _get_settings()
    price_safety_net = PositionPriceSafetyNet(
        exchange,
        get_tracked_lifecycles,
        stale_symbol_blacklist=_settings.stale_symbol_blacklist,
    )
    cleanup.push_async_callback(price_safety_net.stop)
    price_safety_net.start()
    tracker = PaperPortfolioTracker(
        starting_equity_usd=STARTING_EQUITY_USD, state_store=state_store
    )
    await tracker.restore()
    logger.info(
        "paper portfolio ledger restored",
        extra={
            "aitos_extra": {
                "starting_equity_usd": STARTING_EQUITY_USD,
                "peak_equity_usd": tracker._peak_equity_usd,
                "closed_trades_restored": len(
                    components.trade_lifecycle.get_closed_trades()
                ),
            }
        },
    )
    if not position_recovery_ready:
        # Enter the managed finally path without running a scan cycle. This
        # shuts down already-started workers/modules while preventing new risk.
        stop_event.set()
    install_signal_handlers(stop_event)
    # Construct and start the blocking worker only after all other startup
    # wiring succeeds. This keeps its ClickHouse client and singleton lock
    # inside the managed main try/finally lifetime as well as its thread.
    learning_worker = None
    learning_task = None
    if _embedded_learning_worker_enabled():
        learning_worker = ContinualLearningWorker(
            host=settings.clickhouse.host,
            port=settings.clickhouse.port,
            user=settings.clickhouse.user,
            password=settings.clickhouse.password,
            database=settings.clickhouse.database,
        )
        learning_task = asyncio.create_task(
            asyncio.to_thread(learning_worker.run_forever)
        )
        learning_task.set_name("continual-learning-worker")
        cleanup.push_async_callback(
            _stop_learning_worker, learning_worker, learning_task
        )
    else:
        logger.info(
            "embedded continual-learning worker disabled; "
            "dedicated learning service owns training"
        )
    # Strict readiness opens only after durable state, subscriptions, portfolio
    # restore and worker wiring have completed.
    health_server.set_startup_ready(position_recovery_ready)
    # Startup succeeded; the existing runtime finally block now owns teardown.
    # If any earlier startup step raises, AsyncExitStack closes acquired resources.
    cleanup.pop_all()
    try:
        while not stop_event.is_set():
            try:
                submitted = await run_scan_and_trade_cycle(components, tracker)
                # Attempt circuit breaker recovery after each scan cycle so a
                # stale OPEN state doesn't block new entries forever. A
                # transient spike (API blip, stale data) can pause trading
                # until someone manually intervenes without this.
                recovered = await components.risk_engine.attempt_recovery()
                if recovered:
                    # Scan cycle succeeded while HALF_OPEN → confirm recovery
                    components.risk_engine.circuit_breaker.record_probe_result(
                        True, "scan cycle success"
                    )
                # These do blocking pickle.dump()+file-replace I/O. Run them
                # off the event loop -- a synchronous call here previously
                # stalled *all* concurrent async work (websocket recv,
                # event-bus consumption) for however long the disk write
                # took, and a stall past WS_PING_TIMEOUT_SECONDS could drop
                # the market-data connection entirely.
                await asyncio.to_thread(rl_scorer.save_state)
                await asyncio.to_thread(outcome_classifier.save_state)
                await asyncio.to_thread(
                    save_attention_model, attention_explainer, attention_path
                )
                logger.info(
                    "scan cycle complete",
                    extra={
                        "aitos_extra": {
                            "submitted": submitted,
                            "open_trades": len(
                                components.trade_lifecycle.get_open_trades()
                            ),
                            "closed_trades": len(
                                components.trade_lifecycle.get_closed_trades()
                            ),
                            "rl_samples": rl_scorer.n_samples_seen,
                            "ml_samples": outcome_classifier.n_samples_seen,
                            "attention_samples": attention_explainer.n_samples_seen,
                        }
                    },
                )

                # Close stale positions (holding > STALE_POSITION_MAX_HOURS)
                await _close_stale_positions(components)
                await tracker.persist_state(components.trade_lifecycle)
            except Exception as exc:
                logger.error("scan cycle failed: %s", exc)
            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=get_settings().tuning.scanner.refresh_interval_seconds,
                )
            except asyncio.TimeoutError:
                pass
    finally:
        try:
            if drift_engine is not None:
                try:
                    await drift_engine.stop_drift_monitor()
                except Exception:
                    logger.exception("A-Stat drift monitor shutdown failed")
            await _cancel_task(heal_task)
            # Let the worker finish its current ClickHouse batch before joining.
            if learning_worker is not None and learning_task is not None:
                await _stop_learning_worker(learning_worker, learning_task)
            await price_safety_net.stop()
            await _shutdown_agents(agents)
            await tracker.persist_state(components.trade_lifecycle)
            await asyncio.to_thread(rl_scorer.save_state)
            await asyncio.to_thread(outcome_classifier.save_state)
            await asyncio.to_thread(
                save_attention_model, attention_explainer, attention_path
            )
            await health_server.stop()
            await experience_recorder.shutdown()
            await market_os_persistence.shutdown()
            await trade_state_persistence.shutdown()
            if shadow is not None:
                await shadow.stop()
            await shutdown_all(components)
            await market_repo.shutdown()
            await journal_repo.shutdown()
            if graph_driver is not None:
                await graph_driver.close()
            await redis_client.close()

        finally:
            # Also drain the new worker if an earlier legacy teardown step fails.
            if shadow is not None:
                await shadow.stop()
        logger.info(
            "paper runtime shutdown complete",
            extra={"aitos_extra": {"shutdown_status": "complete"}},
        )


async def main() -> None:
    # Install receive-stage and live-state instrumentation before the exchange
    # adapter is constructed so the actual websocket connector is wrapped.
    from aitos.forensics.pipeline_stage_telemetry import install

    install()
    async with AsyncExitStack() as cleanup:
        await _run_paper_trading(cleanup)


if __name__ == "__main__":
    from aitos.forensics.runtime_callgraph import run_profiled

    run_profiled(
        main(),
        cpu_profile_path=os.getenv("AITOS_CPU_PROFILE_PATH"),
        callgraph_path=os.getenv("AITOS_RUNTIME_CALLGRAPH_PATH"),
    )
