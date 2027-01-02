"""HealthServer — a small aiohttp-based HTTP server exposing ``/health``
(JSON, one entry per module) and ``/metrics`` (Prometheus text format),
so a process supervisor (systemd, Kubernetes, a load balancer) or a
monitoring stack has something real to poll instead of just watching logs.

Also exposes ``/data-flow`` and ``/data-flow/{symbol}`` for end-to-end
market-data pipeline observability (Phase 2/3 of DATA_FLOW_OBSERVABILITY).

Deliberately minimal: no auth, no TLS, no histogram/summary metric types
— just per-module status and a handful of counters already sitting in
each module's ``health_check()`` output. Bind it to localhost or behind a
reverse proxy in any real deployment.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections import deque
from collections.abc import Iterable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from aiohttp import web

from aitos.core.contracts import AITOSModule, ModuleStatus
from aitos.logging_setup import get_logger

logger = get_logger("aitos.health_server")
HEALTH_REFRESH_INTERVAL_SECONDS = 5.0
HEALTH_CHECK_TIMEOUT_SECONDS = 2.0
HEALTH_SNAPSHOT_MAX_AGE_SECONDS = 15.0
METRICS_CACHE_TTL_SECONDS = 2.0


class HealthServer:
    def __init__(
        self,
        modules: Iterable[AITOSModule],
        host: str = "127.0.0.1",
        port: int = 8090,
        *,
        health_probe_port: int | None = None,
        console_token: str | None = None,
        console_state_store=None,
        console_runtime_mode: str = "unknown",
        console_projection_observer=None,
        console_account_observer=None,
        console_protection_observer=None,
        console_history_pages=None,
        initially_ready: bool = True,
    ) -> None:
        self._modules: list[AITOSModule] = list(modules)
        self._host = host
        self._port = port
        self._health_probe_port = (
            int(health_probe_port) if health_probe_port is not None else int(port) + 2
        )
        self._probe_server: ThreadingHTTPServer | None = None
        self._probe_thread: threading.Thread | None = None
        self._snapshot_lock = threading.RLock()
        self._rate_limiter = None
        self._console_token = console_token
        self._console_state_store = console_state_store
        self._console_runtime_mode = console_runtime_mode
        self._console_projection_observer = console_projection_observer
        self._console_account_observer = console_account_observer
        self._console_protection_observer = console_protection_observer
        self._console_history_pages = console_history_pages
        self._health_snapshot: list[dict[str, Any]] | None = None
        self._health_snapshot_at = 0.0
        self._startup_ready = bool(initially_ready)
        self._module_registry_revision = 0
        self._health_refresh_requested = asyncio.Event()
        if self._startup_ready:
            self._health_refresh_requested.set()
        self._rate_limiter_snapshot: dict[str, Any] = {}
        self._health_refresh_task: asyncio.Task | None = None
        # Warn on module degradation transitions (or once a minute while it
        # persists) instead of re-logging full details every sample.
        self._module_status_seen: dict[str, tuple[str, float]] = {}
        # Prometheus scrapes repeat the same expensive percentile sorts.
        # Serve a short-lived copy instead of rebuilding on every request.
        self._metrics_cache: dict[bool, tuple[float, str]] = {}
        self._event_loop_lag_samples_ms: deque[float] = deque(maxlen=2048)

    def set_rate_limiter(self, rate_limiter) -> None:
        """Attach the exchange rate limiter for health/metrics reporting."""
        self._rate_limiter = rate_limiter

    def register_modules(self, modules: Iterable[AITOSModule]) -> None:
        """Add modules and invalidate any in-flight health snapshot."""
        should_refresh = False
        with self._snapshot_lock:
            known = {
                getattr(module, "module_id", module.__class__.__name__)
                for module in self._modules
            }
            added = False
            for module in modules:
                module_id = getattr(module, "module_id", module.__class__.__name__)
                if module_id in known:
                    continue
                self._modules.append(module)
                known.add(module_id)
                added = True
            if added:
                self._module_registry_revision += 1
                self._health_snapshot = None
                self._health_snapshot_at = 0.0
                should_refresh = self._startup_ready
        if should_refresh:
            self._health_refresh_requested.set()

    def set_startup_ready(self, ready: bool) -> None:
        """Open readiness only after startup, then require a fresh health sample."""
        ready = bool(ready)
        with self._snapshot_lock:
            if self._startup_ready == ready:
                return
            self._startup_ready = ready
            self._module_registry_revision += 1
            self._health_snapshot = None
            self._health_snapshot_at = 0.0
        if ready:
            self._health_refresh_requested.set()

    async def _get_rate_limiter_status(self) -> dict[str, Any]:
        if self._rate_limiter is None:
            return {}
        try:
            snap = self._rate_limiter.snapshot()
            snap["_status"] = (
                "OK" if snap.get("tokens_remaining", 0) > 0 else "CRITICAL"
            )
            return snap
        except Exception:
            return {"_status": "ERROR"}

    async def start(self) -> None:
        logger.info(
            "starting health server",
            extra={
                "aitos_extra": {
                    "host": self._host,
                    "port": self._port,
                    "module_count": len(self._modules),
                }
            },
        )
        try:
            # Start the independent thread-backed probe first. It stays
            # responsive even if the application's event loop is blocked.
            self._start_probe_listener()
            app = self._build_app()
            self._runner = web.AppRunner(app)
            await self._runner.setup()
            site = web.TCPSite(self._runner, self._host, self._port)
            await site.start()
        except Exception:
            await self._stop_probe_listener()
            if self._runner is not None:
                await self._runner.cleanup()
                self._runner = None
            raise
        logger.info(
            "health server listening",
            extra={
                "aitos_extra": {
                    "host": self._host,
                    "port": self._port,
                    "independent_probe_port": self._health_probe_port,
                }
            },
        )

    def _build_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/live", self._handle_liveness)
        app.router.add_get("/health", self._handle_health)
        app.router.add_get("/ready", self._handle_health)
        app.router.add_get("/health/live", self._handle_liveness)
        app.router.add_get("/health/ready", self._handle_health)
        app.router.add_get("/metrics", self._handle_metrics)
        app.router.add_get("/data-flow", self._handle_data_flow)
        app.router.add_get("/data-flow/{symbol}", self._handle_data_flow_symbol)
        app.router.add_get("/position-lifecycle", self._handle_position_lifecycle)
        app.router.add_get(
            "/position-lifecycle/{position_id}", self._handle_position_lifecycle
        )
        app.on_startup.append(self._on_app_startup)
        app.on_cleanup.append(self._on_app_cleanup)
        if self._console_token is not None:
            from aitos.console_api import register_console_routes

            register_console_routes(
                app,
                self._modules,
                state_store=self._console_state_store,
                runtime_mode=self._console_runtime_mode,
                token=self._console_token,
                projection_observer=self._console_projection_observer,
                account_observer=self._console_account_observer,
                protection_observer=self._console_protection_observer,
                history_pages=self._console_history_pages,
            )
        return app

    def _start_probe_listener(self) -> None:
        owner = self

        class ProbeHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                path, _, query = self.path.partition("?")
                if path == "/live":
                    status = 200
                    payload = {"status": "alive"}
                    body = json.dumps(payload).encode("utf-8")
                    content_type = "application/json"
                elif path in {"/health", "/ready", "/health/ready"}:
                    status, payload = owner._health_probe_payload(
                        strict_readiness=path in {"/ready", "/health/ready"},
                        compact_market_data="compact=market-data" in query,
                    )
                    body = json.dumps(payload, default=str).encode("utf-8")
                    content_type = "application/json"
                elif path == "/metrics":
                    status = 200
                    body = owner._metrics_text(include_data_flow=False).encode("utf-8")
                    content_type = "text/plain; version=0.0.4; charset=utf-8"
                else:
                    status = 404
                    body = b'{"error":"not found"}'
                    content_type = "application/json"
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    return

            def log_message(self, _format: str, *_args: Any) -> None:
                return

        server = ThreadingHTTPServer(
            (self._host, self._health_probe_port), ProbeHandler
        )
        server.daemon_threads = True
        self._probe_server = server
        self._probe_thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.25},
            name="aitos-independent-health-probe",
            daemon=True,
        )
        self._probe_thread.start()

    async def _stop_probe_listener(self) -> None:
        server, self._probe_server = self._probe_server, None
        thread, self._probe_thread = self._probe_thread, None
        if server is not None:
            await asyncio.to_thread(server.shutdown)
            server.server_close()
        if thread is not None:
            await asyncio.to_thread(thread.join, 2.0)

    async def stop(self) -> None:
        await self._stop_probe_listener()
        if self._runner is not None:
            logger.info("stopping health server")
            await self._runner.cleanup()
            self._runner = None

    async def _handle_position_lifecycle(self, request: web.Request) -> web.Response:
        """Recent position lifecycle events for local dashboards and diagnostics."""
        try:
            from aitos.telemetry.position_lifecycle import snapshot_position_events

            raw_limit = request.query.get("limit", "200")
            try:
                limit = max(1, min(int(raw_limit), 1000))
            except (TypeError, ValueError):
                return web.json_response(
                    {"error": "limit must be an integer between 1 and 1000"},
                    status=400,
                )
            position_id = request.match_info.get("position_id")
            events = snapshot_position_events(position_id=position_id, limit=limit)
            latest_by_position: dict[str, dict[str, Any]] = {}
            for event in events:
                key = str(event.get("position_id") or event.get("trade_id") or "")
                if key:
                    latest_by_position[key] = event
            return web.json_response(
                {
                    "position_id": position_id,
                    "event_count": len(events),
                    "position_count": len(latest_by_position),
                    "retention_limit": 2000,
                    "events": events,
                    "positions": list(latest_by_position.values()),
                    "note": (
                        "Process-local recent events only; use structured logs "
                        "for durable history. Missing events do not imply HOLD."
                    ),
                }
            )
        except Exception as exc:
            logger.exception("position lifecycle telemetry handler failed")
            return web.json_response(
                {"error": str(exc), "error_type": type(exc).__name__},
                status=500,
            )

    async def _handle_data_flow(self, request: web.Request) -> web.Response:
        """Aggregate pipeline snapshot + pressure-point diagnosis."""
        try:
            from aitos.forensics.data_flow_debugger import (
                build_data_flow_report,
                render_text_report,
            )

            report = build_data_flow_report("")
            want_text = request.query.get("format", "").lower() in ("text", "txt")
            if want_text:
                return web.Response(
                    text=render_text_report(report),
                    content_type="text/plain",
                )
            return web.json_response(report)
        except Exception as exc:
            logger.exception("data-flow handler failed")
            return web.json_response(
                {"error": str(exc), "error_type": type(exc).__name__},
                status=500,
            )

    async def _handle_data_flow_symbol(self, request: web.Request) -> web.Response:
        """Per-symbol pipeline snapshot + pressure-point diagnosis."""
        symbol = str(request.match_info.get("symbol") or "").strip().upper()
        if not symbol:
            return web.json_response({"error": "symbol required"}, status=400)
        try:
            from aitos.forensics.data_flow_debugger import (
                build_data_flow_report,
                render_text_report,
            )

            report = build_data_flow_report(symbol)
            want_text = request.query.get("format", "").lower() in ("text", "txt")
            if want_text:
                return web.Response(
                    text=render_text_report(report),
                    content_type="text/plain",
                )
            return web.json_response(report)
        except Exception as exc:
            logger.exception("data-flow symbol handler failed")
            return web.json_response(
                {"error": str(exc), "error_type": type(exc).__name__},
                status=500,
            )

    def _append_data_flow_metrics(self, lines: list[str]) -> None:
        """Export aggregate stage rates/latencies for Grafana."""
        try:
            from aitos.forensics.data_flow_registry import get_data_flow_registry
            from aitos.forensics.data_flow_schema import PIPELINE_ORDER

            reg = get_data_flow_registry()
            cardinality = reg.cardinality_snapshot()
            for metric_name, description, key in (
                (
                    "aitos_data_flow_registry_bucket_count",
                    "Total in-memory stage-symbol buckets",
                    "bucket_count",
                ),
                (
                    "aitos_data_flow_registry_symbol_bucket_count",
                    "In-memory buckets keyed by a concrete symbol",
                    "symbol_bucket_count",
                ),
                (
                    "aitos_data_flow_registry_aggregate_bucket_count",
                    "Aggregate in-memory stage buckets",
                    "aggregate_bucket_count",
                ),
                (
                    "aitos_data_flow_registry_symbol_count",
                    "Unique symbols represented in the in-memory registry",
                    "symbol_count",
                ),
            ):
                lines.append(f"# HELP {metric_name} {description}")
                lines.append(f"# TYPE {metric_name} gauge")
                lines.append(f"{metric_name} {cardinality[key]}")
            lines.append(
                "# HELP aitos_data_flow_registry_stage_bucket_count "
                "In-memory stage-symbol buckets by pipeline stage"
            )
            lines.append("# TYPE aitos_data_flow_registry_stage_bucket_count gauge")
            for stage, count in cardinality["stage_bucket_counts"].items():
                lines.append(
                    f'aitos_data_flow_registry_stage_bucket_count{{stage="{stage}"}} {count}'
                )
            lines.append(
                "# HELP aitos_data_flow_input_rate Stage input events per second"
            )
            lines.append("# TYPE aitos_data_flow_input_rate gauge")
            lines.append(
                "# HELP aitos_data_flow_output_rate Stage output events per second"
            )
            lines.append("# TYPE aitos_data_flow_output_rate gauge")
            lines.append(
                "# HELP aitos_data_flow_latency_p99_ms Stage processing latency p99"
            )
            lines.append("# TYPE aitos_data_flow_latency_p99_ms gauge")
            lines.append(
                "# HELP aitos_data_flow_latency_p50_ms Stage processing latency p50"
            )
            lines.append("# TYPE aitos_data_flow_latency_p50_ms gauge")
            lines.append(
                "# HELP aitos_data_flow_latency_p95_ms Stage processing latency p95"
            )
            lines.append("# TYPE aitos_data_flow_latency_p95_ms gauge")
            lines.append(
                "# HELP aitos_data_flow_latency_sample_count "
                "Number of observed latency samples"
            )
            lines.append("# TYPE aitos_data_flow_latency_sample_count gauge")
            lines.append(
                "# HELP aitos_data_flow_oldest_event_age_ms Oldest queued event age"
            )
            lines.append("# TYPE aitos_data_flow_oldest_event_age_ms gauge")
            lines.append("# HELP aitos_data_flow_source_age_ms Latest source event age")
            lines.append("# TYPE aitos_data_flow_source_age_ms gauge")
            lines.append("# HELP aitos_data_flow_drop_count Dropped events")
            lines.append("# TYPE aitos_data_flow_drop_count gauge")
            lines.append("# HELP aitos_data_flow_error_count Processing errors")
            lines.append("# TYPE aitos_data_flow_error_count gauge")
            lines.append("# HELP aitos_data_flow_queue_depth Stage queue depth")
            lines.append("# TYPE aitos_data_flow_queue_depth gauge")
            lines.append(
                "# HELP aitos_data_flow_pressure Whether stage is under pressure (1/0)"
            )
            lines.append("# TYPE aitos_data_flow_pressure gauge")
            # Export percentiles only after observations exist. Zero is a valid
            # measured value and must not stand in for missing telemetry.
            for stage in PIPELINE_ORDER:
                snap = reg.snapshot_stage(stage, "")
                stage_label = snap.stage
                lines.append(
                    f'aitos_data_flow_input_rate{{stage="{stage_label}"}} '
                    f"{snap.input_rate}"
                )
                lines.append(
                    f'aitos_data_flow_output_rate{{stage="{stage_label}"}} '
                    f"{snap.output_rate}"
                )
                lines.append(
                    f'aitos_data_flow_latency_sample_count{{stage="{stage_label}"}} '
                    f"{snap.latency_sample_count}"
                )
                if snap.latency_p99_ms is not None:
                    lines.append(
                        f'aitos_data_flow_latency_p99_ms{{stage="{stage_label}"}} '
                        f"{snap.latency_p99_ms}"
                    )
                lines.append(
                    f'aitos_data_flow_queue_depth{{stage="{stage_label}"}} '
                    f"{snap.queue_depth}"
                )
                if snap.latency_p50_ms is not None:
                    lines.append(
                        f'aitos_data_flow_latency_p50_ms{{stage="{stage_label}"}} '
                        f"{snap.latency_p50_ms}"
                    )
                if snap.latency_p95_ms is not None:
                    lines.append(
                        f'aitos_data_flow_latency_p95_ms{{stage="{stage_label}"}} '
                        f"{snap.latency_p95_ms}"
                    )
                lines.append(
                    f'aitos_data_flow_oldest_event_age_ms{{stage="{stage_label}"}} '
                    f"{snap.oldest_event_age_ms or 0}"
                )
                lines.append(
                    f'aitos_data_flow_source_age_ms{{stage="{stage_label}"}} '
                    f"{snap.source_age_ms or 0}"
                )
                lines.append(
                    f'aitos_data_flow_drop_count{{stage="{stage_label}"}} '
                    f"{snap.drop_count}"
                )
                lines.append(
                    f'aitos_data_flow_error_count{{stage="{stage_label}"}} '
                    f"{snap.error_count}"
                )
                lines.append(
                    f'aitos_data_flow_pressure{{stage="{stage_label}"}} '
                    f"{1 if snap.pressure else 0}"
                )
            lines.append(
                "# HELP aitos_data_flow_issue_count Classified data-quality issues"
            )
            lines.append("# TYPE aitos_data_flow_issue_count gauge")
            for stage in PIPELINE_ORDER:
                snap = reg.snapshot_stage(stage, "")
                for issue, count in snap.issues.items():
                    safe_issue = issue.replace("\\", "\\\\").replace('"', '\\"')
                    lines.append(
                        f'aitos_data_flow_issue_count{{stage="{snap.stage}",issue="{safe_issue}"}} {count}'
                    )
            # Per-symbol freshness is intentionally limited to source-age gauges
            # to keep Prometheus cardinality bounded while exposing stale markets.
            lines.append(
                "# HELP aitos_data_flow_symbol_source_age_ms Latest observed source age per symbol"
            )
            lines.append("# TYPE aitos_data_flow_symbol_source_age_ms gauge")
            for symbol in reg.symbols():
                snap = reg.snapshot_stage("normalize", symbol)
                if snap.source_age_ms is not None:
                    safe_symbol = symbol.replace("\\", "\\\\").replace('"', '\\"')
                    lines.append(
                        f'aitos_data_flow_symbol_source_age_ms{{symbol="{safe_symbol}"}} '
                        f"{snap.source_age_ms}"
                    )
        except Exception:
            logger.exception("data-flow metrics export failed")

    async def _on_app_startup(self, app: web.Application) -> None:
        # Never block the HTTP listener on dependency sampling. The independent
        # /live listener is already available; /ready stays fail-closed until
        # the background loop publishes a fresh snapshot.
        self._health_refresh_task = asyncio.create_task(
            self._health_refresh_loop(), name="aitos-health-refresh"
        )
        self._event_loop_lag_task = asyncio.create_task(
            self._event_loop_lag_loop(), name="aitos-event-loop-lag-sampler"
        )
        await asyncio.sleep(0)

    async def _on_app_cleanup(self, app: web.Application) -> None:
        for attr in ("_health_refresh_task", "_event_loop_lag_task"):
            task = getattr(self, attr, None)
            setattr(self, attr, None)
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def _event_loop_lag_loop(self) -> None:
        """Sample main-loop scheduling delay at 50ms intervals (bounded memory)."""
        loop = asyncio.get_running_loop()
        interval = 0.05
        deadline = loop.time() + interval
        while True:
            await asyncio.sleep(max(0.0, deadline - loop.time()))
            now = loop.time()
            self._event_loop_lag_samples_ms.append(max(0.0, (now - deadline) * 1000.0))
            deadline = now + interval

    def _event_loop_lag_summary(self) -> dict[str, float | int | None]:
        samples = sorted(self._event_loop_lag_samples_ms)
        if not samples:
            return {
                "count": 0,
                "p50_ms": None,
                "p95_ms": None,
                "p99_ms": None,
                "max_ms": None,
            }

        def percentile(fraction: float) -> float:
            return round(
                samples[
                    min(len(samples) - 1, int((len(samples) - 1) * fraction + 0.5))
                ],
                3,
            )

        return {
            "count": len(samples),
            "p50_ms": percentile(0.50),
            "p95_ms": percentile(0.95),
            "p99_ms": percentile(0.99),
            "max_ms": round(samples[-1], 3),
        }

    async def _health_refresh_loop(self) -> None:
        while True:
            try:
                try:
                    await asyncio.wait_for(
                        self._health_refresh_requested.wait(),
                        timeout=HEALTH_REFRESH_INTERVAL_SECONDS,
                    )
                except asyncio.TimeoutError:
                    pass
                self._health_refresh_requested.clear()
                with self._snapshot_lock:
                    startup_ready = self._startup_ready
                if not startup_ready:
                    continue
                await self._refresh_health_snapshot()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("background health snapshot refresh failed")

    async def _sample_module_health(self, module: AITOSModule) -> dict[str, Any]:
        module_id = getattr(module, "module_id", module.__class__.__name__)
        started = time.perf_counter()
        try:
            health = await asyncio.wait_for(
                module.health_check(), timeout=HEALTH_CHECK_TIMEOUT_SECONDS
            )
            item = {
                "module_id": health.module_id,
                "status": health.status.value,
                "latency_ms": health.latency_ms,
                "last_event_time": health.last_event_time,
                "details": health.details,
            }
            # Health is sampled every few seconds for every module. Logging
            # the full details payload at INFO serialized large scanner/event
            # state to stdout on the trading loop; routine samples stay at
            # DEBUG and WARNING fires on a degradation transition, then at
            # most once a minute while the degradation persists.
            status_value = health.status.value
            now_monotonic = time.monotonic()
            previous = self._module_status_seen.get(module_id)
            self._module_status_seen[module_id] = (status_value, now_monotonic)
            should_warn = health.status != ModuleStatus.HEALTHY and (
                previous is None
                or previous[0] != status_value
                or now_monotonic - previous[1] >= 60.0
            )
            if should_warn:
                logger.warning(
                    "module health sampled",
                    extra={
                        "aitos_extra": {
                            "module": health.module_id,
                            "status": status_value,
                            "latency_ms": health.latency_ms,
                            "details": health.details,
                        }
                    },
                )
            else:
                logger.debug(
                    "module health sampled",
                    extra={
                        "aitos_extra": {
                            "module": health.module_id,
                            "status": status_value,
                            "latency_ms": health.latency_ms,
                        }
                    },
                )
            return item
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            logger.warning(
                "module health sample failed",
                extra={
                    "aitos_extra": {
                        "module": module_id,
                        "error_type": type(exc).__name__,
                        "latency_ms": round(elapsed_ms, 3),
                    }
                },
            )
            return {
                "module_id": module_id,
                "status": ModuleStatus.UNHEALTHY.value,
                "latency_ms": round(elapsed_ms, 3),
                "last_event_time": None,
                "details": {
                    "error": str(exc)[:300],
                    "error_type": type(exc).__name__,
                },
            }

    async def _refresh_health_snapshot(self) -> None:
        with self._snapshot_lock:
            if not self._startup_ready:
                return
            modules = tuple(self._modules)
            registry_revision = self._module_registry_revision
        results = await asyncio.gather(
            *(self._sample_module_health(module) for module in modules)
        )
        rate_limiter_snapshot = await self._get_rate_limiter_status()
        with self._snapshot_lock:
            if (
                not self._startup_ready
                or registry_revision != self._module_registry_revision
            ):
                return
            self._rate_limiter_snapshot = rate_limiter_snapshot
            self._health_snapshot = list(results)
            self._health_snapshot_at = time.monotonic()

    def _health_snapshot_age(self) -> float:
        with self._snapshot_lock:
            if self._health_snapshot is None or self._health_snapshot_at <= 0:
                return float("inf")
            return max(0.0, time.monotonic() - self._health_snapshot_at)

    @staticmethod
    def _compact_market_data_modules(
        results: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Return only bounded market-data evidence needed by runtime acceptance.

        Full scanner health details can contain large candidate/funnel histories.
        The compact probe keeps the same cached evidence for ingestion, event-bus
        and analytics persistence without serializing unrelated module state.
        """
        allowed_details = {
            "data-ingestion-service": {
                "canonical_market_data",
                "canonical_persistence",
            },
            "event-bus": {
                "market_data_e2e",
                "runtime_contention",
                "publisher",
            },
            "market-os-persistence": {"table_write_latency"},
        }
        compact: list[dict[str, Any]] = []
        for item in results:
            module_id = str(item.get("module_id") or "")
            selected = allowed_details.get(module_id)
            if selected is None:
                continue
            details = item.get("details", {})
            details = details if isinstance(details, dict) else {}
            compact_details = {key: details[key] for key in selected if key in details}
            e2e = compact_details.get("market_data_e2e")
            if isinstance(e2e, dict):
                traces = e2e.get("recent_traces")
                if isinstance(traces, list):
                    e2e = dict(e2e)
                    e2e["recent_traces"] = traces[-200:]
                    compact_details["market_data_e2e"] = e2e
            compact.append(
                {
                    "module_id": module_id,
                    "status": item.get("status"),
                    "latency_ms": item.get("latency_ms"),
                    "last_event_time": item.get("last_event_time"),
                    "details": compact_details,
                }
            )
        return compact

    def _health_probe_payload(
        self,
        *,
        strict_readiness: bool,
        compact_market_data: bool = False,
    ) -> tuple[int, dict[str, Any]]:
        with self._snapshot_lock:
            all_results = list(self._health_snapshot or [])
            snapshot_exists = self._health_snapshot is not None
            snapshot_at = self._health_snapshot_at
            startup_ready = self._startup_ready
        results = (
            self._compact_market_data_modules(all_results)
            if compact_market_data
            else all_results
        )
        age = (
            max(0.0, time.monotonic() - snapshot_at)
            if snapshot_exists and snapshot_at > 0
            else float("inf")
        )
        stale = age > HEALTH_SNAPSHOT_MAX_AGE_SECONDS
        # Probe status remains based on every module even when the response
        # body is compacted for the market-data acceptance consumer.
        has_unhealthy = any(
            item["status"] == ModuleStatus.UNHEALTHY.value for item in all_results
        )
        has_degraded = any(
            item["status"] == ModuleStatus.DEGRADED.value for item in all_results
        )
        if (
            stale
            or has_unhealthy
            or (
                strict_readiness
                and (has_degraded or not snapshot_exists or not startup_ready)
            )
        ):
            payload_status, status_code = "degraded", 503
        elif has_degraded:
            payload_status, status_code = "degraded", 200
        else:
            payload_status, status_code = "healthy", 200
        return status_code, {
            "status": payload_status,
            "modules": results,
            "snapshot_age_seconds": round(age, 3) if age != float("inf") else None,
            "snapshot_stale": stale,
            "startup_ready": startup_ready,
            "readiness_summary": self._readiness_summary(
                all_results, startup_ready=startup_ready
            ),
        }

    def _readiness_summary(
        self, results: list[dict[str, Any]], *, startup_ready: bool
    ) -> dict[str, Any]:
        """Compact, dependency-aware operational view for probes and dashboards."""
        by_id = {
            str(item.get("module_id")): item
            for item in results
            if isinstance(item, dict)
        }
        details_of = lambda name: by_id.get(name, {}).get("details") or {}

        def gate_stats(stage: str) -> dict[str, Any] | None:
            funnel = details_of("opportunity-scanner").get("directional_funnel") or {}
            return (funnel.get("stages") or {}).get(stage)

        event_bus = details_of("event-bus")
        canonical = details_of("data-ingestion-service").get(
            "canonical_market_data", {}
        )
        scanner = details_of("opportunity-scanner")
        lifecycle = details_of("trade-lifecycle")
        consumer = event_bus.get("consumer") or {}
        event_loop = (event_bus.get("market_data_e2e") or {}).get("event_loop") or {}
        transport = canonical.get("transport") or {}
        health = canonical.get("health") or {}
        scan_runtime = scanner.get("scan_runtime") or {}
        return {
            "startup_ready": bool(startup_ready),
            "unhealthy_modules": [
                item["module_id"]
                for item in results
                if item.get("status") == ModuleStatus.UNHEALTHY.value
            ],
            "degraded_modules": [
                item["module_id"]
                for item in results
                if item.get("status") == ModuleStatus.DEGRADED.value
            ],
            "dependencies": {
                "postgres": by_id.get("decision-journal-repository", {}).get("status"),
                "redis": (
                    "healthy"
                    if (event_bus.get("redis_persistence") or {}).get("error") is False
                    else "degraded"
                ),
                "clickhouse": by_id.get("market-os-persistence", {}).get("status"),
                "neo4j": by_id.get("knowledge-graph-writer", {}).get("status"),
            },
            "event_loop_max_lag_ms": event_loop.get("max_lag_ms"),
            "event_loop_lag_ms": self._event_loop_lag_summary(),
            "redis_consumer_read_p95_ms": (consumer.get("read_latency") or {}).get(
                "p95"
            ),
            "redis_publish_total_p95_ms": (
                (event_bus.get("publisher") or {}).get("total_latency") or {}
            ).get("p95"),
            "websocket_connected": bool(transport.get("connected")),
            "websocket_degraded": bool(health.get("degraded")),
            "websocket_stale_event_ratio_60s": health.get("stale_event_ratio_60s"),
            "live_book_symbols": scanner.get("live_book_symbols") or [],
            "fresh_live_book_symbols": scanner.get("fresh_live_book_symbols") or [],
            "stale_live_book_symbols": scanner.get("stale_live_book_symbols") or [],
            "missing_live_book_symbols_count": scanner.get(
                "missing_live_book_symbols_count"
            ),
            "scanner_symbol_p95_ms": (scan_runtime.get("symbol_execution") or {}).get(
                "p95_ms"
            ),
            "scanner_timeouts": scan_runtime.get("timeouts"),
            "capital_gate": gate_stats("capital_gate"),
            "risk_gate": gate_stats("risk_gate"),
            "execution_queue": {
                "funnel_queue_depth": (
                    (scanner.get("background_work") or {})
                    .get("funnel_persistence", {})
                    .get("queue_depth")
                ),
                "unresolved_execution": lifecycle.get("unresolved_execution"),
                "execution_faults": lifecycle.get("execution_faults"),
                "open_trades": lifecycle.get("open_trades"),
                "closed_trades": lifecycle.get("closed_trades"),
            },
        }

    async def _handle_liveness(self, _request: web.Request) -> web.Response:
        """Report process responsiveness without coupling liveness to dependencies."""
        return web.json_response({"status": "alive"})

    async def _handle_health(self, request: web.Request) -> web.Response:
        status_code, payload = self._health_probe_payload(
            strict_readiness=request.path in {"/ready", "/health/ready"},
            compact_market_data=request.query.get("compact") == "market-data",
        )
        logger.debug(
            "cached health snapshot served",
            extra={
                "aitos_extra": {
                    "path": str(request.path),
                    "status": payload["status"],
                    "module_count": len(payload["modules"]),
                    "snapshot_age_seconds": payload["snapshot_age_seconds"],
                    "snapshot_stale": payload["snapshot_stale"],
                    "http_status": status_code,
                }
            },
        )
        return web.json_response(payload, status=status_code)

    def _metrics_text(self, *, include_data_flow: bool) -> str:
        with self._snapshot_lock:
            results = list(self._health_snapshot or [])
            rl_status = dict(self._rate_limiter_snapshot)
            snapshot_exists = self._health_snapshot is not None
            snapshot_at = self._health_snapshot_at
        age = (
            max(0.0, time.monotonic() - snapshot_at)
            if snapshot_exists and snapshot_at > 0
            else float("inf")
        )
        lines = [
            "# HELP aitos_module_healthy Whether a module reports healthy (1) or not (0)",
            "# TYPE aitos_module_healthy gauge",
        ]
        if rl_status:
            lines.extend(
                [
                    "# HELP aitos_rate_limiter_tokens Remaining tokens in the bucket",
                    "# TYPE aitos_rate_limiter_tokens gauge",
                    f'aitos_rate_limiter_tokens {rl_status.get("tokens_remaining", 0)}',
                    "# HELP aitos_rate_limiter_acquire_count Total acquires",
                    "# TYPE aitos_rate_limiter_acquire_count counter",
                    f'aitos_rate_limiter_acquire_count {rl_status.get("acquire_count", 0)}',
                    "# HELP aitos_rate_limiter_wait_count Total waits",
                    "# TYPE aitos_rate_limiter_wait_count counter",
                    f'aitos_rate_limiter_wait_count {rl_status.get("wait_count", 0)}',
                    "# HELP aitos_rate_limiter_slow_wait_count Total slow waits (>100ms)",
                    "# TYPE aitos_rate_limiter_slow_wait_count counter",
                    f'aitos_rate_limiter_slow_wait_count {rl_status.get("slow_wait_count", 0)}',
                    f'aitos_rate_limiter_status {1 if rl_status.get("_status") == "OK" else 0}',
                ]
            )
        for health in results:
            module_id = str(health["module_id"])
            value = 1 if health["status"] == ModuleStatus.HEALTHY.value else 0
            lines.append(f'aitos_module_healthy{{module="{module_id}"}} {value}')
            details = health.get("details", {})
            if isinstance(details, dict):
                for key, val in details.items():
                    if isinstance(val, (int, float)) and not isinstance(val, bool):
                        metric_name = f"aitos_{module_id.replace('-', '_')}_{key}"
                        lines.append(f"# TYPE {metric_name} gauge")
                        lines.append(f"{metric_name} {val}")
        lines.extend(
            [
                "# HELP aitos_health_snapshot_age_seconds Age of the cached module health snapshot",
                "# TYPE aitos_health_snapshot_age_seconds gauge",
                f"aitos_health_snapshot_age_seconds {age if age != float('inf') else -1}",
                "# HELP aitos_health_snapshot_stale Whether the health snapshot is stale",
                "# TYPE aitos_health_snapshot_stale gauge",
                f"aitos_health_snapshot_stale {1 if age > HEALTH_SNAPSHOT_MAX_AGE_SECONDS else 0}",
            ]
        )
        lag = self._event_loop_lag_summary()
        lines.extend(
            [
                "# HELP aitos_event_loop_lag_p95_ms Main asyncio loop p95 scheduling lag",
                "# TYPE aitos_event_loop_lag_p95_ms gauge",
                f"aitos_event_loop_lag_p95_ms {lag['p95_ms'] if lag['p95_ms'] is not None else -1}",
                "# HELP aitos_event_loop_lag_max_ms Main asyncio loop max scheduling lag",
                "# TYPE aitos_event_loop_lag_max_ms gauge",
                f"aitos_event_loop_lag_max_ms {lag['max_ms'] if lag['max_ms'] is not None else -1}",
            ]
        )
        if include_data_flow:
            self._append_data_flow_metrics(lines)
        return "\n".join(lines) + "\n"

    async def _handle_metrics(self, request: web.Request) -> web.Response:
        now = time.monotonic()
        with self._snapshot_lock:
            cached = self._metrics_cache.get(True)
            if cached is not None and now - cached[0] < METRICS_CACHE_TTL_SECONDS:
                return web.Response(text=cached[1], content_type="text/plain")
        text = self._metrics_text(include_data_flow=True)
        with self._snapshot_lock:
            self._metrics_cache[True] = (now, text)
        return web.Response(text=text, content_type="text/plain")
