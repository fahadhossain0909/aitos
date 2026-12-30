import asyncio

import pytest
from aiohttp.test_utils import TestClient, TestServer

from aitos.core.contracts import (
    AITOSModule,
    Event,
    HealthStatus,
    ModuleStatus,
)
from aitos.health_server import HealthServer


async def wait_for_health_snapshot(server):
    if not server._startup_ready:
        return
    for _ in range(50):
        if server._health_snapshot is not None:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("health snapshot was not refreshed")


class FakeModule(AITOSModule):
    def __init__(self, module_id: str, status: ModuleStatus, details=None):
        self._id = module_id
        self._status = status
        self._details = details or {}
        self.health_checks = 0

    @property
    def module_id(self) -> str:
        return self._id

    @property
    def version(self) -> str:
        return "1.0.0"

    async def initialize(self, config):
        pass

    async def health_check(self) -> HealthStatus:
        self.health_checks += 1
        return HealthStatus(
            module_id=self._id,
            status=self._status,
            latency_ms=1.5,
            last_event_time=None,
            details=self._details,
        )

    async def shutdown(self, grace_period_seconds: float = 30.0):
        pass

    async def emit_events(self):
        return
        yield  # pragma: no cover

    async def handle_event(self, event: Event):
        return None


@pytest.mark.asyncio
async def test_health_endpoint_returns_200_when_all_healthy():
    modules = [
        FakeModule("mod-a", ModuleStatus.HEALTHY),
        FakeModule("mod-b", ModuleStatus.HEALTHY),
    ]
    server = HealthServer(modules)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    resp = await client.get("/health")
    body = await resp.json()

    assert resp.status == 200
    assert body["status"] == "healthy"
    assert len(body["modules"]) == 2

    await client.close()


@pytest.mark.asyncio
async def test_health_endpoint_returns_503_when_any_module_unhealthy():
    modules = [
        FakeModule("mod-a", ModuleStatus.HEALTHY),
        FakeModule("mod-b", ModuleStatus.UNHEALTHY),
    ]
    server = HealthServer(modules)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    resp = await client.get("/health")
    body = await resp.json()

    assert resp.status == 503
    assert body["status"] == "degraded"

    await client.close()


@pytest.mark.asyncio
async def test_health_endpoint_returns_200_when_only_degraded():
    """Soft DEGRADED must not hard-fail probes; only UNHEALTHY is 503."""
    modules = [
        FakeModule("mod-a", ModuleStatus.HEALTHY),
        FakeModule("mod-b", ModuleStatus.DEGRADED),
    ]
    server = HealthServer(modules)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    resp = await client.get("/health")
    body = await resp.json()

    assert resp.status == 200
    assert body["status"] == "degraded"

    await client.close()


@pytest.mark.asyncio
async def test_readiness_endpoint_returns_503_when_any_module_is_degraded():
    """Readiness is strict while diagnostic health preserves soft-degraded HTTP 200."""
    modules = [
        FakeModule("mod-a", ModuleStatus.HEALTHY),
        FakeModule("market-os-persistence", ModuleStatus.DEGRADED),
    ]
    server = HealthServer(modules)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    health = await client.get("/health")
    health_body = await health.json()
    readiness = await client.get("/ready")
    readiness_body = await readiness.json()

    assert health.status == 200
    assert health_body["status"] == "degraded"
    assert readiness.status == 503
    assert readiness_body["status"] == "degraded"
    assert any(
        module["module_id"] == "market-os-persistence"
        and module["status"] == "degraded"
        for module in readiness_body["modules"]
    )

    await client.close()


@pytest.mark.asyncio
async def test_health_endpoint_includes_module_details():
    modules = [FakeModule("mod-a", ModuleStatus.HEALTHY, details={"trades_open": 3})]
    server = HealthServer(modules)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    resp = await client.get("/health")
    body = await resp.json()

    assert body["modules"][0]["details"]["trades_open"] == 3

    await client.close()


@pytest.mark.asyncio
async def test_metrics_endpoint_returns_prometheus_text_format():
    modules = [
        FakeModule(
            "mod-a", ModuleStatus.HEALTHY, details={"trades_open": 3, "errors": 0}
        )
    ]
    server = HealthServer(modules)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    resp = await client.get("/metrics")
    text = await resp.text()

    assert resp.content_type == "text/plain"
    assert 'aitos_module_healthy{module="mod-a"} 1' in text
    assert "aitos_mod_a_trades_open 3" in text

    await client.close()


@pytest.mark.asyncio
async def test_metrics_endpoint_marks_unhealthy_module_as_zero():
    modules = [FakeModule("mod-a", ModuleStatus.UNHEALTHY)]
    server = HealthServer(modules)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    resp = await client.get("/metrics")
    text = await resp.text()

    assert 'aitos_module_healthy{module="mod-a"} 0' in text

    await client.close()


@pytest.mark.asyncio
async def test_start_and_stop_binds_and_releases_a_real_port():
    import aiohttp

    modules = [FakeModule("mod-a", ModuleStatus.HEALTHY)]
    server = HealthServer(modules, host="127.0.0.1", port=18099)
    await server.start()

    async with aiohttp.ClientSession() as session:
        async with session.get("http://127.0.0.1:18099/health") as resp:
            assert resp.status == 200

    await server.stop()


@pytest.mark.asyncio
async def test_independent_probe_listener_serves_while_main_loop_is_blocked():
    import concurrent.futures
    import json
    import time
    import urllib.request

    server = HealthServer(
        [FakeModule("mod-a", ModuleStatus.HEALTHY)],
        host="127.0.0.1",
        port=18120,
        health_probe_port=18122,
    )
    await server.start()

    def request_probe():
        with urllib.request.urlopen(
            "http://127.0.0.1:18122/live", timeout=2
        ) as response:
            return response.status, json.loads(response.read())

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        request = pool.submit(request_probe)
        time.sleep(0.15)
        status, payload = request.result(timeout=2)

    assert status == 200
    assert payload == {"status": "alive"}
    await server.stop()


@pytest.mark.asyncio
async def test_health_and_metrics_probes_reuse_background_snapshot():
    module = FakeModule("mod-a", ModuleStatus.HEALTHY, details={"trades_open": 3})
    server = HealthServer([module])
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    for _ in range(10):
        if module.health_checks:
            break
        await asyncio.sleep(0.01)

    assert module.health_checks == 1
    for _ in range(3):
        health = await client.get("/health")
        metrics = await client.get("/metrics")
        assert health.status == 200
        assert metrics.status == 200
        await health.read()
        await metrics.read()

    assert module.health_checks == 1
    await client.close()


@pytest.mark.asyncio
async def test_compact_market_data_health_probe_omits_large_unrelated_module_details():
    modules = [
        FakeModule(
            "data-ingestion-service",
            ModuleStatus.HEALTHY,
            details={
                "canonical_market_data": {"health": {"received_events": 100}},
                "canonical_persistence": {"batch_write": {"p95_ms": 10}},
                "unrelated_large_detail": {"payload": "x" * 100_000},
            },
        ),
        FakeModule(
            "event-bus",
            ModuleStatus.HEALTHY,
            details={
                "market_data_e2e": {
                    "event_loop": {"max_lag_ms": 10},
                    "recent_traces": [
                        {"topic": "market.trade", "latency_ms": i} for i in range(250)
                    ],
                },
                "runtime_contention": {"event_loop": {"p95_ms": 5}},
                "publisher": {"total_latency": {"p95_ms": 10}},
                "unrelated_large_detail": {"payload": "x" * 100_000},
            },
        ),
        FakeModule(
            "market-os-persistence",
            ModuleStatus.HEALTHY,
            details={"table_write_latency": {"live_analytics_events": {"p95_ms": 10}}},
        ),
        FakeModule(
            "opportunity-scanner",
            ModuleStatus.UNHEALTHY,
            details={"directional_funnel": {"payload": "x" * 100_000}},
        ),
    ]
    server = HealthServer(modules)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    response = await client.get("/health?compact=market-data")
    payload = await response.json()

    assert response.status == 503
    assert {item["module_id"] for item in payload["modules"]} == {
        "data-ingestion-service",
        "event-bus",
        "market-os-persistence",
    }
    ingestion = next(
        item
        for item in payload["modules"]
        if item["module_id"] == "data-ingestion-service"
    )
    assert "canonical_market_data" in ingestion["details"]
    assert "unrelated_large_detail" not in ingestion["details"]
    event_bus = next(
        item for item in payload["modules"] if item["module_id"] == "event-bus"
    )
    assert len(event_bus["details"]["market_data_e2e"]["recent_traces"]) == 200

    await client.close()


@pytest.mark.asyncio
async def test_independent_probe_listener_serves_compact_market_data_health():
    import asyncio
    import json
    import time
    import urllib.request

    server = HealthServer([], health_probe_port=0)
    server._health_snapshot = [
        {
            "module_id": "data-ingestion-service",
            "status": ModuleStatus.HEALTHY.value,
            "details": {"canonical_market_data": {"health": {"received_events": 1}}},
        },
        {
            "module_id": "opportunity-scanner",
            "status": ModuleStatus.HEALTHY.value,
            "details": {"directional_funnel": {"payload": "x" * 100_000}},
        },
    ]
    server._health_snapshot_at = time.monotonic()
    server._start_probe_listener()
    port = server._probe_server.server_address[1]

    def fetch_probe():
        with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/health?compact=market-data", timeout=2
        ) as response:
            return response.status, json.loads(response.read())

    try:
        status, payload = await asyncio.to_thread(fetch_probe)
    finally:
        await server._stop_probe_listener()

    assert status == 200
    assert [item["module_id"] for item in payload["modules"]] == [
        "data-ingestion-service"
    ]
    assert "directional_funnel" not in payload["modules"][0]["details"]


@pytest.mark.asyncio
async def test_liveness_endpoint_stays_alive_when_a_module_is_unhealthy():
    server = HealthServer([FakeModule("redis", ModuleStatus.UNHEALTHY)])
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()

    response = await client.get("/live")
    payload = await response.json()

    assert response.status == 200
    assert payload == {"status": "alive"}

    await client.close()


@pytest.mark.asyncio
async def test_independent_probe_listener_liveness_ignores_degraded_readiness():
    import asyncio
    import json
    import urllib.request

    server = HealthServer([], health_probe_port=0)
    server._health_snapshot = [
        {
            "module_id": "market-data",
            "status": ModuleStatus.DEGRADED.value,
            "details": {},
        }
    ]
    server._health_snapshot_at = 0.0
    server._start_probe_listener()
    port = server._probe_server.server_address[1]

    def fetch_liveness():
        with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/live", timeout=2
        ) as response:
            return response.status, json.loads(response.read())

    try:
        status, payload = await asyncio.to_thread(fetch_liveness)
    finally:
        await server._stop_probe_listener()

    assert status == 200
    assert payload == {"status": "alive"}


@pytest.mark.asyncio
async def test_health_server_starts_probe_without_waiting_for_slow_module_health():
    import asyncio
    import json
    import urllib.request

    class SlowModule(FakeModule):
        async def health_check(self):
            await asyncio.sleep(2)
            return await super().health_check()

    server = HealthServer(
        [SlowModule("slow-dependency", ModuleStatus.HEALTHY)],
        host="127.0.0.1",
        port=0,
        health_probe_port=0,
        initially_ready=False,
    )
    await asyncio.wait_for(server.start(), timeout=0.5)
    port = server._probe_server.server_address[1]

    def fetch_liveness():
        with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/live", timeout=2
        ) as response:
            return response.status, json.loads(response.read())

    try:
        status, payload = await asyncio.to_thread(fetch_liveness)
    finally:
        await server.stop()

    assert status == 200
    assert payload == {"status": "alive"}


@pytest.mark.asyncio
async def test_health_server_registers_late_modules_and_keeps_readiness_fail_closed():
    core_module = FakeModule("core", ModuleStatus.HEALTHY)
    persistence_module = FakeModule("market-os-persistence", ModuleStatus.HEALTHY)
    server = HealthServer([core_module], initially_ready=False)
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await asyncio.sleep(0.02)
    assert core_module.health_checks == 0

    readiness = await client.get("/ready")
    assert readiness.status == 503

    server.register_modules([persistence_module])
    server.set_startup_ready(True)
    for _ in range(20):
        if server._health_snapshot is not None:
            break
        await asyncio.sleep(0.01)

    health = await client.get("/health")
    payload = await health.json()
    readiness = await client.get("/ready")

    assert health.status == 200
    assert readiness.status == 200
    assert {item["module_id"] for item in payload["modules"]} == {
        "core",
        "market-os-persistence",
    }

    await client.close()


@pytest.mark.asyncio
async def test_health_snapshot_discards_inflight_registry_refresh():
    refresh_started = asyncio.Event()
    release_refresh = asyncio.Event()
    core_module = FakeModule("core", ModuleStatus.HEALTHY)
    original_health_check = core_module.health_check

    async def delayed_health_check():
        refresh_started.set()
        await release_refresh.wait()
        return await original_health_check()

    core_module.health_check = delayed_health_check
    server = HealthServer([core_module])
    refresh_task = asyncio.create_task(server._refresh_health_snapshot())
    await refresh_started.wait()

    late_module = FakeModule("late-module", ModuleStatus.HEALTHY)
    server.register_modules([late_module])
    release_refresh.set()
    await refresh_task

    assert server._health_snapshot is None
    await server._refresh_health_snapshot()
    snapshot = server._health_snapshot or []
    assert {item["module_id"] for item in snapshot} == {"core", "late-module"}


@pytest.mark.asyncio
async def test_readiness_recovers_after_unhealthy_dependency_recovers():
    module = FakeModule("event-bus", ModuleStatus.UNHEALTHY)
    server = HealthServer([module])
    client = TestClient(TestServer(server._build_app()))
    await client.start_server()
    await wait_for_health_snapshot(server)

    degraded = await client.get("/ready")
    degraded_payload = await degraded.json()
    assert degraded.status == 503
    assert degraded_payload["status"] == "degraded"

    module._status = ModuleStatus.HEALTHY
    server._health_refresh_requested.set()
    for _ in range(50):
        recovered = await client.get("/ready")
        payload = await recovered.json()
        if recovered.status == 200:
            break
        await asyncio.sleep(0.02)

    assert recovered.status == 200
    assert payload["status"] == "healthy"
    assert module.health_checks >= 2
    await client.close()


@pytest.mark.asyncio
async def test_health_live_and_ready_aliases_with_dependency_aware_readiness():
    """Alias paths required by operators reflect real readiness, not just PID liveness."""
    import aiohttp
    import pytest

    from aitos.core.contracts import ModuleStatus
    from aitos.health_server import HealthServer

    from aitos.core.contracts import HealthStatus

    class HealthyModule:
        module_id = "event-bus"

        async def health_check(self):
            return HealthStatus(
                module_id=self.module_id,
                status=ModuleStatus.HEALTHY,
                latency_ms=0.0,
                last_event_time=None,
                details={},
            )

    class DegradedModule:
        module_id = "trade-lifecycle"

        async def health_check(self):
            return HealthStatus(
                module_id=self.module_id,
                status=ModuleStatus.DEGRADED,
                latency_ms=0.0,
                last_event_time=None,
                details={"unresolved_execution": True},
            )

    server = HealthServer(
        [HealthyModule(), DegradedModule()], port=0, health_probe_port=0
    )
    server._health_snapshot = [
        {"module_id": "event-bus", "status": "healthy", "details": {}},
        {
            "module_id": "trade-lifecycle",
            "status": "degraded",
            "details": {"unresolved_execution": True},
        },
    ]
    server._health_snapshot_at = __import__("time").monotonic()
    app = server._build_app()
    runner = aiohttp.web.AppRunner(app)
    await runner.setup()
    site = aiohttp.web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"http://127.0.0.1:{port}/health/live") as resp:
                assert resp.status == 200
                assert (await resp.json())["status"] == "alive"
            async with session.get(f"http://127.0.0.1:{port}/health/ready") as resp:
                assert resp.status == 503
                body = await resp.json()
                assert (
                    "trade-lifecycle" in body["readiness_summary"]["degraded_modules"]
                )
                assert (
                    body["readiness_summary"]["execution_queue"]["unresolved_execution"]
                    is True
                )
    finally:
        await runner.cleanup()
