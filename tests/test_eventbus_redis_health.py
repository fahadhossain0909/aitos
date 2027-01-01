import pytest

from aitos.core.contracts import ModuleStatus
from aitos.eventbus.redis_bus import EventBus


class _Redis:
    def __init__(self, persistence=None, info_error=None):
        self._persistence = persistence or {}
        self._info_error = info_error

    async def ping(self):
        return True

    async def info(self, section):
        assert section == "persistence"
        if self._info_error is not None:
            raise self._info_error
        return self._persistence


@pytest.mark.asyncio
async def test_health_tolerates_transient_event_loop_burst_but_detects_stall():
    import asyncio

    from aitos.eventbus.redis_bus import REDIS_HEALTH_PING_TIMEOUT_SECONDS
    from aitos.health_server import HEALTH_CHECK_TIMEOUT_SECONDS

    assert 1.0 <= REDIS_HEALTH_PING_TIMEOUT_SECONDS < HEALTH_CHECK_TIMEOUT_SECONDS

    class _SlowRedis:
        def __init__(self, delay_seconds: float):
            self.delay = delay_seconds

        async def ping(self):
            await asyncio.sleep(self.delay)
            return True

        async def info(self, section):
            return {
                "loading": 0,
                "aof_enabled": 1,
                "aof_last_write_status": "ok",
                "rdb_last_bgsave_status": "ok",
            }

    healthy = await EventBus(_SlowRedis(0.9)).health_check()
    assert healthy.status is ModuleStatus.HEALTHY

    unhealthy = await EventBus(
        _SlowRedis(REDIS_HEALTH_PING_TIMEOUT_SECONDS + 0.5)
    ).health_check()
    assert unhealthy.status is ModuleStatus.UNHEALTHY


@pytest.mark.asyncio
async def test_health_degrades_when_rdb_save_is_failing():
    bus = EventBus(
        _Redis(
            {
                b"loading": b"0",
                b"aof_enabled": b"1",
                b"aof_last_write_status": b"ok",
                b"rdb_last_bgsave_status": b"err",
            }
        )
    )

    status = await bus.health_check()

    assert status.status is ModuleStatus.DEGRADED
    persistence = status.details["redis_persistence"]
    assert persistence["available"] is True
    assert persistence["rdb_last_bgsave_status"] == "err"
    assert persistence["error"] is True
    assert "persistence error" in status.details["last_error"]


@pytest.mark.asyncio
async def test_health_reports_aof_load_and_write_errors():
    bus = EventBus(
        _Redis(
            {
                "loading": 1,
                "aof_enabled": 1,
                "aof_last_write_status": "err",
                "rdb_last_bgsave_status": "ok",
            }
        )
    )

    status = await bus.health_check()

    assert status.status is ModuleStatus.DEGRADED
    persistence = status.details["redis_persistence"]
    assert persistence["loading"] == 1
    assert persistence["aof_last_write_status"] == "err"


@pytest.mark.asyncio
async def test_health_stays_healthy_when_persistence_is_ok():
    bus = EventBus(
        _Redis(
            {
                "loading": 0,
                "aof_enabled": 1,
                "aof_last_write_status": "ok",
                "rdb_last_bgsave_status": "ok",
            }
        )
    )

    status = await bus.health_check()

    assert status.status is ModuleStatus.HEALTHY
    assert status.details["redis_persistence"]["error"] is False


@pytest.mark.asyncio
async def test_health_survives_unsupported_persistence_info():
    bus = EventBus(_Redis(info_error=RuntimeError("INFO not allowed")))

    status = await bus.health_check()

    assert status.status is ModuleStatus.HEALTHY
    persistence = status.details["redis_persistence"]
    assert persistence["available"] is False
    assert persistence["error_type"] == "RuntimeError"


@pytest.mark.asyncio
async def test_health_clears_previous_error_after_stream_pressure_recovers():
    bus = EventBus(_Redis())
    bus._last_error = "previous market-data backlog"

    async def pressure_snapshot(*, max_groups=8):
        return {
            "groups_observed": 1,
            "unread_count": 0,
            "pending_count": 0,
            "pending_count_exact": True,
            "oldest_unread_age_seconds": 0.0,
            "oldest_pending_idle_seconds": 0.0,
            "oldest_available_age_seconds": 0.0,
            "max_age_seconds": 0.0,
            "trimmed_ahead_groups": 0,
            "trimmed_streams": [],
        }

    bus.queue_pressure_snapshot = pressure_snapshot
    status = await bus.health_check()

    assert status.status is ModuleStatus.HEALTHY
    assert status.details["last_error"] is None



@pytest.mark.asyncio
async def test_health_degrades_when_stream_pressure_sample_is_unavailable():
    from types import SimpleNamespace

    bus = EventBus(_Redis())
    bus._subscriptions = [
        SimpleNamespace(topic_pattern="market.trade", group="market-persistence")
    ]
    bus._known_topics = {"market.trade"}

    async def pressure_snapshot(*, max_groups=8):
        raise TimeoutError("injected stream pressure timeout")

    bus.queue_pressure_snapshot = pressure_snapshot
    status = await bus.health_check()

    assert status.status is ModuleStatus.DEGRADED
    assert "pressure sample unavailable" in status.details["last_error"]
    assert status.details["queue_pressure_sample_error"] == "TimeoutError"
