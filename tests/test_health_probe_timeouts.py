"""Health probes must tolerate transient scheduling bursts without false 503s."""

from __future__ import annotations

import asyncio

import pytest

from aitos.core.contracts import ModuleStatus
from aitos.data.repository import (
    HEALTH_PROBE_TIMEOUT_SECONDS as REPOSITORY_PROBE_TIMEOUT,
)
from aitos.eventbus.redis_bus import REDIS_HEALTH_PING_TIMEOUT_SECONDS
from aitos.health_server import HEALTH_CHECK_TIMEOUT_SECONDS
from aitos.journal.decision_repository import (
    HEALTH_PROBE_TIMEOUT_SECONDS as JOURNAL_PROBE_TIMEOUT,
)


def test_module_probe_timeouts_are_below_outer_health_check_bound():
    for timeout in (
        REDIS_HEALTH_PING_TIMEOUT_SECONDS,
        REPOSITORY_PROBE_TIMEOUT,
        JOURNAL_PROBE_TIMEOUT,
    ):
        assert 1.0 <= timeout < HEALTH_CHECK_TIMEOUT_SECONDS


@pytest.mark.asyncio
async def test_journal_health_tolerates_transient_event_loop_burst():
    from aitos.journal.decision_repository import DecisionJournalRepository

    class _DelayedClient:
        def __init__(self, delay: float):
            self.delay = delay

        async def command(self, _query: str):
            await asyncio.sleep(self.delay)
            return 1

    repo = object.__new__(DecisionJournalRepository)
    repo._client = _DelayedClient(1.1)
    repo._last_event_time = None
    status = await repo.health_check()
    assert status.status is ModuleStatus.HEALTHY
    assert status.details["probe_timeout_seconds"] == JOURNAL_PROBE_TIMEOUT
