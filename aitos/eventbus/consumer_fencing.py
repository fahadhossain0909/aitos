"""Redis-backed single-active-consumer leases with monotonically increasing fences.

A lease serializes ownership of one (stream, consumer-group) pair across
processes. The fencing token is exposed to handlers so durable state writers
can reject work from a consumer whose lease has expired.
"""

from __future__ import annotations

import asyncio
import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

LEASE_TTL_MS = 30_000
LEASE_RENEW_INTERVAL_SECONDS = 8.0
LEASE_RETRY_INTERVAL_SECONDS = 0.25

_ACQUIRE_SCRIPT = """
if redis.call('exists', KEYS[1]) == 0 then
  local fence = redis.call('incr', KEYS[2])
  local value = ARGV[1] .. ':' .. tostring(fence)
  redis.call('psetex', KEYS[1], ARGV[2], value)
  return fence
end
return 0
"""
_RENEW_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0
"""
_RELEASE_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0
"""
_CHECK_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then return 1 end
return 0
"""


class ConsumerLeaseLost(RuntimeError):
    """Raised when a process attempts work after losing its consumer lease."""


@dataclass(frozen=True)
class ConsumerFence:
    stream: str
    group: str
    owner: str
    token: int


_CURRENT_CONSUMER_LEASE: ContextVar[RedisConsumerLease | None] = ContextVar(
    "aitos_current_consumer_lease", default=None
)


class RedisConsumerLease:
    """Lease one stream/group with an atomic Redis fence counter."""

    def __init__(
        self,
        redis: Any,
        stream: str,
        group: str,
        consumer: str,
        *,
        ttl_ms: int = LEASE_TTL_MS,
    ) -> None:
        if ttl_ms < 3_000:
            raise ValueError("consumer lease TTL must be at least 3000ms")
        self.redis = redis
        self.stream = stream
        self.group = group
        self.owner = f"{consumer}:{uuid.uuid4().hex}"
        # Redis Cluster hash tags keep the lease and counter in one slot.
        identity = f"{stream}|{group}"
        slot = uuid.uuid5(uuid.NAMESPACE_URL, identity).hex
        self.lease_key = f"aitos:consumer:lease:{{{slot}}}"
        self.fence_key = f"aitos:consumer:fence:{{{slot}}}"
        self.ttl_ms = int(ttl_ms)
        self.token: int | None = None

    @property
    def value(self) -> str:
        if self.token is None:
            raise ConsumerLeaseLost("consumer lease has not been acquired")
        return f"{self.owner}:{self.token}"

    @property
    def fence(self) -> ConsumerFence:
        if self.token is None:
            raise ConsumerLeaseLost("consumer lease has not been acquired")
        return ConsumerFence(self.stream, self.group, self.owner, self.token)

    async def acquire(self) -> bool:
        result = await self.redis.eval(
            _ACQUIRE_SCRIPT,
            2,
            self.lease_key,
            self.fence_key,
            self.owner,
            self.ttl_ms,
        )
        token = int(result or 0)
        if token <= 0:
            return False
        self.token = token
        return True

    async def renew(self) -> bool:
        if self.token is None:
            return False
        result = await self.redis.eval(
            _RENEW_SCRIPT, 1, self.lease_key, self.value, self.ttl_ms
        )
        return bool(result)

    async def assert_owned(self) -> None:
        if self.token is None:
            raise ConsumerLeaseLost("consumer lease is not held")
        result = await self.redis.eval(_CHECK_SCRIPT, 1, self.lease_key, self.value)
        if not result:
            raise ConsumerLeaseLost(
                f"consumer lease lost for {self.stream}/{self.group}"
            )

    async def release(self) -> None:
        if self.token is None:
            return
        try:
            await self.redis.eval(_RELEASE_SCRIPT, 1, self.lease_key, self.value)
        finally:
            self.token = None

    async def maintain(self, lost: asyncio.Event) -> None:
        """Renew until cancelled; signal loss rather than silently continuing."""
        try:
            while True:
                await asyncio.sleep(LEASE_RENEW_INTERVAL_SECONDS)
                if not await self.renew():
                    lost.set()
                    return
        except asyncio.CancelledError:
            raise
        except Exception:
            lost.set()


def bind_consumer_lease(lease: RedisConsumerLease):
    """Bind a lease to the current handler task and restore the prior context."""
    return _CURRENT_CONSUMER_LEASE.set(lease)


def reset_consumer_lease(token: Any) -> None:
    _CURRENT_CONSUMER_LEASE.reset(token)


def current_consumer_fence() -> ConsumerFence | None:
    """Return the fencing token for the current handler, if it has one."""
    lease = _CURRENT_CONSUMER_LEASE.get()
    return lease.fence if lease is not None else None


async def assert_current_consumer_fence() -> None:
    """Fail closed if the current handler's distributed ownership is stale."""
    lease = _CURRENT_CONSUMER_LEASE.get()
    if lease is not None:
        await lease.assert_owned()
