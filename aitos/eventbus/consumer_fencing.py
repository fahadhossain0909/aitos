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
_ACK_SCRIPT = """
if redis.call('get', KEYS[1]) ~= ARGV[1] then return -1 end
return redis.call('xack', KEYS[2], ARGV[2], ARGV[3])
"""


class ConsumerLeaseLost(RuntimeError):
    """Raised when a process attempts work after losing its consumer lease."""


@dataclass(frozen=True)
class ConsumerFence:
    stream: str
    group: str
    owner: str
    token: int


_CURRENT_CONSUMER_LEASE: ContextVar[tuple[RedisConsumerLease, str, str, int] | None] = (
    ContextVar("aitos_current_consumer_lease", default=None)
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
        scope: str | None = None,
    ) -> None:
        if ttl_ms < 3_000:
            raise ValueError("consumer lease TTL must be at least 3000ms")
        self.redis = redis
        self.stream = stream
        self.group = group
        self.owner = f"{consumer}:{uuid.uuid4().hex}"
        # Redis Cluster hash tags keep the lease and counter in one slot.
        identity = f"{scope or stream}|{group}"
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

    async def assert_value_owned(self, value: str) -> None:
        """Validate the exact lease epoch captured when handler work began."""
        result = await self.redis.eval(_CHECK_SCRIPT, 1, self.lease_key, value)
        if not result:
            raise ConsumerLeaseLost(
                f"consumer lease lost for {self.stream}/{self.group}"
            )

    async def ack_if_owned(
        self, stream_key: str, group: str, entry_id: Any, value: str
    ) -> int:
        """Atomically verify this lease epoch and ACK one stream entry.

        The lease and stream keys must share a Redis Cluster hash slot for this
        multi-key script. AITOS currently deploys Redis in standalone mode;
        clustered Redis requires a coordinated stream-key migration first.
        """
        result = await self.redis.eval(
            _ACK_SCRIPT,
            2,
            self.lease_key,
            stream_key,
            value,
            group,
            entry_id,
        )
        if int(result) < 0:
            raise ConsumerLeaseLost(
                f"consumer lease lost before ACK for {stream_key}/{group}"
            )
        return int(result)

    async def assert_owned(self) -> None:
        if self.token is None:
            raise ConsumerLeaseLost("consumer lease is not held")
        await self.assert_value_owned(self.value)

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


def bind_consumer_lease(lease: RedisConsumerLease, stream: str | None = None):
    """Bind a lease and its actual stream to the current handler task."""
    # Capture the exact owner value/token. Reading lease.token dynamically
    # would let an old handler inherit a successor epoch if this manager
    # reacquires the same lease object after cancellation.
    value = lease.value
    token = lease.token
    if token is None:
        raise ConsumerLeaseLost("cannot bind a handler without an acquired lease")
    return _CURRENT_CONSUMER_LEASE.set((lease, stream or lease.stream, value, token))


def reset_consumer_lease(token: Any) -> None:
    _CURRENT_CONSUMER_LEASE.reset(token)


def current_consumer_fence() -> ConsumerFence | None:
    """Return the fencing token for the current handler, if it has one."""
    bound = _CURRENT_CONSUMER_LEASE.get()
    if bound is None:
        return None
    lease, stream, _value, token = bound
    return ConsumerFence(stream, lease.group, lease.owner, token)


async def assert_current_consumer_fence() -> None:
    """Fail closed if the current handler's distributed ownership is stale."""
    bound = _CURRENT_CONSUMER_LEASE.get()
    if bound is not None:
        lease, _stream, value, _token = bound
        await lease.assert_value_owned(value)


async def ack_current_consumer_entry(
    redis: Any, stream_key: str, group: str, entry_id: Any
) -> int:
    """ACK under the exact lease epoch bound to the current handler task."""
    bound = _CURRENT_CONSUMER_LEASE.get()
    if bound is None:
        return int(await redis.xack(stream_key, group, entry_id))
    lease, _stream, value, _token = bound
    return await lease.ack_if_owned(stream_key, group, entry_id, value)


class RedisConsumerLeaseManager:
    """Share one fenced owner across every stream using the same group name."""

    def __init__(
        self,
        redis: Any,
        group: str,
        consumer: str,
        *,
        ttl_ms: int = LEASE_TTL_MS,
        scope: str | None = None,
        serialize_handlers: bool = False,
    ) -> None:
        self.group = group
        scope = scope or f"group:{group}"
        self.lease = RedisConsumerLease(
            redis,
            stream=scope,
            group=group,
            consumer=consumer,
            ttl_ms=ttl_ms,
            scope=scope,
        )
        self._lock = asyncio.Lock()
        self.handler_semaphore = asyncio.Semaphore(1) if serialize_handlers else None
        self.lease.handler_semaphore = self.handler_semaphore
        self._references = 0
        self._ready = asyncio.Event()
        self._lost = asyncio.Event()
        self._maintenance_task: asyncio.Task | None = None

    async def attach(self) -> RedisConsumerLease:
        async with self._lock:
            if self._lost.is_set():
                if self._references:
                    raise ConsumerLeaseLost(
                        f"consumer group lease lost for {self.group}"
                    )
                self._ready.clear()
                self._lost.clear()
            self._references += 1
            if self._maintenance_task is None:
                self._maintenance_task = asyncio.create_task(
                    self._maintain(),
                    name=f"consumer-group-lease-{self.group}",
                )
        try:
            await self._ready.wait()
        except asyncio.CancelledError:
            await self.detach()
            raise
        if self._lost.is_set():
            await self.detach()
            raise ConsumerLeaseLost(f"consumer group lease lost for {self.group}")
        return self.lease

    async def wait_lost(self) -> None:
        await self._lost.wait()

    def mark_lost(self) -> None:
        self._lost.set()

    async def detach(self) -> None:
        async with self._lock:
            if self._references <= 0:
                return
            self._references -= 1
            if self._references:
                return
            task = self._maintenance_task
            self._maintenance_task = None
            if task is not None:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            try:
                await self.lease.release()
            finally:
                self._ready.clear()
                self._lost.clear()

    async def _maintain(self) -> None:
        while True:
            try:
                acquired = await self.lease.acquire()
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(LEASE_RETRY_INTERVAL_SECONDS)
                continue
            if acquired:
                self._ready.set()
                await self.lease.maintain(self._lost)
                return
            await asyncio.sleep(LEASE_RETRY_INTERVAL_SECONDS)
