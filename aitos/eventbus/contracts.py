"""Transport-neutral contracts for AITOS event delivery.

Concrete transports (Redis Streams, in-process test transport, and future
NATS JetStream adapters) implement these structural interfaces. Keep this
module free of infrastructure imports.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from aitos.core.contracts import Event, EventPriority, EventResponse, HealthStatus

EventHandler = Callable[[Event], Awaitable[EventResponse | None]]


@runtime_checkable
class SubscriptionProtocol(Protocol):
    """Handle returned by a transport subscription."""

    def cancel(self) -> None:
        """Stop delivery for this subscription."""


@runtime_checkable
class EventBusProtocol(Protocol):
    """Structural contract consumed by AITOS modules.

    Ordering, acknowledgement, retry, and durability guarantees are transport-
    specific: Redis Streams provides durable consumer-group delivery, while
    InProcessBus is volatile broadcast delivery without durable ACK/retry.
    start_id="0" replays from the oldest retained event. start_id="$" starts
    a new group at the live tail; recover_pending=True preserves an existing
    group's cursor and reclaims pending entries on restart. max_in_flight=1
    preserves serial handler delivery; larger values opt into bounded concurrency.
    """

    @property
    def module_id(self) -> str: ...

    @property
    def version(self) -> str: ...

    async def initialize(self, config: dict[str, Any]) -> None: ...

    async def health_check(self) -> HealthStatus: ...

    async def shutdown(self, grace_period_seconds: float = 30.0) -> None: ...

    async def publish(
        self, event: Event, priority: EventPriority | None = None
    ) -> None: ...

    async def subscribe(
        self,
        topic: str,
        handler: EventHandler,
        group: str = "default",
        start_id: str = "0",
        max_in_flight: int = 1,
        recover_pending: bool = False,
        concurrency_class: str = "default",
        single_active_group: bool = False,
        serialize_handlers: bool | None = None,
    ) -> SubscriptionProtocol: ...

    async def request_reply(
        self, event: Event, timeout_ms: float = 5000
    ) -> EventResponse: ...

    async def replay(
        self, topic: str, since: datetime, handler: EventHandler
    ) -> None: ...
