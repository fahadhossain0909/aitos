"""Small, dependency-free health model for the market-data gateway."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone


@dataclass(slots=True)
class GatewayHealth:
    """Observable lifecycle and handoff state for one market-data transport."""

    venue: str
    market_type: str
    connected: bool = False
    degraded: bool = False
    reconnect_count: int = 0
    stream_idle_timeouts: int = 0
    decode_errors: int = 0
    sequence_errors: int = 0
    received_events: int = 0
    accepted_events: int = 0
    rejected_events: int = 0
    published_events: int = 0
    publish_errors: int = 0
    dropped_events: int = 0
    freshness_drops: int = 0
    backpressure_events: int = 0
    stale_events: int = 0
    last_event_at: datetime | None = None
    last_event_source_at: datetime | None = None
    last_accepted_at: datetime | None = None
    last_published_at: datetime | None = None
    last_error: str | None = None
    _stale_window: deque[tuple[datetime, bool]] = field(
        default_factory=lambda: deque(maxlen=10000), repr=False
    )
    _stale_window_seconds: float = field(default=60.0, repr=False)
    _idle_timeout_reconnect_pending: bool = field(default=False, repr=False)
    _updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def record_event(self, source_at: datetime | None = None) -> None:
        now = datetime.now(timezone.utc)
        self.received_events += 1
        self.last_event_at = now
        if source_at is not None:
            self.last_event_source_at = source_at
        self._stale_window.append((now, False))
        self._prune_stale_window(now)
        self._updated_at = now

    def _prune_stale_window(self, now: datetime) -> None:
        cutoff = now - timedelta(seconds=self._stale_window_seconds)
        while self._stale_window and self._stale_window[0][0] < cutoff:
            self._stale_window.popleft()

    @property
    def stale_event_ratio_60s(self) -> float:
        now = datetime.now(timezone.utc)
        self._prune_stale_window(now)
        if not self._stale_window:
            return 0.0
        stale_count = sum(1 for _, stale in self._stale_window if stale)
        return stale_count / len(self._stale_window)

    def record_accept(self) -> None:
        self.accepted_events += 1
        self.last_accepted_at = datetime.now(timezone.utc)
        self._updated_at = self.last_accepted_at

    def record_reject(self, stage: str, message: str) -> None:
        self.rejected_events += 1
        if stage == "stale_websocket":
            self.stale_events += 1
            now = datetime.now(timezone.utc)
            self._prune_stale_window(now)
            if self._stale_window:
                timestamp, _ = self._stale_window[-1]
                self._stale_window[-1] = (timestamp, True)
        self.record_error(stage, message)

    def record_freshness_drop(self, message: str) -> None:
        """Record an intentional freshness-first drop without degrading health."""
        self.freshness_drops += 1
        self.dropped_events += 1
        self.last_error = message[:500]
        self._updated_at = datetime.now(timezone.utc)

    def record_publish(self) -> None:
        self.published_events += 1
        self.last_published_at = datetime.now(timezone.utc)
        self._updated_at = self.last_published_at

    def record_publish_error(self, message: str) -> None:
        self.publish_errors += 1
        self.record_error("publish", message)

    def record_idle_timeout(self, stream: str, timeout_seconds: float) -> None:
        self.stream_idle_timeouts += 1
        self._idle_timeout_reconnect_pending = True
        self.record_error(
            "stream_idle",
            f"{stream} produced no canonical event for {timeout_seconds:.1f}s",
        )

    def record_error(self, stage: str, message: str) -> None:
        if stage == "decode":
            self.decode_errors += 1
        elif stage == "sequence":
            self.sequence_errors += 1
        self.last_error = message[:500]
        self.degraded = True
        self._updated_at = datetime.now(timezone.utc)

    def reconnect(self) -> None:
        """Record one reconnect attempt.

        The runtime's idle-timeout path marks the gateway reconnecting before
        raising the timeout; its outer exception handler then marks it again.
        Consume that timeout handoff here so one physical reconnect is counted
        exactly once instead of twice.
        """
        if self._idle_timeout_reconnect_pending:
            self._idle_timeout_reconnect_pending = False
        else:
            self.reconnect_count += 1
        self.connected = False
        self.degraded = True
        self._updated_at = datetime.now(timezone.utc)

    @staticmethod
    def _age_ms(now: datetime, timestamp: datetime | None) -> int | None:
        if timestamp is None:
            return None
        return max(0, int((now - timestamp).total_seconds() * 1000))

    def snapshot(self) -> dict[str, object]:
        now = datetime.now(timezone.utc)
        stale_ratio = self.stale_event_ratio_60s
        stale_window_samples = len(self._stale_window)
        return {
            "venue": self.venue,
            "market_type": self.market_type,
            "connected": self.connected,
            "degraded": self.degraded,
            "reconnect_count": self.reconnect_count,
            "stream_idle_timeouts": self.stream_idle_timeouts,
            "decode_errors": self.decode_errors,
            "sequence_errors": self.sequence_errors,
            "received_events": self.received_events,
            "accepted_events": self.accepted_events,
            "rejected_events": self.rejected_events,
            "published_events": self.published_events,
            "publish_errors": self.publish_errors,
            "dropped_events": self.dropped_events,
            "freshness_drops": self.freshness_drops,
            "backpressure_events": self.backpressure_events,
            "stale_events": self.stale_events,
            "stale_window_samples": stale_window_samples,
            "stale_event_ratio_60s": stale_ratio,
            "source_age_ms": self._age_ms(
                now, self.last_event_source_at or self.last_event_at
            ),
            "receive_to_now_age_ms": self._age_ms(now, self.last_event_at),
            "accept_to_now_age_ms": self._age_ms(now, self.last_accepted_at),
            "publish_to_now_age_ms": self._age_ms(now, self.last_published_at),
            "last_error": self.last_error,
            "updated_at": self._updated_at.isoformat(),
        }
