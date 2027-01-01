"""PostgreSQL paper-runtime market-data adapter.

This adapter preserves canonical incoming market records and the recent OHLCV
read path needed by the scanner. It is not an analytical SQL engine; arbitrary
ClickHouse queries and historical research workloads fail explicitly.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime, timezone
from typing import Any

from aitos.core.contracts import HealthStatus, ModuleStatus


class UnsupportedStorageCapabilityError(RuntimeError):
    """The selected storage backend does not implement the requested operation."""


class PostgresMarketDataRepository:
    """Transactional append-only market record store for constrained paper use."""

    CAPABILITIES = frozenset(
        {
            "market_event_writes",
            "live_analytics_writes",
            "ohlcv_writes",
            "ohlcv_recent_reads",
            "orderbook_writes",
            "depth_event_writes",
            "trade_tick_writes",
            "funding_writes",
            "open_interest_writes",
            "learning_experience_writes",
        }
    )

    def __init__(self, dsn: str, *, min_size: int = 1, max_size: int = 5) -> None:
        if not dsn or not dsn.strip():
            raise ValueError("PostgreSQL DSN is required")
        self._dsn = dsn
        self._min_size = min_size
        self._max_size = max_size
        self._pool = None
        self._initialized = False
        self._last_event_time: str | None = None

    @property
    def module_id(self) -> str:
        return "postgres-market-data-repository"

    @property
    def version(self) -> str:
        return "1.0.0"

    async def initialize(self, config: dict[str, Any] | None = None) -> None:
        if self._initialized:
            return
        import asyncpg

        read_only = bool((config or {}).get("read_only", False))
        pool_options = {}
        if read_only:
            pool_options["server_settings"] = {"default_transaction_read_only": "on"}
        self._pool = await asyncpg.create_pool(
            dsn=self._dsn,
            min_size=self._min_size,
            max_size=self._max_size,
            **pool_options,
        )
        try:
            from aitos.storage.postgres_migrations import (
                apply_postgres_migrations,
                verify_postgres_schema,
            )

            if read_only:
                await verify_postgres_schema(self._pool)
            else:
                await apply_postgres_migrations(self._pool)
        except Exception:
            await self._pool.close()
            self._pool = None
            raise
        self._initialized = True

    async def emit_events(self):
        return
        yield  # pragma: no cover

    async def handle_event(self, event: Any):
        return None

    async def health_check(self) -> HealthStatus:
        import time

        started = time.monotonic()
        try:
            async with self._pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            status = ModuleStatus.HEALTHY
        except Exception:
            status = ModuleStatus.UNHEALTHY
        return HealthStatus(
            module_id=self.module_id,
            status=status,
            latency_ms=(time.monotonic() - started) * 1000,
            last_event_time=self._last_event_time,
            details={"backend": "postgres", "scope": "paper_market_data"},
        )

    async def shutdown(self, grace_period_seconds: float = 30.0) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
        self._initialized = False

    async def ensure_learning_experience_schema(self) -> None:
        self._require_initialized()

    async def save_market_event(self, event: Any) -> None:
        payload = {
            "event_time": event.event_time,
            "ingest_time": event.ingest_time,
            "event_id": event.event_id,
            "exchange": event.exchange,
            "market": event.market,
            "symbol": event.symbol,
            "event_type": event.event_type.value,
            "source": event.source.value,
            "sequence": event.sequence,
            "schema_version": event.schema_version,
            "correlation_id": event.correlation_id or event.event_id,
            "trace_id": event.trace_id or event.event_id,
            "payload": event.payload,
        }
        await self._append(
            "MARKET_EVENT",
            event.symbol,
            f"market-event:{event.event_id}",
            payload,
            event.event_time,
        )

    async def save_live_analytics_event(
        self,
        *,
        category: str,
        symbol: str,
        payload: dict[str, Any],
        event_time: Any,
        ingest_time: Any | None = None,
        event_id: str | None = None,
        exchange: str = "unknown",
        market: str = "unknown",
        source_module: str = "unknown",
        correlation_id: str | None = None,
        schema_version: str = "1.0",
    ) -> None:
        ingest_time = ingest_time or event_time
        event_id = event_id or f"{category}:{symbol}:{event_time.isoformat()}"
        record = {
            "category": category,
            "symbol": symbol,
            "payload": payload,
            "ingest_time": ingest_time,
            "exchange": exchange,
            "market": market,
            "source_module": source_module,
            "correlation_id": correlation_id or event_id,
            "schema_version": schema_version,
        }
        await self._append(
            "LIVE_ANALYTICS",
            symbol,
            f"live-analytics:{event_id}",
            record,
            event_time,
        )

    async def save_kline(self, kline: Any) -> None:
        payload = {
            "time": kline.open_time,
            "symbol": kline.symbol,
            "timeframe": kline.timeframe,
            "open": kline.open,
            "high": kline.high,
            "low": kline.low,
            "close": kline.close,
            "volume": kline.volume,
            "quote_volume": kline.quote_volume,
            "trades_count": kline.trades_count,
            "taker_buy_volume": kline.taker_buy_volume,
            "taker_buy_quote_volume": kline.taker_buy_quote_volume,
        }
        identity = (
            f"kline:{kline.symbol}:{kline.timeframe}:{self._time_key(kline.open_time)}"
        )
        await self._append(
            "KLINE",
            kline.symbol,
            identity,
            payload,
            kline.open_time,
            replace=True,
        )

    async def save_order_book_snapshot(self, book: Any) -> None:
        await self.save_order_book_snapshots([book])

    async def save_orderbook_snapshot(self, book: Any) -> None:
        await self.save_order_book_snapshot(book)

    async def save_order_book_snapshots(self, books: list[Any]) -> None:
        for book in books:
            payload = {
                "timestamp": book.timestamp,
                "symbol": book.symbol,
                "bids": book.bids,
                "asks": book.asks,
                "spread": book.spread,
                "depth_ratio": (
                    book.depth_ratio if math.isfinite(book.depth_ratio) else None
                ),
                "last_update_id": book.last_update_id,
                "depth_event": book.depth_event,
            }
            key = (
                f"orderbook:{book.symbol}:{self._time_key(book.timestamp)}:"
                f"{book.last_update_id}"
            )
            await self._append(
                "ORDER_BOOK_SNAPSHOT", book.symbol, key, payload, book.timestamp
            )
            event = book.depth_event
            event_time_ms = (
                int(event.get("event_time_ms", 0) or 0)
                if isinstance(event, dict)
                else 0
            )
            if event_time_ms > 0:
                event_time = datetime.fromtimestamp(
                    event_time_ms / 1000, tz=timezone.utc
                )
                final_id = int(event.get("final_update_id", book.last_update_id))
                previous_id = int(
                    event.get("previous_update_id", max(0, book.last_update_id - 1))
                )
                await self._append(
                    "DEPTH_EVENT",
                    book.symbol,
                    f"depth:{book.symbol}:{final_id}",
                    {
                        "symbol": book.symbol,
                        "final_update_id": final_id,
                        "previous_update_id": previous_id,
                        "payload": event,
                    },
                    event_time,
                )

    async def save_depth_events(self, events: list[dict[str, Any]]) -> None:
        for event in events:
            payload = dict(event.get("payload") or {})
            final_id = payload.get("final_update_id", payload.get("u"))
            event_time = event.get("event_time")
            if final_id is None or event_time is None:
                continue
            symbol = str(event["symbol"]).upper()
            previous_id = payload.get(
                "previous_update_id", payload.get("pu", max(0, int(final_id) - 1))
            )
            await self._append(
                "DEPTH_EVENT",
                symbol,
                f"depth:{symbol}:{int(final_id)}",
                {
                    "symbol": symbol,
                    "final_update_id": int(final_id),
                    "previous_update_id": int(previous_id or 0),
                    "payload": payload,
                },
                event_time,
            )

    async def save_trade_tick(self, trade: Any) -> None:
        await self.save_trade_ticks([trade])

    async def save_trade_ticks(self, trades: list[Any]) -> None:
        for trade in trades:
            payload = {
                "time": trade.timestamp,
                "symbol": trade.symbol,
                "trade_id": trade.trade_id,
                "price": trade.price,
                "quantity": trade.quantity,
                "side": trade.side.value,
                "is_buyer_maker": bool(trade.is_buyer_maker),
            }
            await self._append(
                "TRADE_TICK",
                trade.symbol,
                f"trade-tick:{trade.symbol}:{trade.trade_id}",
                payload,
                trade.timestamp,
            )

    async def save_funding_rate(self, funding: Any) -> None:
        payload = {
            "time": funding.funding_time,
            "symbol": funding.symbol,
            "funding_rate": funding.funding_rate,
            "mark_price": funding.mark_price,
        }
        await self._append(
            "FUNDING_RATE",
            funding.symbol,
            f"funding:{funding.symbol}:{self._time_key(funding.funding_time)}",
            payload,
            funding.funding_time,
        )

    async def save_open_interest(self, oi: Any) -> None:
        payload = {
            "time": oi.timestamp,
            "symbol": oi.symbol,
            "open_interest": oi.open_interest,
        }
        await self._append(
            "OPEN_INTEREST",
            oi.symbol,
            f"open-interest:{oi.symbol}:{self._time_key(oi.timestamp)}",
            payload,
            oi.timestamp,
        )

    async def save_learning_experience(self, record: Any) -> None:
        payload = {
            "experience_id": str(record.experience_id),
            "timestamp": record.timestamp,
            "source": record.source,
            "symbol": record.symbol,
            "decision": record.decision,
            "outcome": record.outcome,
            "reward": record.reward,
            "confidence": record.confidence,
            "quantity": record.quantity,
            "price": record.price,
            "features": record.features,
            "market_state": record.market_state,
            "risk_state": record.risk_state,
            "strategy_version": record.strategy_version,
            "model_version": record.model_version,
            "metadata": record.metadata,
        }
        await self._append(
            "LEARNING_EXPERIENCE",
            record.symbol,
            f"experience:{record.experience_id}",
            payload,
            record.timestamp,
        )

    async def get_recent_klines(
        self, symbol: str, timeframe: str, limit: int = 500
    ) -> list[dict[str, Any]]:
        self._require_initialized()
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT payload::text AS payload
                FROM aitos_market_records
                WHERE record_type = 'KLINE'
                  AND entity_id = $1
                  AND payload->>'timeframe' = $2
                ORDER BY event_time DESC
                LIMIT $3
                """,
                symbol,
                timeframe,
                max(1, int(limit)),
            )
        records = [self._decode_payload(row["payload"]) for row in rows]
        for record in records:
            timestamp = record.get("time")
            if isinstance(timestamp, str):
                record["time"] = self._as_datetime(timestamp)
        return records

    async def _append(
        self,
        record_type: str,
        entity_id: str,
        idempotency_key: str,
        payload: dict[str, Any],
        event_time: Any,
        *,
        replace: bool = False,
    ) -> None:
        self._require_initialized()
        occurred_at = self._as_datetime(event_time)
        encoded = json.dumps(
            payload,
            sort_keys=True,
            default=str,
            separators=(",", ":"),
            allow_nan=False,
        )
        if replace:
            query = """
                INSERT INTO aitos_market_records
                    (record_type, entity_id, idempotency_key, event_time, payload)
                VALUES ($1, $2, $3, $4, $5::jsonb)
                ON CONFLICT (idempotency_key) DO UPDATE
                SET event_time = EXCLUDED.event_time, payload = EXCLUDED.payload
            """
        else:
            query = """
                INSERT INTO aitos_market_records
                    (record_type, entity_id, idempotency_key, event_time, payload)
                VALUES ($1, $2, $3, $4, $5::jsonb)
                ON CONFLICT (idempotency_key) DO NOTHING
            """
        async with self._pool.acquire() as conn:
            await conn.execute(
                query,
                record_type,
                entity_id,
                idempotency_key,
                occurred_at,
                encoded,
            )
        self._last_event_time = occurred_at.isoformat()

    async def record_market_event_deliveries(
        self,
        *,
        stream_key: str,
        consumer_group: str,
        deliveries: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Register a coalesced Redis delivery batch in one PostgreSQL transaction.

        Each row is still durable before the worker projects ClickHouse data and
        before its Redis handler can ACK. Stream-entry identity handles
        redelivery; event identity suppresses duplicate publications.
        """
        self._require_initialized()
        if not str(stream_key).strip() or not str(consumer_group).strip():
            raise ValueError("Redis stream and consumer group must be non-empty")
        if not deliveries:
            return []

        normalized: list[tuple[str, str, str]] = []
        entry_ids: list[str] = []
        event_ids: list[str] = []
        encoded_payloads: list[str] = []
        for delivery in deliveries:
            entry_id = str(delivery.get("entry_id", ""))
            event_id = str(delivery.get("event_id", ""))
            payload = delivery.get("payload")
            if not entry_id.strip() or not event_id.strip():
                raise ValueError("Redis delivery identity fields must be non-empty")
            encoded = json.dumps(
                payload,
                sort_keys=True,
                default=str,
                separators=(",", ":"),
                allow_nan=False,
            )
            normalized.append((entry_id, event_id, encoded))
            entry_ids.append(entry_id)
            event_ids.append(event_id)
            encoded_payloads.append(encoded)

        async with self._pool.acquire() as conn, conn.transaction():
            await conn.execute(
                """
                INSERT INTO aitos_market_event_inbox
                    (stream_key, consumer_group, entry_id, event_id, payload)
                SELECT $1, $2, incoming.entry_id, incoming.event_id,
                       incoming.payload::jsonb
                FROM unnest(
                    $3::text[], $4::text[], $5::text[]
                ) AS incoming(entry_id, event_id, payload)
                ON CONFLICT DO NOTHING
                """,
                stream_key,
                consumer_group,
                entry_ids,
                event_ids,
                encoded_payloads,
            )
            rows = await conn.fetch(
                """
                SELECT stream_key, consumer_group, entry_id, event_id,
                       payload::text AS payload, status, batch_id, batch_position,
                       first_seen_at, projected_at
                FROM aitos_market_event_inbox
                WHERE stream_key = $1 AND consumer_group = $2
                  AND (
                      entry_id = ANY($3::text[])
                      OR event_id = ANY($4::text[])
                  )
                FOR UPDATE
                """,
                stream_key,
                consumer_group,
                entry_ids,
                event_ids,
            )
            by_entry = {str(row["entry_id"]): row for row in rows}
            by_event = {str(row["event_id"]): row for row in rows}
            results: list[dict[str, Any]] = []
            for entry_id, event_id, encoded in normalized:
                entry_row = by_entry.get(entry_id)
                event_row = by_event.get(event_id)
                if entry_row is not None and entry_row["event_id"] != event_id:
                    raise RuntimeError(
                        "Redis stream entry ID was reused for another event"
                    )
                if event_row is None:
                    raise RuntimeError("durable market inbox insert was not observable")
                if entry_row is not None and str(entry_row["entry_id"]) != str(
                    event_row["entry_id"]
                ):
                    raise RuntimeError(
                        "Redis delivery identity conflicts with an existing event"
                    )
                row = event_row
                stored_payload = self._decode_payload(row["payload"])
                stored_encoded = json.dumps(
                    stored_payload,
                    sort_keys=True,
                    default=str,
                    separators=(",", ":"),
                    allow_nan=False,
                )
                if stored_encoded != encoded:
                    raise RuntimeError("event_id was reused with a different payload")
                result = dict(row)
                result["duplicate_delivery"] = str(row["entry_id"]) != entry_id
                results.append(result)
            return results

    async def record_market_event_delivery(
        self,
        *,
        stream_key: str,
        consumer_group: str,
        entry_id: str,
        event_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Compatibility wrapper for a single durable Redis delivery."""
        results = await self.record_market_event_deliveries(
            stream_key=stream_key,
            consumer_group=consumer_group,
            deliveries=[
                {
                    "entry_id": entry_id,
                    "event_id": event_id,
                    "payload": payload,
                }
            ],
        )
        return results[0]

    async def freeze_and_claim_market_event_batch(
        self,
        *,
        stream_key: str,
        consumer_group: str,
        entry_ids: list[str],
        lease_owner: str,
        lease_seconds: float = 120.0,
    ) -> dict[str, Any] | None:
        """Freeze exact inbox membership and acquire its fenced lease atomically.

        Fresh Redis deliveries previously required separate registration, batch
        freeze, and claim transactions. This combines the latter two while
        preserving immutable membership and the PostgreSQL fencing generation.
        """
        self._require_initialized()
        if not str(stream_key).strip() or not str(consumer_group).strip():
            raise ValueError("Redis stream and consumer group must be non-empty")
        if not str(lease_owner).strip():
            raise ValueError("a non-empty lease owner is required")
        requested = list(dict.fromkeys(str(item) for item in entry_ids))
        if not requested or any(not item for item in requested):
            raise ValueError("entry_ids must contain non-empty Redis IDs")
        if len(requested) > 1000:
            raise ValueError("market event batch cannot exceed 1000 entries")
        duration = max(1.0, min(300.0, float(lease_seconds)))
        material = "\n".join([stream_key, consumer_group, *requested]).encode("utf-8")
        batch_id = hashlib.sha256(material).hexdigest()

        async with self._pool.acquire() as conn, conn.transaction():
            existing = await conn.fetchrow(
                """
                SELECT batch_id, expected_count
                FROM aitos_market_event_batches
                WHERE batch_id = $1
                FOR UPDATE
                """,
                batch_id,
            )
            if existing is None:
                rows = await conn.fetch(
                    """
                    SELECT entry_id
                    FROM aitos_market_event_inbox
                    WHERE stream_key = $1 AND consumer_group = $2
                      AND status = 'pending' AND batch_id IS NULL
                      AND entry_id = ANY($3::text[])
                    ORDER BY array_position($3::text[], entry_id)
                    FOR UPDATE SKIP LOCKED
                    """,
                    stream_key,
                    consumer_group,
                    requested,
                )
                if len(rows) != len(requested):
                    return None
                await conn.execute(
                    """
                    INSERT INTO aitos_market_event_batches
                        (batch_id, stream_key, consumer_group, expected_count)
                    VALUES ($1, $2, $3, $4)
                    """,
                    batch_id,
                    stream_key,
                    consumer_group,
                    len(requested),
                )
                item_rows = await conn.fetch(
                    """
                    WITH requested AS (
                        SELECT entry_id, (ordinality - 1)::integer AS ordinal
                        FROM unnest($3::text[]) WITH ORDINALITY
                             AS requested_entries(entry_id, ordinality)
                    ),
                    updated AS (
                        UPDATE aitos_market_event_inbox AS inbox
                        SET status = 'batched',
                            batch_id = $4,
                            batch_position = requested.ordinal,
                            updated_at = now()
                        FROM requested
                        WHERE inbox.stream_key = $1
                          AND inbox.consumer_group = $2
                          AND inbox.entry_id = requested.entry_id
                          AND inbox.status = 'pending'
                          AND inbox.batch_id IS NULL
                        RETURNING inbox.entry_id, inbox.batch_position
                    )
                    INSERT INTO aitos_market_event_batch_items
                        (batch_id, stream_key, consumer_group, entry_id, ordinal)
                    SELECT $4, $1, $2, updated.entry_id, updated.batch_position
                    FROM updated
                    RETURNING entry_id
                    """,
                    stream_key,
                    consumer_group,
                    requested,
                    batch_id,
                )
                if len(item_rows) != len(requested):
                    raise RuntimeError(
                        "durable market inbox batch membership changed during freeze"
                    )
            elif int(existing["expected_count"]) != len(requested):
                raise RuntimeError("durable market batch identity count mismatch")

            claim = await conn.fetchrow(
                """
                UPDATE aitos_market_event_batches
                SET state = 'leased', lease_owner = $2, lease_fence = lease_fence + 1,
                    lease_until = now() + ($3 * interval '1 second'),
                    attempts = attempts + 1, updated_at = now(), last_error = NULL
                WHERE batch_id = $1
                  AND state IN ('pending','leased')
                  AND (state = 'pending' OR lease_until < now())
                RETURNING batch_id, stream_key, consumer_group, expected_count,
                          lease_owner, lease_fence, lease_until, attempts
                """,
                batch_id,
                lease_owner,
                duration,
            )
            if claim is None:
                return {"batch_id": batch_id, "claimed": False}
            items = await conn.fetch(
                """
                SELECT i.entry_id, i.event_id, i.payload::text AS payload,
                       bi.ordinal
                FROM aitos_market_event_batch_items bi
                JOIN aitos_market_event_inbox i
                  ON i.stream_key = bi.stream_key
                 AND i.consumer_group = bi.consumer_group
                 AND i.entry_id = bi.entry_id
                WHERE bi.batch_id = $1
                ORDER BY bi.ordinal
                """,
                batch_id,
            )
            if len(items) != int(claim["expected_count"]):
                raise RuntimeError("durable batch membership is incomplete")
            return {
                **dict(claim),
                "claimed": True,
                "items": [
                    {**dict(item), "payload": self._decode_payload(item["payload"])}
                    for item in items
                ],
            }

    async def create_market_event_batch(
        self,
        *,
        stream_key: str,
        consumer_group: str,
        limit: int = 100,
        entry_ids: list[str] | None = None,
    ) -> dict[str, Any] | None:
        """Atomically freeze batch membership before any projection attempt."""
        self._require_initialized()
        bounded_limit = max(1, min(1000, int(limit)))
        async with self._pool.acquire() as conn, conn.transaction():
            if entry_ids is not None:
                requested = list(dict.fromkeys(str(item) for item in entry_ids))
                if not requested or any(not item for item in requested):
                    raise ValueError("entry_ids must contain non-empty Redis IDs")
                # Lock exact deliveries in a stable order. SKIP LOCKED here
                # turns a normal duplicate-consumer race into a false "missing
                # batch" result, leaving the Redis entry pending for retry.
                rows = await conn.fetch(
                    """
                    SELECT entry_id, event_id
                    FROM aitos_market_event_inbox
                    WHERE stream_key = $1 AND consumer_group = $2
                      AND status = 'pending' AND batch_id IS NULL
                      AND entry_id = ANY($3::text[])
                    ORDER BY entry_id
                    FOR UPDATE
                    """,
                    stream_key,
                    consumer_group,
                    requested,
                )
                if len(rows) != len(requested):
                    # Another consumer may have frozen this exact delivery set
                    # while this worker was registering it. Reuse that durable
                    # batch instead of treating the committed race as data loss.
                    existing_rows = await conn.fetch(
                        """
                        SELECT entry_id, status, batch_id
                        FROM aitos_market_event_inbox
                        WHERE stream_key = $1 AND consumer_group = $2
                          AND entry_id = ANY($3::text[])
                        """,
                        stream_key,
                        consumer_group,
                        requested,
                    )
                    batch_ids = {
                        str(row["batch_id"])
                        for row in existing_rows
                        if row["batch_id"] is not None
                    }
                    if (
                        len(existing_rows) != len(requested)
                        or len(batch_ids) != 1
                        or any(
                            row["status"] not in {"batched", "projected"}
                            or row["batch_id"] is None
                            for row in existing_rows
                        )
                    ):
                        return None
                    existing_batch_id = next(iter(batch_ids))
                    existing_batch = await conn.fetchrow(
                        """
                        SELECT expected_count
                        FROM aitos_market_event_batches
                        WHERE batch_id = $1
                        """,
                        existing_batch_id,
                    )
                    if existing_batch is None:
                        raise RuntimeError(
                            "durable inbox references a missing frozen batch"
                        )
                    return {
                        "batch_id": existing_batch_id,
                        "stream_key": stream_key,
                        "consumer_group": consumer_group,
                        "entry_ids": requested,
                        "expected_count": int(existing_batch["expected_count"]),
                        "reused": True,
                    }
                rows_by_id = {str(row["entry_id"]): row for row in rows}
                rows = [rows_by_id[entry_id] for entry_id in requested]
            else:
                rows = await conn.fetch(
                    """
                    SELECT entry_id, event_id
                    FROM aitos_market_event_inbox
                    WHERE stream_key = $1 AND consumer_group = $2
                      AND status = 'pending' AND batch_id IS NULL
                    ORDER BY first_seen_at, entry_id
                    LIMIT $3
                    FOR UPDATE SKIP LOCKED
                    """,
                    stream_key,
                    consumer_group,
                    bounded_limit,
                )
            if not rows:
                return None
            entry_ids = [str(row["entry_id"]) for row in rows]
            material = "\n".join([stream_key, consumer_group, *entry_ids]).encode(
                "utf-8"
            )
            batch_id = hashlib.sha256(material).hexdigest()
            await conn.execute(
                """
                INSERT INTO aitos_market_event_batches
                    (batch_id, stream_key, consumer_group, expected_count)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (batch_id) DO NOTHING
                """,
                batch_id,
                stream_key,
                consumer_group,
                len(rows),
            )
            item_rows = await conn.fetch(
                """
                WITH requested AS (
                    SELECT entry_id, (ordinality - 1)::integer AS ordinal
                    FROM unnest($3::text[]) WITH ORDINALITY
                         AS requested_entries(entry_id, ordinality)
                ),
                updated AS (
                    UPDATE aitos_market_event_inbox AS inbox
                    SET status = 'batched',
                        batch_id = $4,
                        batch_position = requested.ordinal,
                        updated_at = now()
                    FROM requested
                    WHERE inbox.stream_key = $1
                      AND inbox.consumer_group = $2
                      AND inbox.entry_id = requested.entry_id
                      AND inbox.status = 'pending'
                      AND inbox.batch_id IS NULL
                    RETURNING inbox.entry_id, inbox.batch_position
                )
                INSERT INTO aitos_market_event_batch_items
                    (batch_id, stream_key, consumer_group, entry_id, ordinal)
                SELECT $4, $1, $2, updated.entry_id, updated.batch_position
                FROM updated
                ON CONFLICT DO NOTHING
                RETURNING entry_id
                """,
                stream_key,
                consumer_group,
                entry_ids,
                batch_id,
            )
            if len(item_rows) != len(rows):
                raise RuntimeError(
                    "durable market inbox batch membership changed during freeze"
                )
            return {
                "batch_id": batch_id,
                "stream_key": stream_key,
                "consumer_group": consumer_group,
                "entry_ids": entry_ids,
                "expected_count": len(rows),
            }

    async def list_pending_market_event_streams(
        self, *, min_age_seconds: float = 30.0, limit: int = 100
    ) -> list[dict[str, str]]:
        """List streams with old unbatched inbox rows for independent recovery."""
        self._require_initialized()
        age = max(1.0, min(3600.0, float(min_age_seconds)))
        bounded_limit = max(1, min(1000, int(limit)))
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT stream_key, consumer_group
                FROM aitos_market_event_inbox
                WHERE status = 'pending' AND batch_id IS NULL
                  AND first_seen_at <= now() - ($1 * interval '1 second')
                ORDER BY stream_key, consumer_group
                LIMIT $2
                """,
                age,
                bounded_limit,
            )
        return [dict(row) for row in rows]

    async def list_recoverable_market_event_batches(
        self, *, min_age_seconds: float = 30.0, limit: int = 50
    ) -> list[dict[str, str]]:
        """List pending or lease-expired batches left by interrupted projectors."""
        self._require_initialized()
        age = max(1.0, min(3600.0, float(min_age_seconds)))
        bounded_limit = max(1, min(500, int(limit)))
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT batch_id, stream_key, consumer_group
                FROM aitos_market_event_batches
                WHERE (state = 'pending' AND updated_at <=
                       now() - ($1 * interval '1 second'))
                   OR (state = 'leased' AND lease_until < now())
                ORDER BY updated_at, batch_id
                LIMIT $2
                """,
                age,
                bounded_limit,
            )
        return [dict(row) for row in rows]

    async def purge_projected_market_event_history(
        self, *, retention_seconds: float = 86_400.0, batch_limit: int = 2_000
    ) -> dict[str, int]:
        """Delete only fully projected inbox batches older than the replay window.

        ClickHouse is the historical projection. PostgreSQL inbox rows are a
        bounded delivery/recovery journal, not a second permanent event store.
        Pending, batched, leased, failed, and dead-letter records are never
        eligible for retention cleanup.
        """
        self._require_initialized()
        retention = max(3_600.0, min(30 * 86_400.0, float(retention_seconds)))
        limit = max(1, min(10_000, int(batch_limit)))
        async with self._pool.acquire() as conn, conn.transaction():
            rows = await conn.fetch(
                """
                SELECT batch_id
                FROM aitos_market_event_batches
                WHERE state = 'projected'
                  AND projected_at < now() - ($1 * interval '1 second')
                ORDER BY projected_at, batch_id
                LIMIT $2
                FOR UPDATE SKIP LOCKED
                """,
                retention,
                limit,
            )
            batch_ids = [str(row["batch_id"]) for row in rows]
            if not batch_ids:
                return {
                    "batches_deleted": 0,
                    "batch_items_deleted": 0,
                    "inbox_rows_deleted": 0,
                }

            item_result = await conn.execute(
                "DELETE FROM aitos_market_event_batch_items WHERE batch_id = ANY($1::text[])",
                batch_ids,
            )
            inbox_result = await conn.execute(
                """DELETE FROM aitos_market_event_inbox
                WHERE batch_id = ANY($1::text[]) AND status = 'projected'
                  AND projected_at < now() - ($2 * interval '1 second')""",
                batch_ids,
                retention,
            )
            batch_result = await conn.execute(
                """DELETE FROM aitos_market_event_batches
                WHERE batch_id = ANY($1::text[]) AND state = 'projected'
                  AND projected_at < now() - ($2 * interval '1 second')""",
                batch_ids,
                retention,
            )

        def affected(result: str) -> int:
            try:
                return int(result.rsplit(" ", 1)[-1])
            except (TypeError, ValueError):
                return 0

        return {
            "batches_deleted": affected(batch_result),
            "batch_items_deleted": affected(item_result),
            "inbox_rows_deleted": affected(inbox_result),
        }

    async def get_market_event_batch_state(self, *, batch_id: str) -> str | None:
        """Read a batch state so duplicate Redis deliveries can observe completion."""
        self._require_initialized()
        async with self._pool.acquire() as conn:
            value = await conn.fetchval(
                "SELECT state FROM aitos_market_event_batches WHERE batch_id = $1",
                batch_id,
            )
        return str(value) if value is not None else None

    async def claim_market_event_batch(
        self,
        *,
        batch_id: str,
        lease_owner: str,
        lease_seconds: float = 30.0,
    ) -> dict[str, Any] | None:
        """Claim a fixed batch with a PostgreSQL-allocated fencing generation."""
        self._require_initialized()
        if not lease_owner.strip():
            raise ValueError("a non-empty lease owner is required")
        duration = max(1.0, min(300.0, float(lease_seconds)))
        async with self._pool.acquire() as conn, conn.transaction():
            batch = await conn.fetchrow(
                """
                UPDATE aitos_market_event_batches
                SET state = 'leased', lease_owner = $2, lease_fence = lease_fence + 1,
                    lease_until = now() + ($3 * interval '1 second'),
                    attempts = attempts + 1, updated_at = now(), last_error = NULL
                WHERE batch_id = $1
                  AND state IN ('pending','leased')
                  AND (state = 'pending' OR lease_until < now())
                RETURNING batch_id, stream_key, consumer_group, expected_count,
                          lease_owner, lease_fence, lease_until, attempts
                """,
                batch_id,
                lease_owner,
                duration,
            )
            if batch is None:
                return None
            items = await conn.fetch(
                """
                SELECT i.entry_id, i.event_id, i.payload::text AS payload,
                       bi.ordinal
                FROM aitos_market_event_batch_items bi
                JOIN aitos_market_event_inbox i
                  ON i.stream_key = bi.stream_key
                 AND i.consumer_group = bi.consumer_group
                 AND i.entry_id = bi.entry_id
                WHERE bi.batch_id = $1
                ORDER BY bi.ordinal
                """,
                batch_id,
            )
            if len(items) != int(batch["expected_count"]):
                raise RuntimeError("durable batch membership is incomplete")
            return {
                **dict(batch),
                "items": [
                    {**dict(item), "payload": self._decode_payload(item["payload"])}
                    for item in items
                ],
            }

    async def renew_market_event_batch_lease(
        self,
        *,
        batch_id: str,
        lease_owner: str,
        lease_fence: int,
        lease_seconds: float = 120.0,
    ) -> bool:
        """Extend a live lease without allowing an expired/stale owner to revive it."""
        self._require_initialized()
        duration = max(1.0, min(300.0, float(lease_seconds)))
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE aitos_market_event_batches
                SET lease_until = now() + ($4 * interval '1 second'),
                    updated_at = now()
                WHERE batch_id = $1 AND state = 'leased'
                  AND lease_owner = $2 AND lease_fence = $3
                  AND lease_until > now()
                RETURNING lease_until
                """,
                batch_id,
                lease_owner,
                int(lease_fence),
                duration,
            )
        return row is not None

    async def complete_market_event_batch(
        self, *, batch_id: str, lease_owner: str, lease_fence: int
    ) -> int:
        """Mark projection complete only for the current, unexpired batch owner."""
        self._require_initialized()
        async with self._pool.acquire() as conn, conn.transaction():
            batch = await conn.fetchrow(
                """
                UPDATE aitos_market_event_batches
                SET state = 'projected', projected_at = now(), updated_at = now(),
                    lease_until = NULL
                WHERE batch_id = $1 AND state = 'leased'
                  AND lease_owner = $2 AND lease_fence = $3
                  AND lease_until > now()
                RETURNING expected_count
                """,
                batch_id,
                lease_owner,
                int(lease_fence),
            )
            if batch is None:
                raise RuntimeError("stale or expired market batch fence")
            result = await conn.execute(
                """
                UPDATE aitos_market_event_inbox
                SET status = 'projected', projected_at = now(), updated_at = now()
                WHERE batch_id = $1 AND status = 'batched'
                """,
                batch_id,
            )
            completed = int(result.rsplit(" ", 1)[-1])
            if completed != int(batch["expected_count"]):
                raise RuntimeError("market batch completion count mismatch")
            return completed

    async def release_market_event_batch(
        self, *, batch_id: str, lease_owner: str, lease_fence: int, error: str
    ) -> bool:
        """Release a failed projection for lease-expiry recovery without changing membership."""
        self._require_initialized()
        async with self._pool.acquire() as conn:
            result = await conn.execute(
                """
                UPDATE aitos_market_event_batches
                SET state = 'pending', lease_owner = NULL, lease_until = NULL,
                    updated_at = now(), last_error = $4
                WHERE batch_id = $1 AND state = 'leased'
                  AND lease_owner = $2 AND lease_fence = $3
                """,
                batch_id,
                lease_owner,
                int(lease_fence),
                str(error)[:1000],
            )
        return result.endswith(" 1")

    @staticmethod
    def _decode_payload(value: Any) -> dict[str, Any]:
        if isinstance(value, str):
            decoded = json.loads(value)
            return decoded if isinstance(decoded, dict) else {"value": decoded}
        return dict(value)

    @staticmethod
    def _as_datetime(value: Any) -> datetime:
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        raise TypeError("market record event_time must be datetime or ISO timestamp")

    @classmethod
    def _time_key(cls, value: Any) -> str:
        return cls._as_datetime(value).isoformat()

    async def _query(
        self, sql: str, parameters: dict[str, Any]
    ) -> list[dict[str, Any]]:
        raise UnsupportedStorageCapabilityError(
            "arbitrary ClickHouse SQL queries are not supported by the "
            "PostgreSQL paper-runtime adapter"
        )

    def _require_initialized(self) -> None:
        if not self._initialized or self._pool is None:
            raise RuntimeError("PostgresMarketDataRepository is not initialized")
