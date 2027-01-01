from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from aitos.data.postgres_repository import PostgresMarketDataRepository
from aitos.journal.models import JournalEntry, JournalEntryType
from aitos.journal.postgres_repository import PostgresJournalRepository
from aitos.models.market import Kline


@pytest.mark.asyncio
async def test_postgres_market_and_journal_round_trip():
    dsn = os.getenv("AITOS_TEST_POSTGRES_URL")
    if not dsn:
        pytest.skip("AITOS_TEST_POSTGRES_URL is not configured")

    token = uuid.uuid4().hex[:10].upper()
    symbol = f"IT{token}USDT"
    trade_id = f"trade-{token}"
    decision_id = f"decision-{token}"
    opened = datetime.now(timezone.utc).replace(microsecond=0)
    closed = opened + timedelta(minutes=1)

    market = PostgresMarketDataRepository(dsn)
    journal = PostgresJournalRepository(dsn)
    retry_market = PostgresMarketDataRepository(dsn)
    retry_journal = PostgresJournalRepository(dsn)
    # Independent adapter pools race through the same migration lock. The
    # schema must be created once and every process must observe the same
    # committed migration version.
    await asyncio.gather(
        market.initialize({}),
        journal.initialize({}),
        retry_market.initialize({}),
        retry_journal.initialize({}),
    )
    try:
        async with market._pool.acquire() as conn:
            migration_rows = await conn.fetch(
                "SELECT version, name, checksum FROM aitos_schema_migrations "
                "ORDER BY version"
            )
        assert [(row["version"], row["name"]) for row in migration_rows] == [
            (1, "operational_and_market_records"),
            (2, "canonical_scope_keyed_oms"),
            (3, "clickhouse_legacy_import_evidence"),
            (4, "canonical_oms_financial_ledger"),
            (5, "canonical_postgres_execution_intents"),
            (6, "canonical_oms_outbox_leases"),
            (7, "canonical_postgres_protection_recovery"),
            (8, "durable_market_event_inbox_and_batches"),
            (9, "durable_market_inbox_projected_retention_indexes"),
            (10, "durable_market_inbox_projected_batch_lookup_index"),
        ]
        async with market._pool.acquire() as conn:
            index_exists = await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM pg_indexes "
                "WHERE schemaname = 'public' "
                "AND indexname = 'idx_aitos_market_inbox_projected_batch')"
            )
        assert index_exists is True
        assert len(migration_rows[0]["checksum"]) == 64
        initial = Kline(
            symbol=symbol,
            timeframe="1m",
            open_time=opened,
            close_time=closed,
            open=100.0,
            high=102.0,
            low=99.0,
            close=101.0,
            volume=10.0,
            quote_volume=1000.0,
            trades_count=12,
            taker_buy_volume=6.0,
            taker_buy_quote_volume=600.0,
        )
        updated = Kline(
            symbol=symbol,
            timeframe="1m",
            open_time=opened,
            close_time=closed,
            open=100.0,
            high=103.0,
            low=99.0,
            close=102.0,
            volume=12.0,
            quote_volume=1200.0,
            trades_count=14,
            taker_buy_volume=7.0,
            taker_buy_quote_volume=700.0,
        )
        await market.save_kline(initial)
        await market.save_kline(updated)
        klines = await market.get_recent_klines(symbol, "1m", limit=10)
        assert len(klines) == 1
        assert klines[0]["close"] == 102.0
        assert isinstance(klines[0]["time"], datetime)

        snapshot = {"trade_id": trade_id, "state": "OPEN", "quantity": 0.25}
        await journal.save_trade_snapshot(snapshot)
        await journal.save_trade_snapshot(snapshot)
        entry = JournalEntry(
            trade_id=trade_id,
            entry_type=JournalEntryType.PRE_TRADE,
            market_context={"symbol": symbol, "timeframe": "1m"},
        )
        await journal.save_journal_entry(entry)
        await journal.save_journal_entry(entry)
        decision_snapshot = {"candidate_id": token, "symbol": symbol}
        # Simulate a process dying after PostgreSQL committed but before the
        # caller received its acknowledgement. A fresh adapter retry must
        # collide with the durable idempotency key rather than append twice.
        async with retry_journal._pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO aitos_operational_records
                    (record_type, entity_id, idempotency_key, recorded_at, payload)
                VALUES ('DECISION', $1, $2, $3, $4::jsonb)
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                decision_id,
                f"decision:{decision_id}",
                opened,
                json.dumps(decision_snapshot),
            )
        await journal.save_decision(decision_id, decision_snapshot)
        await journal.link_trade(decision_id, {"trade_id": trade_id, "symbol": symbol})
        await journal.attribute_outcome(
            decision_id,
            {
                "trade_id": trade_id,
                "pnl": 1.5,
                "risk_amount_usd": 0.5,
                "entry_time": opened.isoformat(),
                "exit_time": closed.isoformat(),
            },
        )

        # Concurrent retries through independent pools must remain idempotent.
        await asyncio.gather(
            *(retry_market.save_kline(updated) for _ in range(12)),
            *(retry_journal.save_trade_snapshot(snapshot) for _ in range(12)),
            *(retry_journal.save_journal_entry(entry) for _ in range(12)),
            *(
                retry_journal.save_decision(
                    decision_id, {"candidate_id": token, "symbol": symbol}
                )
                for _ in range(12)
            ),
        )

        journal_entries = await journal.get_journal_entries_for_trade(trade_id)
        decision_records = await journal.get_records(decision_id)
        trade_records = await journal.get_trade_records(trade_id)
        assert len(journal_entries) == 1
        assert {row["record_type"] for row in decision_records} >= {
            "DECISION",
            "TRADE_LINK",
            "OUTCOME",
        }
        outcome = next(
            row for row in decision_records if row["record_type"] == "OUTCOME"
        )
        assert outcome["r_multiple"] == 3.0
        assert outcome["holding_seconds"] == 60.0
        assert any(row["record_type"] == "TRADE_LINK" for row in trade_records)

        # Simulate process restart: close every pool, construct fresh adapters,
        # and verify persisted state and idempotency survive reconnection.
        await market.shutdown()
        await journal.shutdown()
        await retry_market.shutdown()
        await retry_journal.shutdown()

        market = PostgresMarketDataRepository(dsn)
        journal = PostgresJournalRepository(dsn)
        await market.initialize({})
        await journal.initialize({})
        persisted_klines = await market.get_recent_klines(symbol, "1m", limit=10)
        persisted_entries = await journal.get_journal_entries_for_trade(trade_id)
        persisted_decisions = await journal.get_records(decision_id)
        assert len(persisted_klines) == 1
        assert persisted_klines[0]["close"] == 102.0
        assert len(persisted_entries) == 1
        assert {row["record_type"] for row in persisted_decisions} >= {
            "DECISION",
            "TRADE_LINK",
            "OUTCOME",
        }
        await journal.save_journal_entry(entry)
        await journal.save_decision(decision_id, decision_snapshot)
        assert len(await journal.get_journal_entries_for_trade(trade_id)) == 1
        recovered_decisions = await journal.get_records(decision_id)
        assert sum(row["record_type"] == "DECISION" for row in recovered_decisions) == 1

        # A database created by a newer application build must fail closed.
        async with journal._pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO aitos_schema_migrations (version, name, checksum)
                VALUES (999, 'future_migration', repeat('0', 64))
                """
            )
        future_probe = PostgresJournalRepository(dsn)
        try:
            with pytest.raises(RuntimeError, match="newer than this AITOS build"):
                await future_probe.initialize({})
        finally:
            await future_probe.shutdown()
            async with journal._pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM aitos_schema_migrations WHERE version = 999"
                )
    finally:
        if market._pool is not None:
            async with market._pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM aitos_market_records WHERE entity_id = $1", symbol
                )
        if journal._pool is not None:
            async with journal._pool.acquire() as conn:
                await conn.execute(
                    """
                    DELETE FROM aitos_operational_records
                    WHERE entity_id IN ($1, $2) OR payload->>'trade_id' = $1
                    """,
                    trade_id,
                    decision_id,
                )
        await market.shutdown()
        await journal.shutdown()
        await retry_market.shutdown()
        await retry_journal.shutdown()


@pytest.mark.asyncio
async def test_postgres_market_inbox_bulk_registration_and_batch_projection():
    dsn = os.getenv("AITOS_TEST_POSTGRES_URL")
    if not dsn:
        pytest.skip("AITOS_TEST_POSTGRES_URL is not configured")

    token = uuid.uuid4().hex
    stream_key = f"stream:market.trade.BULK-{token}"
    group = f"market-inbox-bulk-{token}"
    market = PostgresMarketDataRepository(dsn)
    await market.initialize({})
    deliveries = [
        {
            "entry_id": "1-0",
            "event_id": "bulk-event-1",
            "payload": {"event_id": "bulk-event-1", "symbol": "BTCUSDT", "price": 100},
        },
        {
            "entry_id": "2-0",
            "event_id": "bulk-event-2",
            "payload": {"event_id": "bulk-event-2", "symbol": "ETHUSDT", "price": 200},
        },
    ]
    try:
        registered = await market.record_market_event_deliveries(
            stream_key=stream_key,
            consumer_group=group,
            deliveries=deliveries,
        )
        assert len(registered) == 2
        assert [item["status"] for item in registered] == ["pending", "pending"]
        assert [item["duplicate_delivery"] for item in registered] == [False, False]

        retried = await market.record_market_event_deliveries(
            stream_key=stream_key,
            consumer_group=group,
            deliveries=deliveries,
        )
        assert [item["entry_id"] for item in retried] == ["1-0", "2-0"]
        assert [item["duplicate_delivery"] for item in retried] == [False, False]

        duplicate = await market.record_market_event_deliveries(
            stream_key=stream_key,
            consumer_group=group,
            deliveries=[
                {
                    "entry_id": "3-0",
                    "event_id": "bulk-event-1",
                    "payload": deliveries[0]["payload"],
                }
            ],
        )
        assert duplicate[0]["duplicate_delivery"] is True
        assert duplicate[0]["entry_id"] == "1-0"

        with pytest.raises(RuntimeError, match="different payload"):
            await market.record_market_event_deliveries(
                stream_key=stream_key,
                consumer_group=group,
                deliveries=[
                    {
                        "entry_id": "4-0",
                        "event_id": "bulk-event-1",
                        "payload": {
                            "event_id": "bulk-event-1",
                            "symbol": "BTCUSDT",
                            "price": 999,
                        },
                    }
                ],
            )

        batch = await market.create_market_event_batch(
            stream_key=stream_key,
            consumer_group=group,
            entry_ids=["1-0", "2-0"],
        )
        assert batch is not None
        assert batch["expected_count"] == 2
        claim = await market.claim_market_event_batch(
            batch_id=batch["batch_id"],
            lease_owner="bulk-inbox-test",
            lease_seconds=30,
        )
        assert claim is not None
        assert len(claim["items"]) == 2
        assert (
            await market.complete_market_event_batch(
                batch_id=batch["batch_id"],
                lease_owner="bulk-inbox-test",
                lease_fence=claim["lease_fence"],
            )
            == 2
        )

        projected = await market.record_market_event_deliveries(
            stream_key=stream_key,
            consumer_group=group,
            deliveries=deliveries,
        )
        assert [item["status"] for item in projected] == ["projected", "projected"]
    finally:
        async with market._pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM aitos_market_event_batch_items WHERE stream_key = $1",
                stream_key,
            )
            await conn.execute(
                "DELETE FROM aitos_market_event_inbox WHERE stream_key = $1",
                stream_key,
            )
            await conn.execute(
                "DELETE FROM aitos_market_event_batches WHERE stream_key = $1",
                stream_key,
            )
        await market.shutdown()


@pytest.mark.asyncio
async def test_postgres_market_inbox_freeze_and_claim_is_atomic_and_fenced():
    dsn = os.getenv("AITOS_TEST_POSTGRES_URL")
    if not dsn:
        pytest.skip("AITOS_TEST_POSTGRES_URL is not configured")

    token = uuid.uuid4().hex
    stream_key = f"stream:market.trade.atomic-{token}"
    group = f"market-inbox-atomic-{token}"
    market = PostgresMarketDataRepository(dsn)
    await market.initialize({})
    deliveries = [
        {
            "entry_id": "1-0",
            "event_id": f"atomic-event-1-{token}",
            "payload": {
                "event_id": f"atomic-event-1-{token}",
                "symbol": "BTCUSDT",
                "price": 100,
            },
        },
        {
            "entry_id": "2-0",
            "event_id": f"atomic-event-2-{token}",
            "payload": {
                "event_id": f"atomic-event-2-{token}",
                "symbol": "LTCUSDT",
                "price": 200,
            },
        },
    ]
    try:
        registered = await market.record_market_event_deliveries(
            stream_key=stream_key,
            consumer_group=group,
            deliveries=deliveries,
        )
        assert [item["status"] for item in registered] == ["pending", "pending"]

        first = await market.freeze_and_claim_market_event_batch(
            stream_key=stream_key,
            consumer_group=group,
            entry_ids=["1-0", "2-0"],
            lease_owner="atomic-worker-a",
            lease_seconds=30,
        )
        assert first is not None
        assert first["claimed"] is True
        assert first["expected_count"] == 2
        assert len(first["items"]) == 2
        assert first["lease_fence"] > 0

        concurrent = await market.freeze_and_claim_market_event_batch(
            stream_key=stream_key,
            consumer_group=group,
            entry_ids=["1-0", "2-0"],
            lease_owner="atomic-worker-b",
            lease_seconds=30,
        )
        assert concurrent is not None
        assert concurrent["batch_id"] == first["batch_id"]
        assert concurrent["claimed"] is False

        async with market._pool.acquire() as conn:
            await conn.execute(
                "UPDATE aitos_market_event_batches SET lease_until = now() - interval '1 second' "
                "WHERE batch_id = $1",
                first["batch_id"],
            )
        takeover = await market.freeze_and_claim_market_event_batch(
            stream_key=stream_key,
            consumer_group=group,
            entry_ids=["1-0", "2-0"],
            lease_owner="atomic-worker-b",
            lease_seconds=30,
        )
        assert takeover is not None
        assert takeover["claimed"] is True
        assert takeover["lease_fence"] > first["lease_fence"]

        with pytest.raises(RuntimeError, match="stale or expired"):
            await market.complete_market_event_batch(
                batch_id=first["batch_id"],
                lease_owner="atomic-worker-a",
                lease_fence=first["lease_fence"],
            )
        assert (
            await market.complete_market_event_batch(
                batch_id=takeover["batch_id"],
                lease_owner="atomic-worker-b",
                lease_fence=takeover["lease_fence"],
            )
            == 2
        )
        projected = await market.record_market_event_deliveries(
            stream_key=stream_key,
            consumer_group=group,
            deliveries=deliveries,
        )
        assert [item["status"] for item in projected] == ["projected", "projected"]
    finally:
        async with market._pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM aitos_market_event_batch_items WHERE stream_key = $1",
                stream_key,
            )
            await conn.execute(
                "DELETE FROM aitos_market_event_inbox WHERE stream_key = $1",
                stream_key,
            )
            await conn.execute(
                "DELETE FROM aitos_market_event_batches WHERE stream_key = $1",
                stream_key,
            )
        await market.shutdown()


@pytest.mark.asyncio
async def test_postgres_market_event_batch_freeze_is_idempotent_under_concurrency():
    dsn = os.getenv("AITOS_TEST_POSTGRES_URL")
    if not dsn:
        pytest.skip("AITOS_TEST_POSTGRES_URL is not configured")

    token = uuid.uuid4().hex
    stream_key = f"stream:market.trade.batch-race-{token}"
    group = f"market-inbox-batch-race-{token}"
    first = PostgresMarketDataRepository(dsn)
    second = PostgresMarketDataRepository(dsn)
    await asyncio.gather(first.initialize({}), second.initialize({}))
    deliveries = [
        {
            "entry_id": f"1700000000000-{index}",
            "event_id": f"batch-race-event-{token}-{index}",
            "payload": {
                "event_id": f"batch-race-event-{token}-{index}",
                "symbol": "BTCUSDT",
                "price": 100 + index,
            },
        }
        for index in range(1, 4)
    ]
    try:
        registered = await first.record_market_event_deliveries(
            stream_key=stream_key,
            consumer_group=group,
            deliveries=deliveries,
        )
        assert len(registered) == len(deliveries)
        batches = await asyncio.gather(
            first.create_market_event_batch(
                stream_key=stream_key,
                consumer_group=group,
                entry_ids=[item["entry_id"] for item in deliveries],
            ),
            second.create_market_event_batch(
                stream_key=stream_key,
                consumer_group=group,
                entry_ids=[item["entry_id"] for item in deliveries],
            ),
        )
        assert all(batch is not None for batch in batches)
        assert batches[0]["batch_id"] == batches[1]["batch_id"]
        assert batches[0]["expected_count"] == len(deliveries)
        assert batches[1]["expected_count"] == len(deliveries)
    finally:
        async with first._pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM aitos_market_event_batch_items WHERE stream_key = $1",
                stream_key,
            )
            await conn.execute(
                "DELETE FROM aitos_market_event_inbox WHERE stream_key = $1",
                stream_key,
            )
            await conn.execute(
                "DELETE FROM aitos_market_event_batches WHERE stream_key = $1",
                stream_key,
            )
        await asyncio.gather(first.shutdown(), second.shutdown())


@pytest.mark.asyncio
async def test_postgres_market_inbox_survives_redelivery_and_fenced_batch_takeover():
    dsn = os.getenv("AITOS_TEST_POSTGRES_URL")
    if not dsn:
        pytest.skip("AITOS_TEST_POSTGRES_URL is not configured")

    token = uuid.uuid4().hex
    stream_key = f"stream:market.trade.INBOX-{token}"
    group = f"market-inbox-test-{token}"
    market = PostgresMarketDataRepository(dsn)
    restarted = PostgresMarketDataRepository(dsn)
    await asyncio.gather(market.initialize({}), restarted.initialize({}))
    payload = {"event_id": "event-1", "symbol": "BTCUSDT", "trade": {"price": 100}}
    try:
        first = await market.record_market_event_delivery(
            stream_key=stream_key,
            consumer_group=group,
            entry_id="1-0",
            event_id="event-1",
            payload=payload,
        )
        assert first["status"] == "pending"
        assert first["duplicate_delivery"] is False

        # Simulate process death after PostgreSQL commit but before Redis ACK.
        await market.shutdown()
        market = PostgresMarketDataRepository(dsn)
        await market.initialize({})

        # Lost caller acknowledgement: retrying the same Redis identity is idempotent.
        retry = await restarted.record_market_event_delivery(
            stream_key=stream_key,
            consumer_group=group,
            entry_id="1-0",
            event_id="event-1",
            payload=payload,
        )
        assert retry["entry_id"] == "1-0"
        assert retry["status"] == "pending"
        async with restarted._pool.acquire() as conn:
            await conn.execute(
                "UPDATE aitos_market_event_inbox SET first_seen_at = now() - interval '2 seconds' "
                "WHERE stream_key = $1 AND consumer_group = $2 AND entry_id = '1-0'",
                stream_key,
                group,
            )
        pending_streams = await restarted.list_pending_market_event_streams(
            min_age_seconds=1
        )
        assert {item["stream_key"] for item in pending_streams} == {stream_key}

        # A duplicate publication with a new Redis ID resolves to the same
        # durable event identity; it must not create a second inbox row.
        duplicate = await restarted.record_market_event_delivery(
            stream_key=stream_key,
            consumer_group=group,
            entry_id="2-0",
            event_id="event-1",
            payload=payload,
        )
        assert duplicate["duplicate_delivery"] is True
        assert duplicate["entry_id"] == "1-0"

        batch = await market.create_market_event_batch(
            stream_key=stream_key, consumer_group=group, limit=10
        )
        assert batch is not None
        assert batch["entry_ids"] == ["1-0"]
        async with restarted._pool.acquire() as conn:
            await conn.execute(
                "UPDATE aitos_market_event_batches SET updated_at = now() - interval '2 seconds' "
                "WHERE batch_id = $1",
                batch["batch_id"],
            )
        recoverable_batches = await restarted.list_recoverable_market_event_batches(
            min_age_seconds=1
        )
        assert batch["batch_id"] in {item["batch_id"] for item in recoverable_batches}
        first_claim = await market.claim_market_event_batch(
            batch_id=batch["batch_id"],
            lease_owner="worker-a",
            lease_seconds=30,
        )
        assert first_claim is not None
        assert first_claim["lease_fence"] > 0
        first_fence = first_claim["lease_fence"]
        assert first_claim["items"][0]["event_id"] == "event-1"
        assert await market.renew_market_event_batch_lease(
            batch_id=batch["batch_id"],
            lease_owner="worker-a",
            lease_fence=first_fence,
            lease_seconds=30,
        )
        assert not await restarted.renew_market_event_batch_lease(
            batch_id=batch["batch_id"],
            lease_owner="wrong-owner",
            lease_fence=first_fence,
            lease_seconds=30,
        )

        # Simulate lease expiry and a process takeover with a higher Redis fence.
        async with restarted._pool.acquire() as conn:
            await conn.execute(
                "UPDATE aitos_market_event_batches SET lease_until = now() - interval '1 second' "
                "WHERE batch_id = $1",
                batch["batch_id"],
            )
        assert not await market.renew_market_event_batch_lease(
            batch_id=batch["batch_id"],
            lease_owner="worker-a",
            lease_fence=first_fence,
            lease_seconds=30,
        )
        takeovers = await asyncio.gather(
            restarted.claim_market_event_batch(
                batch_id=batch["batch_id"],
                lease_owner="worker-b",
                lease_seconds=30,
            ),
            market.claim_market_event_batch(
                batch_id=batch["batch_id"],
                lease_owner="worker-c",
                lease_seconds=30,
            ),
        )
        winners = [claim for claim in takeovers if claim is not None]
        assert len(winners) == 1
        second_claim = winners[0]
        assert len(second_claim["items"]) == 1
        winning_owner = second_claim["lease_owner"]
        winning_fence = second_claim["lease_fence"]
        assert winning_fence > first_fence

        # The expired owner cannot commit projection completion after takeover.
        with pytest.raises(RuntimeError, match="stale or expired"):
            await market.complete_market_event_batch(
                batch_id=batch["batch_id"], lease_owner="worker-a", lease_fence=1
            )
        assert (
            await restarted.complete_market_event_batch(
                batch_id=batch["batch_id"],
                lease_owner=winning_owner,
                lease_fence=winning_fence,
            )
            == 1
        )

        after_restart = await market.record_market_event_delivery(
            stream_key=stream_key,
            consumer_group=group,
            entry_id="1-0",
            event_id="event-1",
            payload=payload,
        )
        assert after_restart["status"] == "projected"
        async with market._pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM aitos_market_event_inbox "
                "WHERE stream_key = $1 AND consumer_group = $2 AND event_id = $3",
                stream_key,
                group,
                "event-1",
            )
        assert count == 1
        pending = await market.record_market_event_delivery(
            stream_key=stream_key,
            consumer_group=group,
            entry_id="3-0",
            event_id="event-pending",
            payload={"event_id": "event-pending", "symbol": "ETHUSDT"},
        )
        assert pending["status"] == "pending"
        async with market._pool.acquire() as conn:
            await conn.execute(
                "UPDATE aitos_market_event_batches SET projected_at = now() - interval '2 days' "
                "WHERE batch_id = $1",
                batch["batch_id"],
            )
            await conn.execute(
                "UPDATE aitos_market_event_inbox SET projected_at = now() - interval '2 days' "
                "WHERE stream_key = $1 AND consumer_group = $2 AND entry_id = '1-0'",
                stream_key,
                group,
            )
        purged = await market.purge_projected_market_event_history(
            retention_seconds=86_400, batch_limit=10
        )
        assert purged == {
            "batches_deleted": 1,
            "batch_items_deleted": 1,
            "inbox_rows_deleted": 1,
        }
        assert (
            await market.get_market_event_batch_state(batch_id=batch["batch_id"])
            is None
        )
        async with market._pool.acquire() as conn:
            remaining = await conn.fetchrow(
                "SELECT status FROM aitos_market_event_inbox "
                "WHERE stream_key = $1 AND consumer_group = $2 AND entry_id = '3-0'",
                stream_key,
                group,
            )
        assert remaining is not None and remaining["status"] == "pending"
    finally:
        async with market._pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM aitos_market_event_batch_items WHERE stream_key = $1",
                stream_key,
            )
            await conn.execute(
                "DELETE FROM aitos_market_event_inbox WHERE stream_key = $1",
                stream_key,
            )
            await conn.execute(
                "DELETE FROM aitos_market_event_batches WHERE stream_key = $1",
                stream_key,
            )
        await market.shutdown()
        await restarted.shutdown()
