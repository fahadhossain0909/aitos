from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace

import pytest

from aitos import runtime_connections
from aitos.resilience import RetryExhaustedError


class FakeRedis:
    def __init__(self) -> None:
        self.ping_count = 0

    async def ping(self) -> bool:
        self.ping_count += 1
        return True


class FakeLogger:
    def __init__(self) -> None:
        self.errors: list[tuple[str, object]] = []
        self.warnings: list[tuple[str, object]] = []

    def error(self, message: str, error: object | None = None) -> None:
        self.errors.append((message, error))

    def warning(self, message: str, error: object | None = None) -> None:
        self.warnings.append((message, error))


@pytest.mark.asyncio
async def test_connect_redis_with_retry_returns_pinged_client(monkeypatch) -> None:
    client = FakeRedis()
    settings = SimpleNamespace(
        redis=SimpleNamespace(url="redis://localhost:6379/0", max_connections=16)
    )
    logger = FakeLogger()
    calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    def fake_from_url(*args, **kwargs):
        calls.append((args, kwargs))
        return client

    monkeypatch.setattr(runtime_connections.Redis, "from_url", fake_from_url)

    result = await runtime_connections.connect_redis_with_retry(settings, logger=logger)

    assert result is client
    assert client.ping_count == 1
    assert calls == [
        (
            ("redis://localhost:6379/0",),
            {
                "max_connections": 16,
                "socket_connect_timeout": 5.0,
                "socket_timeout": 10.0,
            },
        )
    ]
    assert logger.errors == []


@pytest.mark.asyncio
async def test_connect_redis_with_retry_exits_after_retries_exhausted(
    monkeypatch,
) -> None:
    settings = SimpleNamespace(
        redis=SimpleNamespace(url="redis://localhost:6379/0", max_connections=16)
    )
    logger = FakeLogger()
    failure = RetryExhaustedError(5, ConnectionError("redis unavailable"))

    async def fail_retry(*args, **kwargs):
        raise failure

    monkeypatch.setattr(runtime_connections, "retry_with_backoff", fail_retry)

    with pytest.raises(SystemExit) as exc_info:
        await runtime_connections.connect_redis_with_retry(settings, logger=logger)

    assert exc_info.value.code == 1
    assert logger.errors == [("could not connect to Redis: %s", failure)]


class FakeRepository:
    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs
        self.initialized = False
        self.shutdown_count = 0

    async def initialize(self, config) -> None:
        self.initialized = True

    async def shutdown(self) -> None:
        self.shutdown_count += 1


@pytest.mark.asyncio
async def test_connect_clickhouse_repositories_initializes_both(monkeypatch) -> None:
    from aitos.data import repository as data_repository
    from aitos.journal import repository as journal_repository

    market_repo = FakeRepository()
    journal_repo = FakeRepository()
    market_kwargs = {}
    journal_kwargs = {}
    monkeypatch.setattr(
        data_repository,
        "MarketDataRepository",
        lambda **kwargs: market_kwargs.update(kwargs) or market_repo,
    )
    monkeypatch.setattr(
        journal_repository,
        "JournalRepository",
        lambda **kwargs: journal_kwargs.update(kwargs) or journal_repo,
    )
    retry_calls = []

    async def run_once(fn, **kwargs):
        retry_calls.append(kwargs)
        return await fn()

    monkeypatch.setattr(runtime_connections, "retry_with_backoff", run_once)
    settings = SimpleNamespace(
        clickhouse=SimpleNamespace(
            host="localhost",
            port=8123,
            user="aitos",
            password="test",
            database="aitos_test",
        )
    )

    result = await runtime_connections.connect_clickhouse_repositories(
        settings, logger=FakeLogger()
    )

    assert result == (market_repo, journal_repo)
    assert market_repo.initialized
    assert journal_repo.initialized
    expected_connection = {
        "host": "localhost",
        "port": 8123,
        "username": "aitos",
        "password": "test",
        "database": "aitos_test",
    }
    assert market_kwargs == expected_connection
    assert journal_kwargs == expected_connection
    assert [call["operation_name"] for call in retry_calls] == [
        "ClickHouse market repository initialization",
        "ClickHouse journal repository initialization",
    ]
    assert all(call["max_attempts"] == 5 for call in retry_calls)


@pytest.mark.asyncio
async def test_connect_clickhouse_repositories_shuts_down_on_retry_exhaustion(
    monkeypatch,
) -> None:
    from aitos.data import repository as data_repository
    from aitos.journal import repository as journal_repository

    market_repo = FakeRepository()
    journal_repo = FakeRepository()
    monkeypatch.setattr(
        data_repository, "MarketDataRepository", lambda **kwargs: market_repo
    )
    monkeypatch.setattr(
        journal_repository, "JournalRepository", lambda **kwargs: journal_repo
    )
    failure = RetryExhaustedError(5, ConnectionError("ClickHouse unavailable"))

    async def fail_retry(*args, **kwargs):
        raise failure

    monkeypatch.setattr(runtime_connections, "retry_with_backoff", fail_retry)
    logger = FakeLogger()
    settings = SimpleNamespace(
        clickhouse=SimpleNamespace(
            host="localhost",
            port=8123,
            user="aitos",
            password="test",
            database="aitos_test",
        )
    )

    with pytest.raises(SystemExit) as exc_info:
        await runtime_connections.connect_clickhouse_repositories(
            settings, logger=logger
        )

    assert exc_info.value.code == 1
    assert market_repo.shutdown_count == 1
    assert journal_repo.shutdown_count == 0
    assert logger.errors == [
        (
            "ClickHouse market/analytics storage unavailable and no configured "
            "PostgreSQL fallback is eligible: %s",
            failure,
        )
    ]


@pytest.mark.asyncio
async def test_try_connect_neo4j_returns_connected_driver(monkeypatch) -> None:
    class FakeDriver:
        async def verify_connectivity(self) -> None:
            return None

        async def close(self) -> None:
            raise AssertionError("connected driver must not be closed")

    driver = FakeDriver()
    neo4j_module = ModuleType("neo4j")
    neo4j_module.AsyncGraphDatabase = SimpleNamespace(driver=lambda uri, auth: driver)
    monkeypatch.setitem(sys.modules, "neo4j", neo4j_module)
    settings = SimpleNamespace(
        neo4j=SimpleNamespace(
            uri="bolt://localhost:7687", user="neo4j", password="test"
        )
    )

    result = await runtime_connections.try_connect_neo4j(settings, logger=FakeLogger())

    assert result is driver


@pytest.mark.asyncio
async def test_try_connect_neo4j_driver_import_runs_in_worker_thread(monkeypatch):
    import threading

    loop_thread_id = threading.get_ident()
    import_thread_ids = []

    class FakeDriver:
        async def verify_connectivity(self):
            return None

        async def close(self):
            raise AssertionError("connected driver must not be closed")

    driver = FakeDriver()

    def load_driver_factory():
        import_thread_ids.append(threading.get_ident())
        return SimpleNamespace(driver=lambda _uri, _auth: driver)

    monkeypatch.setattr(
        runtime_connections,
        "_load_neo4j_async_graph_database",
        load_driver_factory,
    )
    settings = SimpleNamespace(
        neo4j=SimpleNamespace(
            uri="bolt://localhost:7687", user="neo4j", password="test"
        )
    )

    result = await runtime_connections.try_connect_neo4j(settings, logger=FakeLogger())

    assert result is driver
    assert import_thread_ids
    assert import_thread_ids[0] != loop_thread_id


@pytest.mark.asyncio
async def test_try_connect_neo4j_closes_driver_when_unavailable(monkeypatch) -> None:
    class FakeDriver:
        def __init__(self) -> None:
            self.close_count = 0

        async def verify_connectivity(self) -> None:
            raise ConnectionError("neo4j unavailable")

        async def close(self) -> None:
            self.close_count += 1

    driver = FakeDriver()
    neo4j_module = ModuleType("neo4j")
    neo4j_module.AsyncGraphDatabase = SimpleNamespace(driver=lambda uri, auth: driver)
    monkeypatch.setitem(sys.modules, "neo4j", neo4j_module)
    logger = FakeLogger()
    settings = SimpleNamespace(
        neo4j=SimpleNamespace(
            uri="bolt://localhost:7687", user="neo4j", password="test"
        )
    )

    result = await runtime_connections.try_connect_neo4j(settings, logger=logger)

    assert result is None
    assert driver.close_count == 1
    assert len(logger.warnings) == 1
    assert logger.warnings[0][0] == "Neo4j unavailable: %s"
    assert isinstance(logger.warnings[0][1], ConnectionError)


@pytest.mark.asyncio
async def test_clickhouse_journal_failure_uses_configured_postgres_fallback(
    monkeypatch,
):
    from aitos.data import repository as data_repository
    from aitos.journal import postgres_repository
    from aitos.journal import repository as journal_repository

    market_repo = FakeRepository()
    clickhouse_journal = FakeRepository()

    class FakePostgresJournalRepository(FakeRepository):
        CAPABILITIES = frozenset(
            {
                "trade_snapshots",
                "journal_entries",
                "decision_journal",
                "outcome_attribution",
            }
        )

        def __init__(self, dsn):
            super().__init__()
            self.dsn = dsn

    monkeypatch.setattr(
        data_repository, "MarketDataRepository", lambda **kwargs: market_repo
    )
    monkeypatch.setattr(
        journal_repository, "JournalRepository", lambda **kwargs: clickhouse_journal
    )
    monkeypatch.setattr(
        postgres_repository,
        "PostgresJournalRepository",
        FakePostgresJournalRepository,
    )

    async def retry(fn, **kwargs):
        if kwargs["operation_name"] == "ClickHouse journal repository initialization":
            raise RetryExhaustedError(5, ConnectionError("journal unavailable"))
        return await fn()

    monkeypatch.setattr(runtime_connections, "retry_with_backoff", retry)
    settings = SimpleNamespace(
        clickhouse=SimpleNamespace(
            host="localhost", port=8123, user="aitos", password="test", database="aitos"
        ),
        storage=SimpleNamespace(
            backend="auto", allow_fallback=True, postgres_url="postgresql://test"
        ),
    )
    market, journal = await runtime_connections.connect_clickhouse_repositories(
        settings, logger=FakeLogger()
    )
    assert market is market_repo
    assert isinstance(journal, FakePostgresJournalRepository)
    assert journal.dsn == "postgresql://test"
    assert market_repo.initialized
    assert journal.initialized
    assert clickhouse_journal.shutdown_count == 1


@pytest.mark.asyncio
async def test_clickhouse_market_failure_never_falls_back_to_postgres(monkeypatch):
    from aitos.data import repository as data_repository
    from aitos.journal import repository as journal_repository

    market_repo = FakeRepository()
    journal_repo = FakeRepository()
    monkeypatch.setattr(
        data_repository, "MarketDataRepository", lambda **kwargs: market_repo
    )
    monkeypatch.setattr(
        journal_repository, "JournalRepository", lambda **kwargs: journal_repo
    )

    async def fail(*args, **kwargs):
        raise RetryExhaustedError(5, ConnectionError("analytics unavailable"))

    monkeypatch.setattr(runtime_connections, "retry_with_backoff", fail)
    settings = SimpleNamespace(
        clickhouse=SimpleNamespace(
            host="localhost", port=8123, user="aitos", password="test", database="aitos"
        ),
        storage=SimpleNamespace(
            backend="auto", allow_fallback=True, postgres_url="postgresql://test"
        ),
    )
    with pytest.raises(SystemExit):
        await runtime_connections.connect_clickhouse_repositories(
            settings, logger=FakeLogger()
        )
    assert market_repo.shutdown_count == 1


@pytest.mark.asyncio
async def test_clickhouse_market_failure_uses_postgres_only_when_analytics_degradation_allowed(
    monkeypatch,
):
    from aitos.data import postgres_repository as postgres_market_module
    from aitos.data import repository as data_repository
    from aitos.journal import postgres_repository as postgres_journal_module
    from aitos.journal import repository as journal_repository

    clickhouse_market = FakeRepository()
    postgres_market = FakeRepository()
    clickhouse_journal = FakeRepository()

    class FakePostgresJournalRepository(FakeRepository):
        CAPABILITIES = frozenset(
            {
                "trade_snapshots",
                "journal_entries",
                "decision_journal",
                "outcome_attribution",
            }
        )

        def __init__(self, dsn):
            super().__init__()
            self.dsn = dsn

    monkeypatch.setattr(
        data_repository, "MarketDataRepository", lambda **kwargs: clickhouse_market
    )
    monkeypatch.setattr(
        postgres_market_module,
        "PostgresMarketDataRepository",
        lambda dsn: postgres_market,
    )
    monkeypatch.setattr(
        journal_repository, "JournalRepository", lambda **kwargs: clickhouse_journal
    )
    monkeypatch.setattr(
        postgres_journal_module,
        "PostgresJournalRepository",
        FakePostgresJournalRepository,
    )

    async def retry(fn, **kwargs):
        if kwargs["operation_name"] == "ClickHouse market repository initialization":
            raise RetryExhaustedError(5, ConnectionError("ClickHouse unsupported"))
        return await fn()

    monkeypatch.setattr(runtime_connections, "retry_with_backoff", retry)
    settings = SimpleNamespace(
        clickhouse=SimpleNamespace(
            host="localhost", port=8123, user="aitos", password="test", database="aitos"
        ),
        storage=SimpleNamespace(
            backend="auto",
            primary="clickhouse",
            fallback="postgres",
            allow_fallback=True,
            require_clickhouse_analytics=False,
            postgres_url="postgresql://test",
        ),
    )
    market, journal = await runtime_connections.connect_clickhouse_repositories(
        settings, logger=FakeLogger()
    )
    assert market is postgres_market
    assert isinstance(journal, FakePostgresJournalRepository)
    assert journal.dsn == "postgresql://test"
    assert clickhouse_market.shutdown_count == 1
    assert postgres_market.initialized
    assert journal.initialized
    assert clickhouse_journal.shutdown_count == 0


@pytest.mark.asyncio
async def test_connect_redis_passes_password_outside_url(monkeypatch) -> None:
    client = FakeRedis()
    settings = SimpleNamespace(
        redis=SimpleNamespace(
            url="redis://localhost:6379/0",
            password="not-a-url-safe@secret",
            max_connections=16,
        )
    )
    calls = []

    def fake_from_url(*args, **kwargs):
        calls.append((args, kwargs))
        return client

    monkeypatch.setattr(runtime_connections.Redis, "from_url", fake_from_url)

    result = await runtime_connections.connect_redis_with_retry(
        settings, logger=FakeLogger()
    )

    assert result is client
    assert calls[0][0] == ("redis://localhost:6379/0",)
    assert calls[0][1]["password"] == "not-a-url-safe@secret"


@pytest.mark.asyncio
async def test_connect_redis_authentication_failure_fails_fast_and_closes_client(
    monkeypatch,
) -> None:
    from redis.exceptions import AuthenticationError

    class UnauthorizedRedis(FakeRedis):
        def __init__(self):
            super().__init__()
            self.closed = False

        async def ping(self):
            self.ping_count += 1
            raise AuthenticationError("invalid username-password pair")

        async def aclose(self):
            self.closed = True

    client = UnauthorizedRedis()
    settings = SimpleNamespace(
        redis=SimpleNamespace(
            url="redis://localhost:6379/0", password=None, max_connections=16
        )
    )

    async def run_once(fn, **kwargs):
        return await fn()

    monkeypatch.setattr(runtime_connections, "retry_with_backoff", run_once)
    monkeypatch.setattr(runtime_connections.Redis, "from_url", lambda *a, **k: client)

    with pytest.raises(SystemExit) as exc_info:
        await runtime_connections.connect_redis_with_retry(
            settings, logger=FakeLogger()
        )

    assert exc_info.value.code == 1
    assert client.ping_count == 1
    assert client.closed is True


def test_live_oms_dsn_prefers_dedicated_postgres_setting():
    from aitos.config.settings import resolve_postgres_oms_dsn

    assert (
        resolve_postgres_oms_dsn(
            {
                "AITOS_POSTGRES_OMS_DSN": "postgresql://oms:secret@db:5432/aitos",
                "DATABASE_URL": "sqlite:////tmp/aitos.sqlite3",
            }
        )
        == "postgresql://oms:secret@db:5432/aitos"
    )


def test_live_oms_dsn_accepts_postgres_database_url_compatibility_fallback():
    from aitos.config.settings import resolve_postgres_oms_dsn

    assert (
        resolve_postgres_oms_dsn(
            {"DATABASE_URL": "postgres://oms:secret@db:5432/aitos"}
        )
        == "postgres://oms:secret@db:5432/aitos"
    )


@pytest.mark.parametrize(
    "environment",
    [
        {},
        {"DATABASE_URL": "sqlite:////tmp/aitos.sqlite3"},
        {"AITOS_POSTGRES_OMS_DSN": "mysql://db/aitos"},
        {"AITOS_POSTGRES_OMS_DSN": "postgresql://oms:secret@db:5432"},
        {"AITOS_POSTGRES_OMS_DSN": "postgresql://"},
        {"AITOS_POSTGRES_OMS_DSN": "postgresql://oms:secret@db:5432/aitos db"},
    ],
)
def test_live_oms_dsn_rejects_missing_or_non_postgres_urls(environment):
    from aitos.config.settings import resolve_postgres_oms_dsn

    with pytest.raises(ValueError, match="PostgreSQL"):
        resolve_postgres_oms_dsn(environment)
