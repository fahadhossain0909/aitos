"""Centralized configuration. Reads from environment / .env file.

Infrastructure credentials and connection settings live here. Performance and
workload knobs are provided by the validated tuning profile resolver.
"""

from __future__ import annotations

import os
from typing import Literal
from urllib.parse import urlparse

from dotenv import load_dotenv

from aitos.config.paths import get_env_file

_ENV_FILE = get_env_file()
if _ENV_FILE.is_file():
    load_dotenv(_ENV_FILE)

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from aitos.config.tuning import TuningSettings, load_tuning_settings


class RedisSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="REDIS_")

    host: str = "localhost"
    port: int = 6379
    db: int = 0
    password: str | None = None
    # Bounded pool sized for blocking stream readers plus publishers and checks.
    max_connections: int = Field(
        default_factory=lambda: load_tuning_settings().event_bus.connection_pool_size,
        ge=8,
        le=4096,
    )
    socket_connect_timeout_seconds: float = Field(default=5.0, ge=0.1, le=60.0)
    # CONSUMER_BLOCK_MS defaults to 100ms; 10s leaves room for transient
    # scheduling/network stalls while bounding a dead Redis socket.
    socket_timeout_seconds: float = Field(default=10.0, ge=0.5, le=120.0)

    @property
    def url(self) -> str:
        """Credential-free Redis endpoint; authentication is passed separately."""
        return f"redis://{self.host}:{self.port}/{self.db}"


class ClickHouseSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CLICKHOUSE_")

    host: str = "localhost"
    port: int = 8123
    user: str = "default"
    password: str = ""
    database: str = "aitos"


class Neo4jSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="NEO4J_")

    uri: str = "bolt://localhost:7687"
    user: str = "neo4j"
    password: str = "changeme"


class BinanceSettings(BaseSettings):
    """Credentials for LIVE order placement.

    Public market-data paths do not require these credentials. Testnet stays
    enabled by default so mainnet use remains a deliberate action.
    """

    model_config = SettingsConfigDict(env_prefix="BINANCE_")

    api_key: str = ""
    api_secret: str = ""
    # Dedicated demo-account credentials. These are never substituted with
    # mainnet credentials when testnet=True.
    futures_testnet_api_key: str = ""
    futures_testnet_api_secret: str = ""
    testnet: bool = True
    recv_window_ms: int = 5000
    hedge_mode: bool = False

    @property
    def execution_credentials(self) -> tuple[str, str]:
        """Return credentials for the selected venue environment only."""
        if self.testnet:
            return self.futures_testnet_api_key, self.futures_testnet_api_secret
        return self.api_key, self.api_secret

    @model_validator(mode="after")
    def apply_explicit_futures_environment(self):
        """Keep every Futures adapter on one explicitly selected environment."""
        selected = os.getenv("AITOS_BINANCE_FUTURES_ENVIRONMENT")
        if selected is None:
            return self
        normalized = selected.strip().lower()
        if normalized not in {"mainnet", "testnet"}:
            raise ValueError(
                "AITOS_BINANCE_FUTURES_ENVIRONMENT must be 'mainnet' or 'testnet'"
            )
        self.testnet = normalized == "testnet"
        return self


class SpotSettings(BaseSettings):
    """Explicit opt-in policy for the isolated Binance Spot market."""

    model_config = SettingsConfigDict(env_prefix="AITOS_SPOT_")

    api_key: SecretStr = SecretStr("")
    api_secret: SecretStr = SecretStr("")
    enabled: bool = False
    testnet: bool = True
    execution_enabled: bool = False
    allow_mainnet: bool = False
    quote_asset: str = "USDT"
    quote_to_usd_rate: float = Field(default=1.0, gt=0)
    max_symbols: int = Field(default=20, ge=1, le=100)
    min_quote_volume: float = Field(default=100000.0, ge=0)
    max_spread_bps: float = Field(default=20.0, gt=0)
    max_volatility_bps: float = Field(default=1500.0, gt=0)
    fee_bps: float = Field(default=10.0, ge=0)
    slippage_bps: float = Field(default=8.0, ge=0)

    @model_validator(mode="after")
    def validate_execution_policy(self):
        if self.execution_enabled and not self.enabled:
            raise ValueError("Spot execution requires AITOS_SPOT_ENABLED=true")
        if self.allow_mainnet and self.testnet:
            raise ValueError("allow_mainnet cannot be combined with Spot testnet")
        if self.quote_asset.upper() != "USDT":
            raise ValueError(
                "Spot capital authorization currently requires USDT quote pairs"
            )
        return self


class StorageSettings(BaseSettings):
    """Runtime storage policy; adapters must prove capability parity before failover."""

    model_config = SettingsConfigDict(env_prefix="AITOS_STORAGE_")

    backend: Literal["auto", "clickhouse", "postgres"] = "auto"
    primary: Literal["clickhouse", "postgres"] = "clickhouse"
    fallback: Literal["clickhouse", "postgres"] = "postgres"
    allow_fallback: bool = True
    require_clickhouse_analytics: bool = True
    postgres_url: str = ""


class AITOSSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=str(_ENV_FILE), env_file_encoding="utf-8", extra="ignore"
    )

    environment: str = Field(default="dev", description="dev | staging | production")
    log_level: str = Field(default="INFO", description="Python logging level")
    require_human_approval_for_prod: bool = True
    stale_symbol_blacklist: list[str] = Field(
        default=["TRUTHUSDT", "PDDUSDT"],
        description="Symbols to skip in the position price safety-net REST fallback",
    )

    storage: StorageSettings = Field(default_factory=StorageSettings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    clickhouse: ClickHouseSettings = Field(default_factory=ClickHouseSettings)
    neo4j: Neo4jSettings = Field(default_factory=Neo4jSettings)
    binance: BinanceSettings = Field(default_factory=BinanceSettings)
    spot: SpotSettings = Field(default_factory=SpotSettings)
    tuning: TuningSettings = Field(default_factory=load_tuning_settings)


def resolve_postgres_oms_dsn(environ: dict[str, str] | None = None) -> str:
    """Resolve and validate the dedicated canonical OMS PostgreSQL DSN.

    DATABASE_URL remains a compatibility fallback, but SQLite and other
    non-PostgreSQL URLs must never be passed to asyncpg for live trading.
    """
    source = os.environ if environ is None else environ
    explicit = str(source.get("AITOS_POSTGRES_OMS_DSN", "")).strip()
    fallback = str(source.get("DATABASE_URL", "")).strip()
    dsn = explicit or fallback
    scheme = dsn.partition("://")[0].lower()
    if scheme not in {"postgres", "postgresql"}:
        raise ValueError(
            "live trading requires AITOS_POSTGRES_OMS_DSN to be a PostgreSQL "
            "DSN (postgres:// or postgresql://); SQLite DATABASE_URL is not "
            "valid for the canonical OMS"
        )
    parsed = urlparse(dsn)
    if not parsed.path.lstrip("/") or any(ch.isspace() for ch in dsn):
        raise ValueError(
            "live trading requires AITOS_POSTGRES_OMS_DSN to name a PostgreSQL "
            "database and contain no whitespace"
        )
    return dsn


def get_settings() -> AITOSSettings:
    return AITOSSettings()
