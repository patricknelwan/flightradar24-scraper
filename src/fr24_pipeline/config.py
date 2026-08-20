from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "live.fr24"
    kafka_consumer_group_db: str = "fr24-db"
    kafka_consumer_group_sse: str = "fr24-sse"
    kafka_acks: str = "1"

    postgres_dsn: str = "postgresql://fr24:fr24@localhost:5432/fr24"

    subscription_key: str | None = None
    token: str | None = None
    impersonate: bool = False
    poll_interval_seconds: float = 5.0
    request_concurrency: int = 4
    bbox: str | None = None
    limit: int = 1500
    maxage: int = 14400
    fields: str = "flight,reg,route,type"

    partition_lookahead_days: int = 3

    db_batch_size: int = 500
    db_flush_interval_seconds: float = 2.0

    sse_host: str = "0.0.0.0"
    sse_port: int = 8080


@lru_cache
def get_settings() -> Settings:
    return Settings()
