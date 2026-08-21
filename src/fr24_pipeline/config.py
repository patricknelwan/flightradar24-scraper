from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "live.fr24"
    kafka_consumer_group_db: str = "fr24-db"
    kafka_consumer_group_sse: str = "fr24-sse"
    kafka_acks: str = "1"

    postgres_dsn: str = "postgresql://fr24:fr24@localhost:5432/fr24"

    subscription_key: str | None = Field(default=None, alias="FR24_SUBSCRIPTION_KEY")
    token: str | None = Field(default=None, alias="FR24_TOKEN")
    username: str | None = Field(default=None, alias="FR24_USERNAME")
    password: str | None = Field(default=None, alias="FR24_PASSWORD")
    impersonate: bool = Field(default=False, alias="FR24_IMPERSONATE")
    poll_interval_seconds: float = Field(default=5.0, alias="FR24_POLL_INTERVAL_SECONDS")
    request_concurrency: int = Field(default=4, alias="FR24_REQUEST_CONCURRENCY")
    bbox: str | None = Field(default=None, alias="FR24_BBOX")
    limit: int = Field(default=1500, alias="FR24_LIMIT")
    maxage: int = Field(default=14400, alias="FR24_MAXAGE")
    fields: str = Field(default="flight,reg,route,type", alias="FR24_FIELDS")

    partition_lookahead_days: int = 3

    db_batch_size: int = 500
    db_flush_interval_seconds: float = 2.0

    sse_host: str = "0.0.0.0"
    sse_port: int = 8080

    details_topic: str = "flight.details"
    details_consumer_group_watch: str = "fr24-details-watch"
    details_consumer_group_db: str = "fr24-details-db"
    details_refresh_seconds: float = 120.0
    details_max_concurrency: int = 5
    details_max_tracked: int = 1000
    details_max_age_seconds: float = 600.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
