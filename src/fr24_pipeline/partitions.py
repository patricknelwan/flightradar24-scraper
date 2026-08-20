from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone

import asyncpg

from .config import Settings

logger = logging.getLogger(__name__)

DEFAULT_TABLE = "live_flights"


def partition_name(table: str, day: datetime) -> str:
    return f"{table}_{day:%Y%m%d}"


def make_partition_sql(table: str, day: datetime) -> str:
    start = day.strftime("%Y-%m-%d")
    end = (day + timedelta(days=1)).strftime("%Y-%m-%d")
    return (
        f"CREATE TABLE IF NOT EXISTS {partition_name(table, day)} "
        f"PARTITION OF {table} FOR VALUES FROM ('{start}'::timestamptz) "
        f"TO ('{end}'::timestamptz)"
    )


async def ensure_partitions(
    conn: asyncpg.Connection,
    table: str = DEFAULT_TABLE,
    days_ahead: int = 3,
) -> list[str]:
    created: list[str] = []
    await conn.execute(
        f"CREATE TABLE IF NOT EXISTS {table}_default PARTITION OF {table} DEFAULT"
    )
    today = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    for i in range(days_ahead + 1):
        day = today + timedelta(days=i)
        name = partition_name(table, day)
        await conn.execute(make_partition_sql(table, day))
        created.append(name)
    logger.info("ensured partitions: %s (+ default)", ", ".join(created))
    return created


async def _run(settings: Settings) -> None:
    conn = await asyncpg.connect(settings.postgres_dsn)
    try:
        await ensure_partitions(conn, DEFAULT_TABLE, settings.partition_lookahead_days)
    finally:
        await conn.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = Settings()
    asyncio.run(_run(settings))
