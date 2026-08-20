from __future__ import annotations

import asyncio
import json
import logging
import signal
import time
from datetime import datetime, timezone

import aiokafka
import asyncpg

from .config import Settings
from .partitions import DEFAULT_TABLE, ensure_partitions
from .schemas import FlightEvent
from .topics import ensure_topic

logger = logging.getLogger(__name__)

INSERT_SQL = """
INSERT INTO live_flights (
    ts, ingested_at, flightid, lat, lon, track, alt, speed, icon, status,
    on_ground, callsign, source, flight_number, reg, origin, destination,
    diverted_to, type, squawk, vspeed, age, icao_address, eta, position_buffer,
    server_time_ms
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
    $11, $12, $13, $14, $15, $16, $17,
    $18, $19, $20, $21, $22, $23, $24, $25,
    $26
)
ON CONFLICT (flightid, ts) DO NOTHING
"""


def event_to_row(event: FlightEvent) -> tuple:
    extra = event.extra
    return (
        datetime.fromtimestamp(event.ts / 1000, tz=timezone.utc),
        event.ingested_at,
        event.flightid,
        event.lat,
        event.lon,
        event.track,
        event.alt,
        event.speed,
        event.icon,
        event.status,
        event.on_ground,
        event.callsign,
        event.source,
        extra.flight if extra else None,
        extra.reg if extra else None,
        extra.origin if extra else None,
        extra.destination if extra else None,
        extra.diverted_to if extra else None,
        extra.type if extra else None,
        extra.squawk if extra else None,
        extra.vspeed if extra else None,
        extra.age if extra else None,
        extra.icao_address if extra else None,
        extra.eta if extra else None,
        json.dumps(
            [p.model_dump() for p in event.position_buffer]
        )
        if event.position_buffer
        else None,
        event.server_time_ms,
    )


class DbWriter:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._pool: asyncpg.Pool | None = None

    async def start(self) -> None:
        self._pool = await asyncpg.create_pool(self._settings.postgres_dsn)
        async with self._pool.acquire() as conn:
            await ensure_partitions(
                conn, DEFAULT_TABLE, self._settings.partition_lookahead_days
            )

    async def stop(self) -> None:
        if self._pool is not None:
            await self._pool.close()

    async def flush(self, rows: list[tuple]) -> None:
        if not rows:
            return
        async with self._pool.acquire() as conn:
            await conn.executemany(INSERT_SQL, rows)
        logger.info("inserted %d rows", len(rows))

    async def refresh_partitions(self) -> None:
        if self._pool is None:
            return
        async with self._pool.acquire() as conn:
            await ensure_partitions(
                conn, DEFAULT_TABLE, self._settings.partition_lookahead_days
            )


async def partition_worker(writer: DbWriter) -> None:
    while True:
        await asyncio.sleep(3600)
        try:
            await writer.refresh_partitions()
        except Exception:
            logger.exception("partition refresh failed")


async def consume(settings: Settings) -> None:
    await ensure_topic(settings)
    writer = DbWriter(settings)
    await writer.start()
    worker = asyncio.create_task(partition_worker(writer))
    consumer = aiokafka.AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group_db,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        max_poll_records=1000,
    )
    await consumer.start()
    rows: list[tuple] = []
    last_flush = time.monotonic()
    try:
        async for msg in consumer:
            try:
                event = FlightEvent.model_validate_json(msg.value)
            except Exception:
                logger.exception("failed to parse message, skipping")
                continue
            rows.append(event_to_row(event))
            now = time.monotonic()
            if len(rows) >= settings.db_batch_size or (
                rows and now - last_flush >= settings.db_flush_interval_seconds
            ):
                await writer.flush(rows)
                rows = []
                last_flush = now
    finally:
        if rows:
            await writer.flush(rows)
        await consumer.stop()
        worker.cancel()
        await writer.stop()


async def _run(settings: Settings) -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    task = asyncio.create_task(consume(settings))
    stop_task = asyncio.create_task(stop.wait())
    done, _ = await asyncio.wait(
        {task, stop_task}, return_when=asyncio.FIRST_COMPLETED
    )
    stop_task.cancel()
    if task in done:
        exc = task.exception()
        if exc is not None:
            logger.error("fatal error, exiting", exc_info=exc)
            raise SystemExit(1) from exc
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = Settings()
    asyncio.run(_run(settings))
