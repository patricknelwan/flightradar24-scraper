from __future__ import annotations

import asyncio
import json
import logging
import signal
import time

import aiokafka
import asyncpg

from .config import Settings
from .schemas import FlightDetailsEvent
from .topics import ensure_topic

logger = logging.getLogger(__name__)

DETAILS_TABLE = "flight_details"

UPSERT_SQL = f"""
INSERT INTO {DETAILS_TABLE} (
    flightid, icao_address, reg, typecode, full_description, flight_number,
    origin_id, destination_id, diverted_to_id, scheduled_departure,
    scheduled_arrival, actual_departure, actual_arrival, arr_terminal,
    arr_gate, baggage_belt, traversed_distance, remaining_distance,
    elapsed_time, remaining_time, eta, great_circle_distance,
    mean_flight_time, timestamp_ms, lat, lon, track, alt, speed, vspeed,
    on_ground, callsign, squawk, source, status, ems, flight_trail,
    position_buffer, ingested_at
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
    $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
    $31, $32, $33, $34, $35, $36, $37, $38, $39
)
ON CONFLICT (flightid) DO UPDATE SET
    icao_address = EXCLUDED.icao_address,
    reg = EXCLUDED.reg,
    typecode = EXCLUDED.typecode,
    full_description = EXCLUDED.full_description,
    flight_number = EXCLUDED.flight_number,
    origin_id = EXCLUDED.origin_id,
    destination_id = EXCLUDED.destination_id,
    diverted_to_id = EXCLUDED.diverted_to_id,
    scheduled_departure = EXCLUDED.scheduled_departure,
    scheduled_arrival = EXCLUDED.scheduled_arrival,
    actual_departure = EXCLUDED.actual_departure,
    actual_arrival = EXCLUDED.actual_arrival,
    arr_terminal = EXCLUDED.arr_terminal,
    arr_gate = EXCLUDED.arr_gate,
    baggage_belt = EXCLUDED.baggage_belt,
    traversed_distance = EXCLUDED.traversed_distance,
    remaining_distance = EXCLUDED.remaining_distance,
    elapsed_time = EXCLUDED.elapsed_time,
    remaining_time = EXCLUDED.remaining_time,
    eta = EXCLUDED.eta,
    great_circle_distance = EXCLUDED.great_circle_distance,
    mean_flight_time = EXCLUDED.mean_flight_time,
    timestamp_ms = EXCLUDED.timestamp_ms,
    lat = EXCLUDED.lat,
    lon = EXCLUDED.lon,
    track = EXCLUDED.track,
    alt = EXCLUDED.alt,
    speed = EXCLUDED.speed,
    vspeed = EXCLUDED.vspeed,
    on_ground = EXCLUDED.on_ground,
    callsign = EXCLUDED.callsign,
    squawk = EXCLUDED.squawk,
    source = EXCLUDED.source,
    status = EXCLUDED.status,
    ems = EXCLUDED.ems,
    flight_trail = EXCLUDED.flight_trail,
    position_buffer = EXCLUDED.position_buffer,
    ingested_at = EXCLUDED.ingested_at
"""


def event_to_row(event: FlightDetailsEvent) -> tuple:
    return (
        event.flightid,
        event.icao_address,
        event.reg,
        event.typecode,
        event.full_description,
        event.flight_number,
        event.origin_id,
        event.destination_id,
        event.diverted_to_id,
        event.scheduled_departure,
        event.scheduled_arrival,
        event.actual_departure,
        event.actual_arrival,
        event.arr_terminal,
        event.arr_gate,
        event.baggage_belt,
        event.traversed_distance,
        event.remaining_distance,
        event.elapsed_time,
        event.remaining_time,
        event.eta,
        event.great_circle_distance,
        event.mean_flight_time,
        event.timestamp_ms,
        event.lat,
        event.lon,
        event.track,
        event.alt,
        event.speed,
        event.vspeed,
        event.on_ground,
        event.callsign,
        event.squawk,
        event.source,
        event.status,
        json.dumps(event.ems.model_dump()) if event.ems else None,
        json.dumps([p.model_dump() for p in event.flight_trail])
        if event.flight_trail
        else None,
        json.dumps([p.model_dump() for p in event.position_buffer])
        if event.position_buffer
        else None,
        event.ingested_at,
    )


async def consume(settings: Settings) -> None:
    await ensure_topic(settings, settings.details_topic)
    pool = await asyncpg.create_pool(settings.postgres_dsn)
    consumer = aiokafka.AIOKafkaConsumer(
        settings.details_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.details_consumer_group_db,
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    await consumer.start()
    rows: list[tuple] = []
    last_flush = time.monotonic()
    try:
        async for msg in consumer:
            try:
                event = FlightDetailsEvent.model_validate_json(msg.value)
            except Exception:
                logger.exception("failed to parse message, skipping")
                continue
            rows.append(event_to_row(event))
            now = time.monotonic()
            if len(rows) >= settings.db_batch_size or (
                rows and now - last_flush >= settings.db_flush_interval_seconds
            ):
                await flush(pool, rows)
                rows = []
                last_flush = now
    finally:
        if rows:
            await flush(pool, rows)
        await consumer.stop()
        await pool.close()


async def flush(pool: asyncpg.Pool, rows: list[tuple]) -> None:
    if not rows:
        return
    async with pool.acquire() as conn:
        await conn.executemany(UPSERT_SQL, rows)
    logger.info("upserted %d flight detail rows", len(rows))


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
