from __future__ import annotations

import asyncio
import logging
import signal
from datetime import datetime, timezone

import aiokafka

from . import pb
from .client import BBox, LiveFeedClient
from .config import Settings
from .schemas import ExtraFlightInfo, FlightEvent, RecentPosition
from .topics import ensure_topic, normalize_acks

logger = logging.getLogger(__name__)

WORLD_STRIP_DEGREES = 30.0


def world_bboxes(step: float = WORLD_STRIP_DEGREES) -> list[BBox]:
    boxes = []
    lon = -180.0
    while lon < 180.0:
        boxes.append(BBox(-90.0, 90.0, lon, lon + step))
        lon += step
    return boxes


def parse_bbox(raw: str) -> BBox:
    south, north, west, east = (float(x) for x in raw.split(","))
    return BBox(south, north, west, east)


def flight_to_event(
    flight: "pb.v1_pb2.Flight",
    server_time_ms: int,
    ingested_at: datetime,
) -> FlightEvent:
    extra = None
    if flight.HasField("extra_info"):
        info = flight.extra_info
        extra = ExtraFlightInfo(
            flight=info.flight or None,
            reg=info.reg or None,
            origin=getattr(info.route, "from", None) or None,
            destination=info.route.to or None,
            diverted_to=info.route.diverted_to or None,
            type=info.type or None,
            squawk=info.squawk or None,
            vspeed=info.vspeed or None,
            age=info.age or None,
            icao_address=info.icao_address or None,
            eta=info.schedule.eta or None,
        )
    position_buffer = None
    if flight.HasField("position_buffer"):
        positions = flight.position_buffer.recent_positions_list
        if positions:
            position_buffer = [
                RecentPosition(
                    delta_lat=p.delta_lat,
                    delta_lon=p.delta_lon,
                    delta_ms=p.delta_ms,
                )
                for p in positions
            ]
    return FlightEvent(
        flightid=flight.flightid,
        ts=flight.timestamp_ms or (flight.timestamp * 1000),
        lat=flight.lat,
        lon=flight.lon,
        track=flight.track,
        alt=flight.alt,
        speed=flight.speed,
        icon=flight.icon,
        status=flight.status,
        on_ground=flight.on_ground,
        callsign=flight.callsign or None,
        source=flight.source,
        extra=extra,
        position_buffer=position_buffer,
        server_time_ms=server_time_ms,
        ingested_at=ingested_at,
    )


class Producer:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client = LiveFeedClient(settings)
        self._kafka = aiokafka.AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id="fr24-producer",
            acks=normalize_acks(settings.kafka_acks),
        )
        if settings.bbox:
            self._bboxes = [parse_bbox(settings.bbox)]
        else:
            self._bboxes = world_bboxes()
        self._semaphore = asyncio.Semaphore(settings.request_concurrency)

    async def _fetch_and_send(self, bbox: BBox) -> None:
        async with self._semaphore:
            try:
                response = await self._client.fetch(bbox)
            except Exception:
                logger.exception("live feed fetch failed for %s", bbox)
                return
        now = datetime.now(timezone.utc)
        futures = []
        for flight in response.flights_list:
            event = flight_to_event(flight, response.server_time_ms, now)
            futures.append(
                self._kafka.send(
                    self._settings.kafka_topic,
                    key=str(flight.flightid).encode(),
                    value=event.model_dump_json().encode(),
                )
            )
        if futures:
            await asyncio.gather(*futures)
            logger.info(
                "published %d flights for bbox %s (server_time_ms=%d)",
                len(futures),
                bbox,
                response.server_time_ms,
            )

    async def run(self) -> None:
        await self._kafka.start()
        try:
            async with self._client:
                while True:
                    started = asyncio.get_running_loop().time()
                    await asyncio.gather(
                        *(self._fetch_and_send(b) for b in self._bboxes)
                    )
                    elapsed = asyncio.get_running_loop().time() - started
                    await asyncio.sleep(
                        max(0.0, self._settings.poll_interval_seconds - elapsed)
                    )
        finally:
            await self._kafka.stop()


async def _run(settings: Settings) -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    await ensure_topic(settings)
    producer = Producer(settings)
    task = asyncio.create_task(producer.run())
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
