from __future__ import annotations

import asyncio
import logging
import signal
from datetime import datetime, timezone

import aiokafka

from .client import LiveFeedClient
from .config import Settings
from .details import flight_details_to_event
from .schemas import FlightEvent
from .topics import ensure_topic, normalize_acks

logger = logging.getLogger(__name__)


class DetailsProducer:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client = LiveFeedClient(settings)
        self._producer = aiokafka.AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id="fr24-details-producer",
            acks=normalize_acks(settings.kafka_acks),
        )
        self._consumer = aiokafka.AIOKafkaConsumer(
            settings.kafka_topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.details_consumer_group_watch,
            auto_offset_reset="latest",
        )
        self._last_seen: dict[int, float] = {}
        self._last_refreshed: dict[int, float] = {}
        self._semaphore = asyncio.Semaphore(settings.details_max_concurrency)

    def _prune(self, now: float) -> None:
        settings = self._settings
        stale = [
            fid
            for fid, seen in self._last_seen.items()
            if now - seen > settings.details_max_age_seconds
        ]
        for fid in stale:
            self._last_seen.pop(fid, None)
            self._last_refreshed.pop(fid, None)
        excess = len(self._last_seen) - settings.details_max_tracked
        if excess > 0:
            oldest = sorted(self._last_seen, key=self._last_seen.get)[:excess]
            for fid in oldest:
                self._last_seen.pop(fid, None)
                self._last_refreshed.pop(fid, None)

    async def _refresh_loop(self) -> None:
        settings = self._settings
        while True:
            await asyncio.sleep(settings.details_refresh_seconds)
            now = asyncio.get_running_loop().time()
            self._prune(now)
            if not self._last_seen:
                logger.info(
                    "no live flights tracked yet, waiting for live.fr24 messages"
                )
                continue
            due = [
                fid
                for fid in self._last_seen
                if now - self._last_refreshed.get(fid, 0.0)
                >= settings.details_refresh_seconds
            ]
            if not due:
                continue
            await asyncio.gather(
                *(self._fetch(fid, now) for fid in due),
                return_exceptions=True,
            )
            logger.info(
                "refreshed details for %d flights (tracking %d)",
                len(due),
                len(self._last_seen),
            )

    async def _fetch(self, flight_id: int, now: float) -> None:
        async with self._semaphore:
            try:
                response = await self._client.fetch_flight_details(flight_id)
            except Exception:
                logger.warning(
                    "flight details failed for %d", flight_id, exc_info=True
                )
                self._last_refreshed[flight_id] = now
                return
            if not response.HasField("flight_info"):
                self._last_refreshed[flight_id] = now
                return
            event = flight_details_to_event(
                response, datetime.now(timezone.utc)
            )
            await self._producer.send(
                self._settings.details_topic,
                key=str(flight_id).encode(),
                value=event.model_dump_json().encode(),
            )
            self._last_refreshed[flight_id] = now

    async def run(self) -> None:
        await ensure_topic(self._settings, self._settings.details_topic)
        await self._producer.start()
        await self._consumer.start()
        refresh_task = asyncio.create_task(self._refresh_loop())
        try:
            async with self._client:
                async for msg in self._consumer:
                    try:
                        event = FlightEvent.model_validate_json(msg.value)
                    except Exception:
                        logger.exception("failed to parse message, skipping")
                        continue
                    self._last_seen[event.flightid] = (
                        asyncio.get_running_loop().time()
                    )
        finally:
            refresh_task.cancel()
            try:
                await refresh_task
            except asyncio.CancelledError:
                pass
            await self._consumer.stop()
            await self._producer.stop()


async def _run(settings: Settings) -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    task = asyncio.create_task(DetailsProducer(settings).run())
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
