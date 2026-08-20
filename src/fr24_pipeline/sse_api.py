from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

import aiokafka
import uvicorn
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sse_starlette.sse import EventSourceResponse

from .config import Settings
from .schemas import FlightEvent
from .topics import ensure_topic

logger = logging.getLogger(__name__)


class Hub:
    def __init__(self) -> None:
        self._latest: dict[int, FlightEvent] = {}
        self._queues: set[asyncio.Queue] = set()
        self._lock = asyncio.Lock()

    async def publish(self, event: FlightEvent) -> None:
        async with self._lock:
            self._latest[event.flightid] = event
            for queue in list(self._queues):
                try:
                    queue.put_nowait(event)
                except asyncio.QueueFull:
                    pass

    async def subscribe(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
        async with self._lock:
            self._queues.add(queue)
        return queue

    async def unsubscribe(self, queue: asyncio.Queue) -> None:
        async with self._lock:
            self._queues.discard(queue)

    def snapshot(self) -> dict:
        return {k: v.model_dump(mode="json") for k, v in self._latest.items()}


async def consume_topic(consumer: aiokafka.AIOKafkaConsumer, hub: Hub) -> None:
    try:
        async for msg in consumer:
            try:
                event = FlightEvent.model_validate_json(msg.value)
            except Exception:
                logger.exception("failed to parse message, skipping")
                continue
            await hub.publish(event)
    finally:
        await consumer.stop()


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    hub = Hub()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await ensure_topic(settings)
        consumer = aiokafka.AIOKafkaConsumer(
            settings.kafka_topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_consumer_group_sse,
            auto_offset_reset="latest",
        )
        await consumer.start()
        task = asyncio.create_task(consume_topic(consumer, hub))
        try:
            yield
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            await consumer.stop()

    app = FastAPI(title="fr24 live sse", lifespan=lifespan)

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok", "flights": len(hub.snapshot())}

    @app.get("/state")
    async def state() -> JSONResponse:
        return JSONResponse(hub.snapshot())

    @app.get("/stream")
    async def stream() -> EventSourceResponse:
        queue = await hub.subscribe()

        async def gen():
            try:
                while True:
                    try:
                        event = await asyncio.wait_for(queue.get(), timeout=15)
                        yield f"data: {event.model_dump_json()}\n\n"
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
            finally:
                await hub.unsubscribe(queue)

        return EventSourceResponse(gen())

    return app


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = Settings()
    uvicorn.run(
        create_app(settings),
        host=settings.sse_host,
        port=settings.sse_port,
        log_level="info",
    )


if __name__ == "__main__":
    main()
