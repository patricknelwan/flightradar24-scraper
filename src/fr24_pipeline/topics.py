from __future__ import annotations

import logging

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

from .config import Settings

logger = logging.getLogger(__name__)

NUM_PARTITIONS = 3


def normalize_acks(raw: str) -> int | str:
    value = raw.strip().lower()
    if value == "all":
        return "all"
    return int(value)


async def ensure_topic(settings: Settings, topic: str | None = None) -> None:
    topic = topic or settings.kafka_topic
    admin = AIOKafkaAdminClient(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id="fr24-admin",
    )
    await admin.start()
    try:
        existing = await admin.list_topics()
        if topic in existing:
            return
        brokers = []
        if admin._client is not None and admin._client.cluster is not None:
            brokers = admin._client.cluster.brokers()
        replication_factor = 1
        if brokers:
            replication_factor = min(3, len(brokers))
        try:
            await admin.create_topics(
                [
                    NewTopic(
                        topic,
                        num_partitions=NUM_PARTITIONS,
                        replication_factor=replication_factor,
                    )
                ]
            )
            logger.info(
                "created topic %s (partitions=%d, rf=%d)",
                topic,
                NUM_PARTITIONS,
                replication_factor,
            )
        except TopicAlreadyExistsError:
            logger.debug("topic %s already exists", topic)
    finally:
        await admin.close()
