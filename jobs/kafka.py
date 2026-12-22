"""Общие настройки Kafka и адаптеры aiokafka."""

from __future__ import annotations

import os

from aiokafka import AIOKafkaProducer

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"
CONSUMER_GROUP = "moderation-worker"


def bootstrap_servers() -> str:
    """Возвращает адрес брокера из окружения или значение по умолчанию."""
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


class KafkaPublisher:
    """Публикатор поверх AIOKafkaProducer с явным порядком key и value."""

    def __init__(self, producer: AIOKafkaProducer) -> None:
        self._producer = producer

    async def send_and_wait(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        await self._producer.send_and_wait(topic, value=value, key=key, headers=headers)

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()


def create_publisher() -> KafkaPublisher:
    """Создаёт не запущенный публикатор."""
    return KafkaPublisher(AIOKafkaProducer(bootstrap_servers=bootstrap_servers()))
