"""Общие настройки Kafka и адаптеры aiokafka."""

from __future__ import annotations

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from app.settings import (
    kafka_bootstrap_servers,
    kafka_dlq_topic,
    kafka_group_id,
    kafka_requests_topic,
)


def bootstrap_servers() -> str:
    """Возвращает адрес брокера из настроек."""
    return kafka_bootstrap_servers()


def consumer_group() -> str:
    """Возвращает группу потребителя из настроек."""
    return kafka_group_id()


def requests_topic() -> str:
    """Возвращает топик запросов из настроек."""
    return kafka_requests_topic()


def dlq_topic() -> str:
    """Возвращает топик DLQ из настроек."""
    return kafka_dlq_topic()


REQUESTS_TOPIC = requests_topic()
DLQ_TOPIC = dlq_topic()
CONSUMER_GROUP = consumer_group()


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


def create_consumer() -> AIOKafkaConsumer:
    """Создаёт не запущенный потребитель с ручной фиксацией offset."""
    return AIOKafkaConsumer(
        requests_topic(),
        bootstrap_servers=bootstrap_servers(),
        group_id=consumer_group(),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
