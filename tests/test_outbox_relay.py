"""Тесты relay: публикация событий outbox."""

from __future__ import annotations

import json

import asyncpg
import pytest
from prometheus_client import REGISTRY

from app.repositories.moderation import PostgresModerationRepository
from jobs import outbox_relay as relay
from tests.conftest import ItemFactory, UserFactory


class FakePublisher:
    """Публикатор, который запоминает сообщения вместо отправки в Kafka."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes]] = []

    async def send_and_wait(self, topic: str, key: bytes, value: bytes) -> None:
        self.sent.append((topic, key, value))


async def test_relay_publishes_unpublished_events(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Relay отправляет неотправленные строки и помечает их published_at."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    repository = PostgresModerationRepository(pool)
    task_id = await repository.create_task(item.id)
    publisher = FakePublisher()

    sent = await repository.publish_unpublished(publisher)

    assert sent == 1
    assert len(publisher.sent) == 1
    topic, key, value = publisher.sent[0]
    assert topic == "moderation.requests"
    assert key == str(item.id).encode()
    payload = json.loads(value)
    assert payload["task_id"] == task_id
    assert await pool.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0


async def test_relay_skips_published_events(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Повторный запуск не отправляет уже опубликованное событие."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    repository = PostgresModerationRepository(pool)
    await repository.create_task(item.id)
    first = FakePublisher()
    await repository.publish_unpublished(first)

    second = FakePublisher()
    sent = await repository.publish_unpublished(second)

    assert sent == 0
    assert second.sent == []


async def test_relay_kafka_failure_keeps_event_unpublished(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Сбой публикации откатывает отметку, событие остаётся в очереди."""

    class BrokenPublisher:
        async def send_and_wait(self, topic: str, key: bytes, value: bytes) -> None:
            raise ConnectionError("kafka is down")

    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    repository = PostgresModerationRepository(pool)
    await repository.create_task(item.id)

    with pytest.raises(ConnectionError):
        await repository.publish_unpublished(BrokenPublisher())

    assert await pool.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 1


# Тесты работают с PostgreSQL и Redis.
pytestmark = pytest.mark.integration


@pytest.mark.integration
async def test_relay_updates_outbox_metrics(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """После сбоя публикации метрики показывают неотправленную строку и её возраст."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    repository = PostgresModerationRepository(pool)
    await repository.create_task(item.id)

    class BrokenPublisher:
        async def send_and_wait(self, topic: str, key: bytes, value: bytes) -> None:
            raise ConnectionError("kafka is down")

    with pytest.raises(ConnectionError):
        await relay.relay_once(pool, BrokenPublisher())

    unpublished = REGISTRY.get_sample_value("outbox_unpublished")
    age = REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds")
    assert unpublished == 1.0
    assert age is not None and age >= 0.0
