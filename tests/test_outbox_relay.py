"""Тесты relay: публикация событий outbox."""

from __future__ import annotations

import asyncio
import json

import asyncpg
import pytest
from prometheus_client import REGISTRY

from app.core.tracing import reset_trace_id, set_trace_id
from app.repositories.moderation import PostgresModerationRepository
from jobs import outbox_relay as relay
from tests.conftest import ItemFactory, UserFactory


class FakePublisher:
    """Публикатор, который запоминает сообщения вместо отправки в Kafka."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes]] = []
        self.headers: list[list[tuple[str, bytes]] | None] = []

    async def send_and_wait(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        self.sent.append((topic, key, value))
        self.headers.append(headers)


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
        async def send_and_wait(
            self,
            topic: str,
            key: bytes,
            value: bytes,
            headers: list[tuple[str, bytes]] | None = None,
        ) -> None:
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
        async def send_and_wait(
            self,
            topic: str,
            key: bytes,
            value: bytes,
            headers: list[tuple[str, bytes]] | None = None,
        ) -> None:
            raise ConnectionError("kafka is down")

    with pytest.raises(ConnectionError):
        await relay.relay_once(pool, BrokenPublisher())

    unpublished = REGISTRY.get_sample_value("outbox_unpublished")
    age = REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds")
    assert unpublished == 1.0
    assert age is not None and age >= 0.0


async def test_relay_forwards_trace_id_from_outbox_row(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Relay передаёт trace_id строки outbox заголовком Kafka."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    repository = PostgresModerationRepository(pool)
    token = set_trace_id("trace-outbox-1")
    try:
        await repository.create_task(item.id)
    finally:
        reset_trace_id(token)
    publisher = FakePublisher()

    await repository.publish_unpublished(publisher)

    assert publisher.headers == [[("trace_id", b"trace-outbox-1")]]


class BrokenPublishRepository:
    """Репозиторий, у которого одновременно падают публикация и метрики."""

    def __init__(self, pool: object) -> None:
        pass

    async def publish_unpublished(self, publisher: object, limit: int = 100) -> int:
        raise ConnectionError("kafka is down")

    async def outbox_stats(self) -> tuple[int, float]:
        raise RuntimeError("db is down")


async def test_relay_once_keeps_publish_error_when_metrics_fail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ошибка outbox_stats не подменяет исходную ошибку публикации."""
    monkeypatch.setattr(relay, "PostgresModerationRepository", BrokenPublishRepository)

    with pytest.raises(ConnectionError, match="kafka is down"):
        await relay.relay_once(object(), object())


class FakeRelayPool:
    """Пул, который запоминает закрытие."""

    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class FakeLifecyclePublisher:
    """Публикатор с настраиваемым сбоем старта и записью остановки."""

    def __init__(self, *, fail_start: bool = False) -> None:
        self.fail_start = fail_start
        self.start_calls = 0
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.start_calls += 1
        if self.fail_start:
            raise ConnectionError("kafka is down")
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def send_and_wait(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        pass


async def test_relay_retries_publisher_start_and_closes_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Сбой старта публикатора повторяется с новым клиентом и закрывает ресурсы."""
    first = FakeLifecyclePublisher(fail_start=True)
    second = FakeLifecyclePublisher()
    created = [first, second]
    pool = FakeRelayPool()
    stop = asyncio.Event()
    sleeps: list[float] = []
    relayed: list[object] = []

    def fake_create_publisher() -> FakeLifecyclePublisher:
        return created.pop(0)

    async def fake_create_pool() -> FakeRelayPool:
        return pool

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    async def fake_relay_once(
        pool_arg: object,
        publisher_arg: object,
        limit: int = 100,
    ) -> int:
        relayed.append(publisher_arg)
        stop.set()
        return 1

    monkeypatch.setattr(relay, "create_publisher", fake_create_publisher)
    monkeypatch.setattr(relay, "create_pool", fake_create_pool)
    monkeypatch.setattr(relay, "start_http_server", lambda port: None)
    monkeypatch.setattr(relay.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(relay, "relay_once", fake_relay_once)

    await relay.run_forever(delay=0.01, stop_event=stop)

    assert first.start_calls == 1
    assert first.stopped is True
    assert second.start_calls == 1
    assert second.started is True
    assert second.stopped is True
    assert relayed == [second]
    assert sleeps == [0.01]
    assert pool.closed is True


async def test_relay_run_forever_stops_when_event_is_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Установленный сигнал остановки завершает relay без запуска публикатора."""
    pool = FakeRelayPool()
    stop = asyncio.Event()
    stop.set()
    created: list[object] = []

    async def fake_create_pool() -> FakeRelayPool:
        return pool

    monkeypatch.setattr(relay, "create_pool", fake_create_pool)
    monkeypatch.setattr(relay, "create_publisher", lambda: created.append(object()))
    monkeypatch.setattr(relay, "start_http_server", lambda port: None)

    await relay.run_forever(delay=0.01, stop_event=stop)

    assert created == []
    assert pool.closed is True
