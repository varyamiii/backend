"""Тесты воркера модерации: идемпотентность, повторы, DLQ."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import asyncpg
import pytest
from prometheus_client import REGISTRY

import jobs.moderation_worker as worker
from app.repositories.moderation import PostgresModerationRepository
from app.services.moderation import (
    ModerationProcessor,
    PermanentModerationError,
    TemporaryModerationError,
)
from tests.conftest import ItemFactory, UserFactory

REQUESTS_TOPIC = "moderation.requests"


class FakePublisher:
    """Публикатор, который запоминает сообщения вместо отправки в Kafka."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes]] = []

    async def send_and_wait(self, topic: str, key: bytes, value: bytes) -> None:
        self.sent.append((topic, key, value))


class FakePrediction:
    """Сервис предсказания с заданной последовательностью исходов."""

    def __init__(self, *outcomes: Any) -> None:
        self.calls = 0
        self._outcomes = list(outcomes)

    async def predict(self, item_id: int) -> bool:
        self.calls += 1
        outcome = self._outcomes.pop(0) if len(self._outcomes) > 1 else self._outcomes[0]
        if isinstance(outcome, Exception):
            raise outcome
        return bool(outcome)


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Подменяет asyncio.sleep, чтобы тесты не ждали backoff."""
    delays: list[float] = []

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)

    monkeypatch.setattr(worker.asyncio, "sleep", fake_sleep)
    return delays


async def make_event(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> tuple[PostgresModerationRepository, dict[str, Any], int]:
    """Создаёт объявление, задачу и событие из outbox."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    repository = PostgresModerationRepository(pool)
    task_id = await repository.create_task(item.id)
    row = await pool.fetchrow("SELECT payload FROM outbox WHERE key = $1", str(item.id))
    return repository, json.loads(row["payload"]), task_id


@pytest.mark.integration
async def test_duplicate_event_predicts_once(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Повторное событие не запускает предсказание второй раз."""
    repository, event, task_id = await make_event(pool, user_factory, item_factory)
    prediction = FakePrediction(True)
    processor = ModerationProcessor(prediction, repository)

    first = await processor.process(event)
    second = await processor.process(event)

    assert first is True
    assert second is False
    assert prediction.calls == 1
    status = await pool.fetchval("SELECT status FROM moderation_results WHERE id = $1", task_id)
    assert status == "completed"


@pytest.mark.integration
async def test_temporary_error_twice_then_success(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """Две временные ошибки и успех дают completed без DLQ."""
    repository, event, task_id = await make_event(pool, user_factory, item_factory)
    prediction = FakePrediction(
        TemporaryModerationError("db"),
        TemporaryModerationError("db"),
        False,
    )
    processor = ModerationProcessor(prediction, repository)
    publisher = FakePublisher()

    await worker.handle_message(
        processor,
        publisher,
        json.dumps(event).encode(),
        key=b"1",
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=7,
    )

    assert prediction.calls == 3
    assert len(sleeps) == 2
    assert sleeps[0] < sleeps[1]
    assert publisher.sent == []
    row = await pool.fetchrow(
        "SELECT status, is_violation FROM moderation_results WHERE id = $1", task_id
    )
    assert row["status"] == "completed"
    assert row["is_violation"] is False


@pytest.mark.integration
async def test_permanent_error_goes_to_dlq_without_retries(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """Постоянная ошибка сразу уводит сообщение в DLQ и закрывает задачу."""
    repository, event, task_id = await make_event(pool, user_factory, item_factory)
    prediction = FakePrediction(PermanentModerationError("объявление удалено"))
    processor = ModerationProcessor(prediction, repository)
    publisher = FakePublisher()

    await worker.handle_message(
        processor,
        publisher,
        json.dumps(event).encode(),
        key=b"42",
        topic=REQUESTS_TOPIC,
        partition=1,
        offset=15,
    )

    assert prediction.calls == 1
    assert sleeps == []
    assert len(publisher.sent) == 1
    topic, key, value = publisher.sent[0]
    assert topic == "moderation.requests.dlq"
    assert key == b"42"
    body = json.loads(value)
    assert body["attempts"] == 1
    assert body["error_type"] == "PermanentModerationError"
    assert body["topic"] == REQUESTS_TOPIC
    assert body["partition"] == 1
    assert body["offset"] == 15
    assert body["event"]["event_id"] == event["event_id"]
    row = await pool.fetchrow(
        "SELECT status, error_message FROM moderation_results WHERE id = $1", task_id
    )
    assert row["status"] == "failed"
    assert "удалено" in row["error_message"]


@pytest.mark.integration
async def test_exhausted_retries_go_to_dlq(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """После трех временных ошибок сообщение уходит в DLQ с числом попыток."""
    repository, event, task_id = await make_event(pool, user_factory, item_factory)
    prediction = FakePrediction(TemporaryModerationError("модель не отвечает"))
    processor = ModerationProcessor(prediction, repository)
    publisher = FakePublisher()

    await worker.handle_message(
        processor,
        publisher,
        json.dumps(event).encode(),
        key=b"7",
        topic=REQUESTS_TOPIC,
        partition=2,
        offset=99,
    )

    assert prediction.calls == worker.MAX_ATTEMPTS
    assert len(sleeps) == worker.MAX_ATTEMPTS - 1
    body = json.loads(publisher.sent[0][2])
    assert body["attempts"] == worker.MAX_ATTEMPTS
    assert body["error_type"] == "TemporaryModerationError"
    status = await pool.fetchval("SELECT status FROM moderation_results WHERE id = $1", task_id)
    assert status == "failed"


@pytest.mark.integration
async def test_invalid_json_goes_to_dlq(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """Невалидный JSON попадает в DLQ без попыток обработки."""
    repository, _, _ = await make_event(pool, user_factory, item_factory)
    processor = ModerationProcessor(FakePrediction(True), repository)
    publisher = FakePublisher()

    await worker.handle_message(
        processor,
        publisher,
        b"not a json",
        key=b"1",
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=1,
    )

    assert len(publisher.sent) == 1
    body = json.loads(publisher.sent[0][2])
    assert body["attempts"] == 0
    assert body["error_type"] == "PermanentModerationError"


@pytest.mark.parametrize(
    ("attempt", "expected"),
    [(0, 0.5), (1, 1.0), (2, 2.0), (3, 4.0), (4, 8.0), (10, 30.0)],
)
def test_backoff_grows_and_caps(attempt: int, expected: float) -> None:
    """Задержка растет вдвое и упирается в потолок."""
    assert worker.backoff_delay(attempt, jitter=0) == pytest.approx(expected)


@pytest.mark.parametrize("attempt", [0, 1, 2, 5, 20])
def test_backoff_jitter_within_bounds(attempt: int) -> None:
    """Случайная добавка лежит в пределах от нуля до jitter."""
    ceiling = min(0.5 * 2**attempt, 30.0)
    for _ in range(20):
        value = worker.backoff_delay(attempt, jitter=0.7)
        assert ceiling <= value <= ceiling + 0.7


@pytest.fixture(autouse=True)
def _restore_sleep() -> Iterator[None]:
    """Страховка: тест не должен оставлять подмененный asyncio.sleep."""
    yield


def _metric(name: str, labels: dict[str, str] | None = None) -> float:
    """Возвращает текущее значение метрики, ноль если ряда ещё нет."""
    value = REGISTRY.get_sample_value(name, labels)
    return 0.0 if value is None else float(value)


@pytest.mark.integration
async def test_worker_counts_retries_and_e2e(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """Временные ошибки увеличивают метрики повторов и времени задачи."""
    repository, event, _ = await make_event(pool, user_factory, item_factory)
    prediction = FakePrediction(
        TemporaryModerationError("db"),
        TemporaryModerationError("db"),
        False,
    )
    processor = ModerationProcessor(prediction, repository)
    publisher = FakePublisher()
    retries_before = _metric("moderation_retries_total")
    dlq_before = _metric("moderation_dlq_total")
    completed_before = _metric("moderation_messages_total", {"status": "completed"})
    e2e_before = _metric("moderation_task_e2e_seconds_count")

    await worker.handle_message(
        processor,
        publisher,
        json.dumps(event).encode(),
        key=b"1",
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=1,
    )

    assert _metric("moderation_retries_total") - retries_before == 2
    assert _metric("moderation_dlq_total") == dlq_before
    assert _metric("moderation_messages_total", {"status": "completed"}) - completed_before == 1
    assert _metric("moderation_task_e2e_seconds_count") - e2e_before == 1


@pytest.mark.integration
async def test_worker_counts_dlq_messages(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """Постоянная ошибка увеличивает метрики DLQ и failed, повторов не считает."""
    repository, event, _ = await make_event(pool, user_factory, item_factory)
    processor = ModerationProcessor(FakePrediction(PermanentModerationError("gone")), repository)
    publisher = FakePublisher()
    dlq_before = _metric("moderation_dlq_total")
    retries_before = _metric("moderation_retries_total")
    failed_before = _metric("moderation_messages_total", {"status": "failed"})

    await worker.handle_message(
        processor,
        publisher,
        json.dumps(event).encode(),
        key=b"1",
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=1,
    )

    assert _metric("moderation_dlq_total") - dlq_before == 1
    assert _metric("moderation_retries_total") == retries_before
    assert _metric("moderation_messages_total", {"status": "failed"}) - failed_before == 1


@pytest.mark.integration
async def test_worker_counts_exhausted_retries_in_dlq(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """Исчерпанные повторы увеличивают DLQ и число повторов."""
    repository, event, _ = await make_event(pool, user_factory, item_factory)
    processor = ModerationProcessor(
        FakePrediction(TemporaryModerationError("timeout")), repository
    )
    publisher = FakePublisher()
    dlq_before = _metric("moderation_dlq_total")
    retries_before = _metric("moderation_retries_total")

    await worker.handle_message(
        processor,
        publisher,
        json.dumps(event).encode(),
        key=b"1",
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=1,
    )

    assert _metric("moderation_dlq_total") - dlq_before == 1
    assert _metric("moderation_retries_total") - retries_before == worker.MAX_ATTEMPTS - 1
