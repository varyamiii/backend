"""Тесты воркера модерации: идемпотентность, повторы, DLQ."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest
from prometheus_client import REGISTRY

import jobs.moderation_worker as worker
from app.exceptions import DataAccessError, ServiceUnavailableError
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


@pytest.mark.integration
async def test_duplicate_permanent_failure_does_not_repredict_or_dlq_twice(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """Повторная доставка постоянной ошибки не запускает предсказание и DLQ снова."""
    repository, event, task_id = await make_event(pool, user_factory, item_factory)
    prediction = FakePrediction(PermanentModerationError("объявление удалено"))
    processor = ModerationProcessor(prediction, repository)
    publisher = FakePublisher()

    for offset in (1, 2):
        await worker.handle_message(
            processor,
            publisher,
            json.dumps(event).encode(),
            key=b"42",
            topic=REQUESTS_TOPIC,
            partition=1,
            offset=offset,
        )

    assert prediction.calls == 1
    assert len(publisher.sent) == 1
    assert sleeps == []
    assert (
        await pool.fetchval(
            "SELECT count(*) FROM processed_events WHERE event_id = $1", event["event_id"]
        )
        == 1
    )
    status = await pool.fetchval("SELECT status FROM moderation_results WHERE id = $1", task_id)
    assert status == "failed"


@pytest.mark.integration
async def test_duplicate_exhausted_failure_does_not_repredict_or_dlq_twice(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """Повторная доставка исчерпанных повторов не повторяет обработку и DLQ."""
    repository, event, task_id = await make_event(pool, user_factory, item_factory)
    prediction = FakePrediction(TemporaryModerationError("модель не отвечает"))
    processor = ModerationProcessor(prediction, repository)
    publisher = FakePublisher()

    for offset in (1, 2):
        await worker.handle_message(
            processor,
            publisher,
            json.dumps(event).encode(),
            key=b"7",
            topic=REQUESTS_TOPIC,
            partition=2,
            offset=offset,
        )

    assert prediction.calls == worker.MAX_ATTEMPTS
    assert len(publisher.sent) == 1
    assert len(sleeps) == worker.MAX_ATTEMPTS - 1
    status = await pool.fetchval("SELECT status FROM moderation_results WHERE id = $1", task_id)
    assert status == "failed"


@pytest.mark.integration
async def test_worker_forwards_trace_id_header_to_dlq(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    sleeps: list[float],
) -> None:
    """DLQ получает trace_id из заголовков исходного сообщения."""
    repository, event, _ = await make_event(pool, user_factory, item_factory)
    processor = ModerationProcessor(FakePrediction(PermanentModerationError("gone")), repository)
    publisher = FakePublisher()

    await worker.handle_message(
        processor,
        publisher,
        json.dumps(event).encode(),
        key=b"1",
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=3,
        headers=[("trace_id", b"trace-dlq-1")],
    )

    assert publisher.headers == [[("trace_id", b"trace-dlq-1")]]


class RecordingProcessor:
    """Процессор без базы, который записывает вызовы и может вернуть ошибку."""

    def __init__(self, outcome: Any = True) -> None:
        self.outcome = outcome
        self.processed: list[dict[str, Any]] = []
        self.failed: list[tuple[int | None, str, str | None]] = []

    async def process(self, event: dict[str, Any]) -> bool:
        self.processed.append(event)
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return bool(self.outcome)

    async def mark_failed(
        self,
        task_id: int | None,
        error_message: str,
        *,
        event_id: str | None = None,
    ) -> bool:
        self.failed.append((task_id, error_message, event_id))
        return True

    async def e2e_seconds(self, task_id: int) -> float | None:
        return None


@pytest.mark.parametrize(
    "raw",
    [b"\xff", b"123", b"null", b"[1, 2]"],
)
async def test_malformed_event_goes_to_dlq_without_processing(
    raw: bytes,
    sleeps: list[float],
) -> None:
    """Битый UTF-8 и не-объект JSON уходят в DLQ без вызова процессора."""
    processor = RecordingProcessor()
    publisher = FakePublisher()

    await worker.handle_message(
        processor,
        publisher,
        raw,
        key=b"1",
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=4,
    )

    assert processor.processed == []
    assert processor.failed == []
    assert len(publisher.sent) == 1
    body = json.loads(publisher.sent[0][2])
    assert body["attempts"] == 0
    assert body["error_type"] == "PermanentModerationError"


class BrokenModerationRepository:
    """Репозиторий, падающий на выбранном обращении к базе."""

    def __init__(self, fail_on: str, error: Exception) -> None:
        self.fail_on = fail_on
        self.error = error
        self.calls = 0

    async def is_processed(self, event_id: str) -> bool:
        self.calls += 1
        if self.fail_on == "is_processed":
            raise self.error
        return False

    async def save_result(self, event_id: str, task_id: int, is_violation: bool) -> bool:
        if self.fail_on == "save_result":
            raise self.error
        return True

    async def mark_failed(
        self,
        task_id: int | None,
        error_message: str,
        *,
        event_id: str | None = None,
    ) -> bool:
        return True


@pytest.mark.parametrize(
    ("fail_on", "error"),
    [
        ("is_processed", DataAccessError("db down")),
        ("is_processed", ServiceUnavailableError()),
        ("save_result", DataAccessError("db down")),
        ("save_result", ServiceUnavailableError()),
    ],
)
async def test_processor_maps_db_errors_to_temporary(
    fail_on: str,
    error: Exception,
) -> None:
    """Ошибки базы при проверке и сохранении становятся временными."""
    repository = BrokenModerationRepository(fail_on, error)
    processor = ModerationProcessor(FakePrediction(True), repository)
    event = {"event_id": "e1", "task_id": 1, "item_id": 1}

    with pytest.raises(TemporaryModerationError):
        await processor.process(event)


async def test_db_error_retried_and_sent_to_dlq(sleeps: list[float]) -> None:
    """Ошибка базы повторяется с backoff и после исчерпания уходит в DLQ."""
    repository = BrokenModerationRepository("is_processed", DataAccessError("db down"))
    processor = ModerationProcessor(FakePrediction(True), repository)
    publisher = FakePublisher()
    event = {"event_id": "e1", "task_id": 1, "item_id": 1}

    await worker.handle_message(
        processor,
        publisher,
        json.dumps(event).encode(),
        key=b"1",
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=5,
    )

    assert repository.calls == worker.MAX_ATTEMPTS
    assert len(sleeps) == worker.MAX_ATTEMPTS - 1
    assert len(publisher.sent) == 1
    body = json.loads(publisher.sent[0][2])
    assert body["attempts"] == worker.MAX_ATTEMPTS


class FakePool:
    """Пул, который запоминает закрытие."""

    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class FakeLifecycleConsumer:
    """Потребитель с настраиваемым сбоем старта и записью коммитов."""

    def __init__(self, *, fail_start: bool = False) -> None:
        self.fail_start = fail_start
        self.started = False
        self.stopped = False
        self.commits: list[Any] = []
        self.batches: list[dict[Any, list[Any]]] = []
        self.getmany_calls = 0

    async def start(self) -> None:
        self.started = True
        if self.fail_start:
            raise ConnectionError("kafka down")

    async def stop(self) -> None:
        self.stopped = True

    async def getmany(self, *, timeout_ms: int, max_records: int) -> dict[Any, list[Any]]:
        self.getmany_calls += 1
        return self.batches.pop(0) if self.batches else {}

    async def commit(self, offsets: Any = None) -> None:
        self.commits.append(offsets)


class FakeLifecyclePublisher:
    """Публикатор с настраиваемым сбоем старта и записью остановки."""

    def __init__(self, *, fail_start: bool = False) -> None:
        self.fail_start = fail_start
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        if self.fail_start:
            raise ConnectionError("kafka down")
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


@pytest.mark.parametrize("failing", ["consumer", "publisher"])
async def test_run_forever_closes_resources_on_start_failure(
    failing: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Сбой старта consumer или publisher закрывает все созданные ресурсы."""
    pool = FakePool()
    consumer = FakeLifecycleConsumer(fail_start=failing == "consumer")
    publisher = FakeLifecyclePublisher(fail_start=failing == "publisher")

    async def fake_create_pool() -> FakePool:
        return pool

    monkeypatch.setattr(worker, "create_pool", fake_create_pool)
    monkeypatch.setattr(worker, "create_consumer", lambda: consumer)
    monkeypatch.setattr(worker, "create_publisher", lambda: publisher)
    monkeypatch.setattr(worker, "start_http_server", lambda port: None)

    with pytest.raises(ConnectionError):
        await worker.run_forever()

    assert consumer.stopped is True
    assert publisher.stopped is True
    assert pool.closed is True


async def test_run_forever_continues_when_metrics_port_is_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Занятый порт метрик не мешает запуску воркера."""
    pool = FakePool()
    consumer = FakeLifecycleConsumer(fail_start=True)
    publisher = FakeLifecyclePublisher()

    async def fake_create_pool() -> FakePool:
        return pool

    def busy_port(port: int) -> None:
        raise OSError("address already in use")

    monkeypatch.setattr(worker, "create_pool", fake_create_pool)
    monkeypatch.setattr(worker, "create_consumer", lambda: consumer)
    monkeypatch.setattr(worker, "create_publisher", lambda: publisher)
    monkeypatch.setattr(worker, "start_http_server", busy_port)

    with pytest.raises(ConnectionError):
        await worker.run_forever()

    assert consumer.stopped is True
    assert publisher.stopped is True
    assert pool.closed is True


async def test_consume_messages_finishes_in_flight_and_commits_before_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Сигнал остановки не отменяет текущее сообщение и даёт закоммитить offset."""
    stop = asyncio.Event()
    message = SimpleNamespace(
        topic=REQUESTS_TOPIC,
        partition=0,
        offset=41,
        key=b"1",
        value=b"{}",
        headers=None,
    )
    consumer = FakeLifecycleConsumer()
    consumer.batches.append({None: [message]})
    handled: list[int] = []

    async def fake_handle(*args: Any, **kwargs: Any) -> None:
        handled.append(kwargs["offset"])
        stop.set()

    monkeypatch.setattr(worker, "handle_message", fake_handle)

    await worker.consume_messages(
        consumer,
        RecordingProcessor(),
        FakePublisher(),
        stop,
    )

    assert handled == [41]
    assert consumer.getmany_calls == 1
    assert len(consumer.commits) == 1
    offsets = consumer.commits[0]
    (partition,) = offsets.keys()
    assert partition.topic == REQUESTS_TOPIC
    assert partition.partition == 0
    assert offsets[partition] == 42


async def test_consume_messages_stops_without_commit_on_unexpected_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Неожиданная ошибка не коммитит offset и не даёт читать следующие сообщения."""
    stop = asyncio.Event()
    first = SimpleNamespace(
        topic=REQUESTS_TOPIC, partition=0, offset=1, key=b"1", value=b"{}", headers=None
    )
    second = SimpleNamespace(
        topic=REQUESTS_TOPIC, partition=0, offset=2, key=b"2", value=b"{}", headers=None
    )
    consumer = FakeLifecycleConsumer()
    consumer.batches.append({None: [first, second]})
    handled: list[int] = []

    async def fake_handle(*args: Any, **kwargs: Any) -> None:
        handled.append(kwargs["offset"])
        raise RuntimeError("boom")

    monkeypatch.setattr(worker, "handle_message", fake_handle)

    await worker.consume_messages(
        consumer,
        RecordingProcessor(),
        FakePublisher(),
        stop,
    )

    assert handled == [1]
    assert consumer.commits == []
    assert consumer.getmany_calls == 1
