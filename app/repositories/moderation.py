"""Доступ к данным задач модерации, outbox и обработанных событий."""

from __future__ import annotations

import inspect
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

import asyncpg
from loguru import logger

from app.core.tracing import current_trace_id, reset_trace_id, set_trace_id
from app.db import acquired_connection
from app.exceptions import DataAccessError, ServiceUnavailableError
from app.repositories.predictions import PredictionCache
from app.settings import kafka_dlq_topic, kafka_requests_topic

DEFAULT_REQUESTS_TOPIC = "moderation.requests"
DEFAULT_DLQ_TOPIC = "moderation.requests.dlq"
REQUESTS_TOPIC = kafka_requests_topic()
DLQ_TOPIC = kafka_dlq_topic()
TASK_COLUMNS = "id, item_id, status, is_violation, error_message"


def requests_topic() -> str:
    """Возвращает топик запросов из настроек."""
    return kafka_requests_topic()


def dlq_topic() -> str:
    """Возвращает топик DLQ из настроек."""
    return kafka_dlq_topic()


@dataclass(frozen=True, slots=True)
class ModerationTask:
    """Задача модерации в том виде, в каком её читает HTTP-слой."""

    id: int
    item_id: int
    status: str
    is_violation: bool | None
    error_message: str | None


@dataclass(frozen=True, slots=True)
class OutboxEvent:
    """Неотправленное событие outbox."""

    event_id: str
    topic: str
    key: str
    value: bytes


class EventPublisher(Protocol):
    """Публикатор событий, в рабочем процессе это Kafka."""

    async def send_and_wait(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        """Публикует сообщение и дожидается подтверждения брокера."""
        ...


async def send_with_headers(
    publisher: EventPublisher,
    topic: str,
    key: bytes,
    value: bytes,
    headers: list[tuple[str, bytes]] | None,
) -> None:
    """Передаёт headers, если публикатор их поддерживает, иначе зовёт старый метод."""
    if headers and "headers" in inspect.signature(publisher.send_and_wait).parameters:
        await publisher.send_and_wait(topic, key, value, headers=headers)
        return
    await publisher.send_and_wait(topic, key, value)


class ModerationRepository(Protocol):
    """Хранилище задач модерации."""

    async def create_task(self, item_id: int) -> int:
        """Создаёт задачу и событие outbox в одной транзакции."""
        ...

    async def get(self, task_id: int) -> ModerationTask | None:
        """Возвращает задачу или None."""
        ...

    async def is_processed(self, event_id: str) -> bool:
        """Сообщает, обрабатывалось ли событие раньше."""
        ...

    async def save_result(self, event_id: str, task_id: int, is_violation: bool) -> bool:
        """Записывает результат и отметку об обработке в одной транзакции.

        Возвращает False, если событие уже отмечено как обработанное.
        """
        ...

    async def mark_failed(
        self,
        task_id: int | None,
        error_message: str,
        *,
        event_id: str | None = None,
    ) -> bool:
        """Переводит задачу в статус failed и отмечает событие обработанным.

        Возвращает False, если событие уже было отмечено как обработанное.
        """
        ...

    async def task_e2e_seconds(self, task_id: int) -> float | None:
        """Возвращает время от создания задачи до сохранения результата."""
        ...

    async def publish_unpublished(self, publisher: EventPublisher, limit: int = 100) -> int:
        """Публикует неотправленные события и возвращает их число."""
        ...


class PostgresModerationRepository:
    """Хранилище задач модерации в PostgreSQL."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def create_task(self, item_id: int) -> int:
        event_id = str(uuid.uuid4())
        trace_id = current_trace_id() or "-"
        payload = {
            "event_id": event_id,
            "task_id": None,
            "item_id": item_id,
            "created_at": datetime.now(UTC).isoformat(),
        }
        try:
            async with acquired_connection(self._pool) as connection, connection.transaction():
                task_id = await connection.fetchval(
                    """
                    INSERT INTO moderation_results (item_id, status)
                    VALUES ($1, 'pending')
                    RETURNING id
                    """,
                    item_id,
                )
                payload["task_id"] = task_id
                await connection.execute(
                    """
                    INSERT INTO outbox (event_id, topic, key, payload, trace_id)
                    VALUES ($1, $2, $3, $4::jsonb, $5)
                    """,
                    event_id,
                    requests_topic(),
                    str(item_id),
                    json.dumps(payload, ensure_ascii=False),
                    trace_id,
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось создать задачу модерации") from exc
        return task_id

    async def get(self, task_id: int) -> ModerationTask | None:
        try:
            async with acquired_connection(self._pool) as connection:
                row = await connection.fetchrow(
                    f"SELECT {TASK_COLUMNS} FROM moderation_results WHERE id = $1", task_id
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError() from exc
        if row is None:
            return None
        return ModerationTask(
            id=row["id"],
            item_id=row["item_id"],
            status=row["status"],
            is_violation=row["is_violation"],
            error_message=row["error_message"],
        )

    async def is_processed(self, event_id: str) -> bool:
        try:
            async with acquired_connection(self._pool) as connection:
                return bool(
                    await connection.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)",
                        event_id,
                    )
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError() from exc

    async def save_result(self, event_id: str, task_id: int, is_violation: bool) -> bool:
        try:
            async with acquired_connection(self._pool) as connection, connection.transaction():
                inserted = await connection.fetchval(
                    """
                    INSERT INTO processed_events (event_id)
                    VALUES ($1)
                    ON CONFLICT DO NOTHING
                    RETURNING event_id
                    """,
                    event_id,
                )
                if inserted is None:
                    return False
                await connection.execute(
                    """
                    UPDATE moderation_results
                    SET status = 'completed', is_violation = $2, processed_at = now()
                    WHERE id = $1
                    """,
                    task_id,
                    is_violation,
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось сохранить результат модерации") from exc
        return True

    async def mark_failed(
        self,
        task_id: int | None,
        error_message: str,
        *,
        event_id: str | None = None,
    ) -> bool:
        try:
            async with acquired_connection(self._pool) as connection, connection.transaction():
                if event_id is not None:
                    inserted = await connection.fetchval(
                        """
                        INSERT INTO processed_events (event_id)
                        VALUES ($1)
                        ON CONFLICT DO NOTHING
                        RETURNING event_id
                        """,
                        event_id,
                    )
                    if inserted is None:
                        return False
                if task_id is not None:
                    await connection.execute(
                        """
                        UPDATE moderation_results
                        SET status = 'failed', error_message = $2, processed_at = now()
                        WHERE id = $1
                        """,
                        task_id,
                        error_message,
                    )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось обновить задачу модерации") from exc
        return True

    async def task_e2e_seconds(self, task_id: int) -> float | None:
        try:
            async with acquired_connection(self._pool) as connection:
                value = await connection.fetchval(
                    """
                    SELECT EXTRACT(EPOCH FROM (processed_at - created_at))
                    FROM moderation_results
                    WHERE id = $1 AND processed_at IS NOT NULL
                    """,
                    task_id,
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось прочитать время задачи модерации") from exc
        return None if value is None else float(value)

    async def outbox_stats(self) -> tuple[int, float]:
        """Возвращает число неотправленных строк outbox и возраст самой старой."""
        try:
            async with acquired_connection(self._pool) as connection:
                row = await connection.fetchrow(
                    """
                    SELECT count(*) AS qty,
                           COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) AS oldest
                    FROM outbox
                    WHERE published_at IS NULL
                    """
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось прочитать состояние outbox") from exc
        return int(row["qty"]), float(row["oldest"])

    async def publish_unpublished(self, publisher: EventPublisher, limit: int = 100) -> int:
        """Публикует пачку событий под блокировкой строк.

        Строки захватываются через FOR UPDATE SKIP LOCKED, поэтому несколько
        relay не берут одно событие. Отметка published_at и публикация идут в
        одной транзакции: сбой Kafka откатывает отметку и событие уходит снова.
        """
        try:
            async with acquired_connection(self._pool) as connection, connection.transaction():
                rows = await connection.fetch(
                    """
                    SELECT event_id, topic, key, payload, trace_id
                    FROM outbox
                    WHERE published_at IS NULL
                    ORDER BY created_at
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
                    """,
                    limit,
                )
                for row in rows:
                    trace_id = row["trace_id"]
                    token = set_trace_id(None if trace_id in (None, "-") else trace_id)
                    try:
                        headers = (
                            [("trace_id", trace_id.encode())]
                            if trace_id not in (None, "-")
                            else None
                        )
                        await send_with_headers(
                            publisher,
                            row["topic"],
                            row["key"].encode(),
                            row["payload"].encode(),
                            headers,
                        )
                        logger.info("Relay отправил событие {}", row["event_id"])
                    finally:
                        reset_trace_id(token)
                if rows:
                    await connection.execute(
                        "UPDATE outbox SET published_at = now() WHERE event_id = ANY($1::text[])",
                        [row["event_id"] for row in rows],
                    )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось опубликовать события outbox") from exc
        if rows:
            logger.info("Relay отправил {} событий", len(rows))
        return len(rows)


class CachedModerationRepository:
    """Репозиторий задач модерации с кэшем терминальных результатов.

    Задача в статусе pending не кэшируется: её меняет воркер, и кэш отдавал бы
    устаревший ответ. Завершённый и упавший статус уже не меняются, поэтому
    живут в кэше до TTL или до закрытия объявления.
    """

    def __init__(self, repository: ModerationRepository, cache: PredictionCache) -> None:
        self._repository = repository
        self._cache = cache

    async def create_task(self, item_id: int) -> int:
        return await self._repository.create_task(item_id)

    async def get(self, task_id: int) -> ModerationTask | None:
        cached = await self._cache.get_task_result(task_id)
        if cached is not None:
            return ModerationTask(**cached)
        task = await self._repository.get(task_id)
        if task is not None and task.status != "pending":
            await self._cache.set_task_result(
                task_id,
                {
                    "id": task.id,
                    "item_id": task.item_id,
                    "status": task.status,
                    "is_violation": task.is_violation,
                    "error_message": task.error_message,
                },
            )
        return task

    async def is_processed(self, event_id: str) -> bool:
        return await self._repository.is_processed(event_id)

    async def save_result(self, event_id: str, task_id: int, is_violation: bool) -> bool:
        saved = await self._repository.save_result(event_id, task_id, is_violation)
        if saved:
            await self._cache.delete_task_result(task_id)
        return saved

    async def mark_failed(
        self,
        task_id: int | None,
        error_message: str,
        *,
        event_id: str | None = None,
    ) -> bool:
        if event_id is None:
            result = await self._repository.mark_failed(task_id, error_message)
            marked = result is not False
        else:
            marked = await self._repository.mark_failed(
                task_id, error_message, event_id=event_id
            )
        if marked and task_id is not None:
            await self._cache.delete_task_result(task_id)
        return marked

    async def task_e2e_seconds(self, task_id: int) -> float | None:
        return await self._repository.task_e2e_seconds(task_id)

    async def publish_unpublished(self, publisher: EventPublisher, limit: int = 100) -> int:
        return await self._repository.publish_unpublished(publisher, limit)
