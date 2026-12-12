"""Доступ к данным задач модерации, outbox и обработанных событий."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

import asyncpg
from loguru import logger

from app.exceptions import DataAccessError
from app.repositories.predictions import PredictionCache

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"
TASK_COLUMNS = "id, item_id, status, is_violation, error_message"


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

    async def send_and_wait(self, topic: str, key: bytes, value: bytes) -> None:
        """Публикует сообщение и дожидается подтверждения брокера."""
        ...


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

    async def mark_failed(self, task_id: int, error_message: str) -> None:
        """Переводит задачу в статус failed с текстом ошибки."""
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
        payload = {
            "event_id": event_id,
            "task_id": None,
            "item_id": item_id,
            "created_at": datetime.now(UTC).isoformat(),
        }
        try:
            async with self._pool.acquire() as connection, connection.transaction():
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
                    INSERT INTO outbox (event_id, topic, key, payload)
                    VALUES ($1, $2, $3, $4::jsonb)
                    """,
                    event_id,
                    REQUESTS_TOPIC,
                    str(item_id),
                    json.dumps(payload, ensure_ascii=False),
                )
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось создать задачу модерации") from exc
        return task_id

    async def get(self, task_id: int) -> ModerationTask | None:
        try:
            row = await self._pool.fetchrow(
                f"SELECT {TASK_COLUMNS} FROM moderation_results WHERE id = $1", task_id
            )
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
            return bool(
                await self._pool.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)", event_id
                )
            )
        except asyncpg.PostgresError as exc:
            raise DataAccessError() from exc

    async def save_result(self, event_id: str, task_id: int, is_violation: bool) -> bool:
        try:
            async with self._pool.acquire() as connection, connection.transaction():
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
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось сохранить результат модерации") from exc
        return True

    async def mark_failed(self, task_id: int, error_message: str) -> None:
        try:
            await self._pool.execute(
                """
                UPDATE moderation_results
                SET status = 'failed', error_message = $2, processed_at = now()
                WHERE id = $1
                """,
                task_id,
                error_message,
            )
        except asyncpg.PostgresError as exc:
            raise DataAccessError("Не удалось обновить задачу модерации") from exc

    async def publish_unpublished(self, publisher: EventPublisher, limit: int = 100) -> int:
        """Публикует пачку событий под блокировкой строк.

        Строки захватываются через FOR UPDATE SKIP LOCKED, поэтому несколько
        relay не берут одно событие. Отметка published_at и публикация идут в
        одной транзакции: сбой Kafka откатывает отметку и событие уходит снова.
        """
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                rows = await connection.fetch(
                    """
                    SELECT event_id, topic, key, payload
                    FROM outbox
                    WHERE published_at IS NULL
                    ORDER BY created_at
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
                    """,
                    limit,
                )
                for row in rows:
                    await publisher.send_and_wait(
                        row["topic"],
                        row["key"].encode(),
                        row["payload"].encode(),
                    )
                if rows:
                    await connection.execute(
                        "UPDATE outbox SET published_at = now() WHERE event_id = ANY($1::text[])",
                        [row["event_id"] for row in rows],
                    )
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

    async def mark_failed(self, task_id: int, error_message: str) -> None:
        await self._repository.mark_failed(task_id, error_message)
        await self._cache.delete_task_result(task_id)

    async def publish_unpublished(self, publisher: EventPublisher, limit: int = 100) -> int:
        return await self._repository.publish_unpublished(publisher, limit)
