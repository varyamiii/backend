"""Воркер модерации: читает Kafka, делает предсказание, пишет результат.

Запуск: python -m jobs.moderation_worker
"""

from __future__ import annotations

import asyncio
import json
import random
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from loguru import logger

from app.core.logging import setup_logging
from app.db import create_pool
from app.repositories.items import PostgresItemRepository
from app.repositories.moderation import EventPublisher, PostgresModerationRepository
from app.services.moderation import (
    ModerationProcessor,
    PermanentModerationError,
    TemporaryModerationError,
)
from app.services.simple_prediction import SimplePredictionService
from jobs.kafka import (
    CONSUMER_GROUP,
    DLQ_TOPIC,
    REQUESTS_TOPIC,
    KafkaPublisher,
    bootstrap_servers,
)

MAX_ATTEMPTS = 3
BASE_DELAY_SECONDS = 0.5
MAX_DELAY_SECONDS = 30.0
JITTER_SECONDS = 0.5


def backoff_delay(
    attempt: int,
    *,
    base: float = BASE_DELAY_SECONDS,
    max_delay: float = MAX_DELAY_SECONDS,
    jitter: float = JITTER_SECONDS,
) -> float:
    """Экспоненциальная задержка с потолком и случайной добавкой.

    Значение равно min(base * 2 ** attempt, max_delay) плюс случайная величина
    из [0, jitter]. Потолок ограничивает основную часть, добавка не даёт
    нескольким воркерам повторять синхронно.
    """
    return min(base * 2**attempt, max_delay) + random.uniform(0, jitter)


async def handle_with_retry[T](
    operation: Callable[[], Awaitable[T]],
    *,
    attempts: int = MAX_ATTEMPTS,
) -> T:
    """Повторяет операцию только на TemporaryModerationError.

    После последней попытки исключение уходит вызывающей стороне, постоянная
    ошибка прерывает повторы сразу.
    """
    last_attempt = attempts - 1
    for attempt in range(attempts):
        try:
            return await operation()
        except TemporaryModerationError:
            if attempt == last_attempt:
                raise
            await asyncio.sleep(backoff_delay(attempt))
    raise AssertionError("Цикл повторов завершился без результата")


async def send_to_dlq(
    publisher: EventPublisher,
    event: Any,
    error: Exception,
    attempts: int,
    *,
    key: bytes | None,
    topic: str,
    partition: int,
    offset: int,
) -> None:
    """Отправляет неудачное сообщение в DLQ с координатами и причиной."""
    body = {
        "event": event,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(UTC).isoformat(),
        "topic": topic,
        "partition": partition,
        "offset": offset,
    }
    await publisher.send_and_wait(
        DLQ_TOPIC,
        key or b"",
        json.dumps(body, ensure_ascii=False, default=str).encode(),
    )
    logger.warning(
        "Сообщение {}:{}:{} отправлено в DLQ после {} попыток: {}",
        topic,
        partition,
        offset,
        attempts,
        error,
    )


async def handle_message(
    processor: ModerationProcessor,
    publisher: EventPublisher,
    raw: bytes,
    *,
    key: bytes | None,
    topic: str,
    partition: int,
    offset: int,
) -> None:
    """Обрабатывает одно сообщение, при неудаче уводит его в DLQ.

    Порядок шагов: разбор JSON, повторы только для временных ошибок, отправка
    в DLQ и перевод задачи в failed, если обработка не удалась.
    """
    coordinates = f"{topic}:{partition}:{offset}"
    try:
        event = json.loads(raw)
    except json.JSONDecodeError as exc:
        await send_to_dlq(
            publisher,
            raw.decode(errors="replace"),
            PermanentModerationError(f"Некорректный JSON: {exc}"),
            0,
            key=key,
            topic=topic,
            partition=partition,
            offset=offset,
        )
        return

    attempts = 0

    async def operation() -> bool:
        nonlocal attempts
        attempts += 1
        return await processor.process(event)

    try:
        await handle_with_retry(operation)
    except (PermanentModerationError, TemporaryModerationError) as exc:
        await send_to_dlq(
            publisher,
            event,
            exc,
            attempts,
            key=key,
            topic=topic,
            partition=partition,
            offset=offset,
        )
        task_id = event.get("task_id") if isinstance(event, dict) else None
        if task_id is not None:
            await processor.mark_failed(int(task_id), str(exc))
    else:
        logger.info("Сообщение {} обработано за {} попыток", coordinates, attempts)


async def run_forever() -> None:
    """Читает топик запросов и коммитит offset только после обработки."""
    pool = await create_pool()
    repository = PostgresModerationRepository(pool)
    processor = ModerationProcessor(
        SimplePredictionService(PostgresItemRepository(pool)),
        repository,
    )
    consumer = AIOKafkaConsumer(
        REQUESTS_TOPIC,
        bootstrap_servers=bootstrap_servers(),
        group_id=CONSUMER_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap_servers())
    publisher = KafkaPublisher(producer)
    await consumer.start()
    await publisher.start()
    try:
        async for message in consumer:
            try:
                await handle_message(
                    processor,
                    publisher,
                    message.value or b"",
                    key=message.key,
                    topic=message.topic,
                    partition=message.partition,
                    offset=message.offset,
                )
            except Exception:
                # shortcut: неожиданная ошибка не коммитит offset, но и не
                # останавливает чтение, при рестарте сообщение вернётся в работу.
                logger.exception(
                    "Неожиданная ошибка на {}:{}:{}",
                    message.topic,
                    message.partition,
                    message.offset,
                )
                continue
            await consumer.commit()
    finally:
        await publisher.stop()
        await consumer.stop()
        await pool.close()


def main() -> None:
    """Точка входа процесса воркера."""
    setup_logging()
    asyncio.run(run_forever())


if __name__ == "__main__":
    main()
