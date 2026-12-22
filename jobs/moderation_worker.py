"""Воркер модерации: читает Kafka, делает предсказание, пишет результат.

Запуск: python -m jobs.moderation_worker
"""

from __future__ import annotations

import asyncio
import json
import random
import signal
from collections.abc import Awaitable, Callable, Iterable
from datetime import UTC, datetime
from typing import Any

import asyncpg
from aiokafka import AIOKafkaConsumer
from aiokafka.structs import TopicPartition
from loguru import logger
from prometheus_client import start_http_server

from app.core.logging import setup_logging
from app.core.tracing import current_trace_id, reset_trace_id, set_trace_id
from app.core.worker_metrics import (
    MODERATION_DLQ_TOTAL,
    MODERATION_MESSAGES_TOTAL,
    MODERATION_RETRIES_TOTAL,
    MODERATION_TASK_E2E_SECONDS,
)
from app.db import create_pool
from app.repositories.items import PostgresItemRepository
from app.repositories.moderation import (
    EventPublisher,
    PostgresModerationRepository,
    send_with_headers,
)
from app.services.moderation import (
    ModerationProcessor,
    PermanentModerationError,
    TemporaryModerationError,
)
from app.services.simple_prediction import SimplePredictionService
from app.settings import worker_metrics_port
from jobs.kafka import (
    KafkaPublisher,
    create_consumer,
    create_publisher,
    dlq_topic,
)

MAX_ATTEMPTS = 3
BASE_DELAY_SECONDS = 0.5
MAX_DELAY_SECONDS = 30.0
JITTER_SECONDS = 0.5
FETCH_TIMEOUT_MS = 500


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
            MODERATION_RETRIES_TOTAL.inc()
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
    trace_id = current_trace_id()
    await send_with_headers(
        publisher,
        dlq_topic(),
        key or b"",
        json.dumps(body, ensure_ascii=False, default=str).encode(),
        [("trace_id", trace_id.encode())] if trace_id else None,
    )
    MODERATION_DLQ_TOTAL.inc()
    logger.warning(
        "Сообщение {}:{}:{} отправлено в DLQ после {} попыток: {}",
        topic,
        partition,
        offset,
        attempts,
        error,
    )


async def observe_e2e_seconds(processor: ModerationProcessor, task_id: int) -> None:
    """Пишет в гистограмму время задачи от создания до сохранения результата."""
    try:
        seconds = await processor.e2e_seconds(task_id)
    except Exception as exc:
        logger.warning("Не удалось измерить время задачи {}: {}", task_id, exc)
        return
    if seconds is not None:
        MODERATION_TASK_E2E_SECONDS.observe(max(0.0, seconds))


def trace_id_from_headers(headers: Iterable[tuple[str, bytes | str]] | None) -> str | None:
    """Достаёт trace_id из заголовков Kafka."""
    for name, value in headers or ():
        if name == "trace_id":
            return value.decode() if isinstance(value, bytes) else value
    return None


async def handle_message(
    processor: ModerationProcessor,
    publisher: EventPublisher,
    raw: bytes,
    *,
    key: bytes | None,
    topic: str,
    partition: int,
    offset: int,
    headers: Iterable[tuple[str, bytes | str]] | None = None,
    trace_id: str | None = None,
) -> None:
    """Обрабатывает сообщение в контексте trace_id из заголовков Kafka."""
    resolved = trace_id or trace_id_from_headers(headers)
    token = set_trace_id(resolved)
    try:
        await _handle_message(
            processor,
            publisher,
            raw,
            key=key,
            topic=topic,
            partition=partition,
            offset=offset,
        )
    finally:
        reset_trace_id(token)


async def _handle_message(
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
    в DLQ и перевод задачи в failed, если обработка не удалась. Исход пишется в
    moderation_messages_total, успешное сохранение дополнительно измеряет
    moderation_task_e2e_seconds.
    """
    coordinates = f"{topic}:{partition}:{offset}"
    try:
        event = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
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
        MODERATION_MESSAGES_TOTAL.labels(status="failed").inc()
        return

    if not isinstance(event, dict):
        await send_to_dlq(
            publisher,
            event,
            PermanentModerationError("Событие должно быть JSON-объектом"),
            0,
            key=key,
            topic=topic,
            partition=partition,
            offset=offset,
        )
        MODERATION_MESSAGES_TOTAL.labels(status="failed").inc()
        return

    attempts = 0

    async def operation() -> bool:
        nonlocal attempts
        attempts += 1
        return await processor.process(event)

    try:
        saved = await handle_with_retry(operation)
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
        event_id, task_id = _event_refs(event)
        if event_id is not None:
            await processor.mark_failed(task_id, str(exc), event_id=event_id)
        elif task_id is not None:
            await processor.mark_failed(task_id, str(exc))
        MODERATION_MESSAGES_TOTAL.labels(status="failed").inc()
    else:
        if saved:
            MODERATION_MESSAGES_TOTAL.labels(status="completed").inc()
            _, task_id = _event_refs(event)
            if task_id is not None:
                await observe_e2e_seconds(processor, task_id)
        else:
            MODERATION_MESSAGES_TOTAL.labels(status="duplicate").inc()
        logger.info("Сообщение {} обработано за {} попыток", coordinates, attempts)


def _event_refs(event: dict[str, Any]) -> tuple[str | None, int | None]:
    """Достаёт event_id и task_id, не доверяя типам полей."""
    raw_event_id = event.get("event_id")
    event_id = str(raw_event_id) if raw_event_id is not None else None
    raw_task_id = event.get("task_id")
    task_id: int | None = None
    if raw_task_id is not None:
        try:
            task_id = int(raw_task_id)
        except (TypeError, ValueError):
            task_id = None
    return event_id, task_id


async def consume_messages(
    consumer: AIOKafkaConsumer,
    processor: ModerationProcessor,
    publisher: EventPublisher,
    stop_event: asyncio.Event,
) -> None:
    """Обрабатывает сообщения и коммитит offset каждого обработанного.

    При неожиданной ошибке цикл завершается без коммита текущего offset,
    поэтому сообщение остаётся необработанным и будет доставлено заново.
    """
    while not stop_event.is_set():
        batches = await consumer.getmany(timeout_ms=FETCH_TIMEOUT_MS, max_records=1)
        for batch in batches.values():
            for message in batch:
                try:
                    await handle_message(
                        processor,
                        publisher,
                        message.value or b"",
                        key=message.key,
                        topic=message.topic,
                        partition=message.partition,
                        offset=message.offset,
                        headers=message.headers,
                    )
                except Exception:
                    logger.exception(
                        "Неожиданная ошибка на {}:{}:{}",
                        message.topic,
                        message.partition,
                        message.offset,
                    )
                    return
                await consumer.commit(
                    {TopicPartition(message.topic, message.partition): message.offset + 1}
                )


async def run_forever(stop_event: asyncio.Event | None = None) -> None:
    """Читает топик запросов и коммитит offset только после обработки."""
    port = worker_metrics_port()
    try:
        start_http_server(port)
    except OSError as exc:
        logger.warning("Порт метрик {} занят, сервер метрик не запущен: {}", port, exc)

    stop = stop_event or asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
            installed.append(sig)
        except (NotImplementedError, RuntimeError):
            pass

    pool: asyncpg.Pool | None = None
    consumer: AIOKafkaConsumer | None = None
    publisher: KafkaPublisher | None = None
    try:
        pool = await create_pool()
        repository = PostgresModerationRepository(pool)
        processor = ModerationProcessor(
            SimplePredictionService(PostgresItemRepository(pool), bulkhead=False),
            repository,
        )
        consumer = create_consumer()
        publisher = create_publisher()
        await consumer.start()
        await publisher.start()
        await consume_messages(consumer, processor, publisher, stop)
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)
        if publisher is not None:
            try:
                await publisher.stop()
            except Exception as exc:
                logger.warning("Воркер: ошибка остановки публикатора: {}", exc)
        if consumer is not None:
            try:
                await consumer.stop()
            except Exception as exc:
                logger.warning("Воркер: ошибка остановки потребителя: {}", exc)
        if pool is not None:
            try:
                await pool.close()
            except Exception as exc:
                logger.warning("Воркер: ошибка закрытия пула: {}", exc)


def main() -> None:
    """Точка входа процесса воркера."""
    setup_logging()
    asyncio.run(run_forever())


if __name__ == "__main__":
    main()
