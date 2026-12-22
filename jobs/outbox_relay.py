"""Relay: переносит неотправленные события outbox в Kafka.

Запуск: python -m jobs.outbox_relay
"""

from __future__ import annotations

import asyncio
import signal

import asyncpg
from loguru import logger
from prometheus_client import start_http_server

from app.core.logging import setup_logging
from app.core.worker_metrics import (
    OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS,
    OUTBOX_UNPUBLISHED,
)
from app.db import create_pool
from app.repositories.moderation import EventPublisher, PostgresModerationRepository
from app.settings import relay_metrics_port
from jobs.kafka import KafkaPublisher, create_publisher

RELAY_DELAY_SECONDS = 0.5


async def relay_once(
    pool: asyncpg.Pool,
    publisher: EventPublisher,
    limit: int = 100,
) -> int:
    """Публикует одну пачку неотправленных событий и обновляет метрики outbox.

    Метрики обновляются в finally, чтобы размер и возраст очереди были видны
    и после неудачной публикации. Ошибка метрик не подменяет исходную ошибку.
    """
    repository = PostgresModerationRepository(pool)
    try:
        return await repository.publish_unpublished(publisher, limit)
    finally:
        try:
            unpublished, oldest_age = await repository.outbox_stats()
            OUTBOX_UNPUBLISHED.set(unpublished)
            OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS.set(oldest_age)
        except Exception as exc:
            logger.warning("Relay: не удалось обновить метрики outbox: {}", exc)


async def run_forever(
    delay: float = RELAY_DELAY_SECONDS,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Крутит публикацию в цикле, переживая недоступность Kafka."""
    port = relay_metrics_port()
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
    publisher: KafkaPublisher | None = None
    try:
        pool = await create_pool()
        while not stop.is_set():
            if publisher is None:
                try:
                    candidate = create_publisher()
                except Exception as exc:
                    logger.warning(
                        "Relay: не удалось создать публикатор, повтор через {} с: {}",
                        delay,
                        exc,
                    )
                    if stop.is_set():
                        break
                    await asyncio.sleep(delay)
                    continue
                try:
                    await candidate.start()
                except Exception as exc:
                    logger.warning(
                        "Relay: не удалось запустить публикатор, повтор через {} с: {}",
                        delay,
                        exc,
                    )
                    try:
                        await candidate.stop()
                    except Exception as stop_exc:
                        logger.warning("Relay: ошибка остановки публикатора: {}", stop_exc)
                    if stop.is_set():
                        break
                    await asyncio.sleep(delay)
                    continue
                publisher = candidate
            try:
                await relay_once(pool, publisher)
            except Exception as exc:
                logger.warning("Relay: пачка не отправлена, повтор через {} с: {}", delay, exc)
            if stop.is_set():
                break
            await asyncio.sleep(delay)
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)
        if publisher is not None:
            try:
                await publisher.stop()
            except Exception as exc:
                logger.warning("Relay: ошибка остановки публикатора: {}", exc)
        if pool is not None:
            try:
                await pool.close()
            except Exception as exc:
                logger.warning("Relay: ошибка закрытия пула: {}", exc)


def main() -> None:
    """Точка входа процесса relay."""
    setup_logging()
    asyncio.run(run_forever())


if __name__ == "__main__":
    main()
