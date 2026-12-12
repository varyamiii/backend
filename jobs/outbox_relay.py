"""Relay: переносит неотправленные события outbox в Kafka.

Запуск: python -m jobs.outbox_relay
"""

from __future__ import annotations

import asyncio

import asyncpg
from loguru import logger

from app.core.logging import setup_logging
from app.db import create_pool
from app.repositories.moderation import EventPublisher, PostgresModerationRepository
from jobs.kafka import create_publisher

RELAY_DELAY_SECONDS = 0.5


async def relay_once(
    pool: asyncpg.Pool,
    publisher: EventPublisher,
    limit: int = 100,
) -> int:
    """Публикует одну пачку неотправленных событий и возвращает их число."""
    repository = PostgresModerationRepository(pool)
    return await repository.publish_unpublished(publisher, limit)


async def run_forever(delay: float = RELAY_DELAY_SECONDS) -> None:
    """Крутит публикацию в цикле, переживая недоступность Kafka."""
    pool = await create_pool()
    publisher = create_publisher()
    await publisher.start()
    try:
        while True:
            try:
                await relay_once(pool, publisher)
            except Exception as exc:
                logger.warning("Relay: пачка не отправлена, повтор через {} с: {}", delay, exc)
            await asyncio.sleep(delay)
    finally:
        await publisher.stop()
        await pool.close()


def main() -> None:
    """Точка входа процесса relay."""
    setup_logging()
    asyncio.run(run_forever())


if __name__ == "__main__":
    main()
