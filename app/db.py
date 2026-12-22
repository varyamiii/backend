"""Подключение к PostgreSQL."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from app.exceptions import ServiceUnavailableError
from app.settings import (
    database_url,
    db_pool_max_size,
    db_pool_min_size,
    db_pool_timeout_seconds,
)


async def create_pool() -> asyncpg.Pool:
    """Создаёт пул соединений, ожидание свободного соединения ограничено таймаутом."""
    return await asyncpg.create_pool(
        dsn=database_url(),
        min_size=db_pool_min_size(),
        max_size=db_pool_max_size(),
        timeout=db_pool_timeout_seconds(),
    )


@asynccontextmanager
async def acquired_connection(pool: asyncpg.Pool) -> AsyncIterator[asyncpg.Connection]:
    """Выдаёт соединение из пула, ожидание свободного ограничено db_pool_timeout_seconds."""
    timeout = db_pool_timeout_seconds()
    try:
        async with pool.acquire(timeout=timeout) as connection:
            yield connection
    except TimeoutError as exc:
        raise ServiceUnavailableError() from exc
