"""Подключение к PostgreSQL."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from app.exceptions import ServiceUnavailableError

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
DEFAULT_POOL_TIMEOUT_S = 1.0


def database_url() -> str:
    """Возвращает строку подключения из окружения или значение по умолчанию."""
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


def pool_timeout_seconds() -> float:
    """Возвращает предел ожидания связи и свободного соединения из пула."""
    return float(os.getenv("DB_POOL_TIMEOUT_S", DEFAULT_POOL_TIMEOUT_S))


async def create_pool() -> asyncpg.Pool:
    """Создаёт пул соединений, ожидание свободного соединения ограничено таймаутом."""
    return await asyncpg.create_pool(
        dsn=database_url(),
        min_size=1,
        max_size=10,
        timeout=pool_timeout_seconds(),
    )


@asynccontextmanager
async def acquired_connection(pool: asyncpg.Pool) -> AsyncIterator[asyncpg.Connection]:
    """Выдаёт соединение из пула, ожидание свободного ограничено pool_timeout_seconds."""
    timeout = pool_timeout_seconds()
    try:
        async with pool.acquire(timeout=timeout) as connection:
            yield connection
    except TimeoutError as exc:
        raise ServiceUnavailableError() from exc
