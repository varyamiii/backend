"""Подключение к PostgreSQL."""

from __future__ import annotations

import os

import asyncpg

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


def database_url() -> str:
    """Возвращает строку подключения из окружения или значение по умолчанию."""
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


async def create_pool() -> asyncpg.Pool:
    """Создаёт пул соединений с базой данных."""
    return await asyncpg.create_pool(dsn=database_url(), min_size=1, max_size=10)
