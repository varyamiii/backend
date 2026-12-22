"""Подключение к Redis."""

from __future__ import annotations

import os

from redis.asyncio import Redis

DEFAULT_REDIS_URL = "redis://localhost:6379/0"
# Короткие таймауты: кэш это ускорение, при недоступном Redis запрос идёт в базу.
REDIS_TIMEOUT_SECONDS = 0.2


def redis_url() -> str:
    """Возвращает строку подключения из окружения или значение по умолчанию."""
    return os.getenv("REDIS_URL", DEFAULT_REDIS_URL)


def create_redis() -> Redis:
    """Создаёт асинхронный клиент Redis с текстовыми ответами и таймаутами."""
    return Redis.from_url(
        redis_url(),
        decode_responses=True,
        socket_connect_timeout=REDIS_TIMEOUT_SECONDS,
        socket_timeout=REDIS_TIMEOUT_SECONDS,
    )
