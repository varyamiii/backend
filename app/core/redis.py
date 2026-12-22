"""Подключение к Redis."""

from __future__ import annotations

from redis.asyncio import Redis

from app.settings import (
    redis_connect_timeout_seconds,
    redis_socket_timeout_seconds,
    redis_url,
)


def create_redis() -> Redis:
    """Создаёт асинхронный клиент Redis с текстовыми ответами и таймаутами."""
    return Redis.from_url(
        redis_url(),
        decode_responses=True,
        socket_connect_timeout=redis_connect_timeout_seconds(),
        socket_timeout=redis_socket_timeout_seconds(),
    )
