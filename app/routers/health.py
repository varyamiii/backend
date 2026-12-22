"""Проверки живости и готовности сервиса."""

from __future__ import annotations

import asyncio

import asyncpg
from fastapi import APIRouter, Depends, status
from fastapi.responses import JSONResponse

from app.dependencies import get_pool, get_redis
from app.repositories.predictions import RedisProtocol

router = APIRouter(prefix="/health", tags=["health"])
HEALTH_CHECK_TIMEOUT_S = 1.0


async def _postgres_ready(pool: asyncpg.Pool) -> bool:
    try:
        async with asyncio.timeout(HEALTH_CHECK_TIMEOUT_S), pool.acquire() as connection:
            return await connection.fetchval("SELECT 1") == 1
    except Exception:
        return False


async def _redis_ready(redis: RedisProtocol) -> bool:
    try:
        async with asyncio.timeout(HEALTH_CHECK_TIMEOUT_S):
            return bool(await redis.ping())
    except Exception:
        return False


@router.get("/live", summary="Процесс сервиса жив")
async def live() -> dict[str, str]:
    """Отвечает 200 без обращения к зависимостям."""
    return {"status": "ok"}


@router.get(
    "/ready",
    summary="Сервис готов принимать трафик",
    responses={status.HTTP_503_SERVICE_UNAVAILABLE: {"description": "База недоступна"}},
)
async def ready(
    pool: asyncpg.Pool = Depends(get_pool),
    redis: RedisProtocol = Depends(get_redis),
) -> JSONResponse:
    """Проверяет PostgreSQL и Redis.

    Без PostgreSQL сервис не может принимать запросы и отвечает 503. Без Redis
    сервис работает без кэша, поэтому отвечает 200 со статусом degraded.
    """
    postgres_ok = await _postgres_ready(pool)
    redis_ok = await _redis_ready(redis)
    if not postgres_ok:
        service_status = "unavailable"
    elif not redis_ok:
        service_status = "degraded"
    else:
        service_status = "ok"
    body = {
        "status": service_status,
        "postgres": "ok" if postgres_ok else "unavailable",
        "redis": "ok" if redis_ok else "unavailable",
    }
    http_status = status.HTTP_200_OK if postgres_ok else status.HTTP_503_SERVICE_UNAVAILABLE
    return JSONResponse(status_code=http_status, content=body)
