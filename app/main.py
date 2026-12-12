"""Точка входа сервиса предсказания нарушений."""

from __future__ import annotations

import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import Response
from loguru import logger
from starlette.middleware.base import RequestResponseEndpoint

from app.core.error_handlers import (
    domain_error_handler,
    unexpected_error_handler,
    validation_error_handler,
)
from app.core.logging import setup_logging
from app.core.redis import create_redis
from app.db import create_pool
from app.exceptions import DomainError
from app.routers.close import router as close_router
from app.routers.moderation import router as moderation_router
from app.routers.predict import router as predict_router
from app.routers.simple_predict import router as simple_predict_router

setup_logging()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Открывает пул соединений с базой при старте и закрывает при остановке."""
    app.state.pool = await create_pool()
    app.state.redis = create_redis()
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await app.state.pool.close()


app = FastAPI(
    title="Сервис модерации объявлений",
    version="0.4.0",
    description="Предсказание наличия нарушений в объявлении по его данным.",
    lifespan=lifespan,
)

app.include_router(predict_router)
app.include_router(simple_predict_router)
app.include_router(moderation_router)
app.include_router(close_router)

app.add_exception_handler(DomainError, domain_error_handler)
app.add_exception_handler(RequestValidationError, validation_error_handler)
app.add_exception_handler(Exception, unexpected_error_handler)


@app.middleware("http")
async def log_requests(request: Request, call_next: RequestResponseEndpoint) -> Response:
    """Пишет в лог метод, путь, код ответа и время обработки запроса."""
    started_at = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception:
        logger.opt(exception=True).error("Ошибка обработки {} {}", request.method, request.url.path)
        raise

    duration_ms = (time.perf_counter() - started_at) * 1000
    logger.info(
        "{} {} -> {} за {:.1f} мс",
        request.method,
        request.url.path,
        response.status_code,
        duration_ms,
    )
    return response


@app.get("/", tags=["service"])
async def root() -> dict[str, str]:
    """Отвечает на проверку живости сервиса."""
    return {"message": "Hello World"}
