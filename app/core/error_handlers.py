"""Преобразование ошибок в HTTP-ответы."""

from __future__ import annotations

from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from loguru import logger

from app.exceptions import DomainError, ModelOverloadedError

INTERNAL_ERROR_DETAIL = "Внутренняя ошибка сервиса"


async def domain_error_handler(request: Request, exc: DomainError) -> JSONResponse:
    """Отвечает ошибкой предметной области.

    Клиенту отдаётся текст ошибки, если она связана с входными данными. Для
    ошибок с кодом 500 наружу выходит общий текст, причина остаётся в логах.
    """
    logger.error("Ошибка предметной области на {} {}: {}", request.method, request.url.path, exc)

    detail = INTERNAL_ERROR_DETAIL if exc.status_code == 500 else str(exc) or exc.detail
    headers = (
        {"Retry-After": exc.retry_after}
        if isinstance(exc, ModelOverloadedError)
        else None
    )
    return JSONResponse(status_code=exc.status_code, content={"detail": detail}, headers=headers)


async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    """Отвечает кодом 400 на запрос, который не прошёл валидацию схемы."""
    errors = [
        {"loc": list(error["loc"]), "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    logger.info(
        "Ошибка валидации на {} {}: {}",
        request.method,
        request.url.path,
        errors,
    )
    return JSONResponse(
        status_code=400,
        content={"detail": "Параметры запроса не прошли валидацию", "errors": errors},
    )


async def unexpected_error_handler(request: Request, exc: Exception) -> JSONResponse:
    """Отвечает кодом 500 на необработанную ошибку."""
    logger.opt(exception=exc).error(
        "Необработанная ошибка на {} {}", request.method, request.url.path
    )
    return JSONResponse(status_code=500, content={"detail": INTERNAL_ERROR_DETAIL})
