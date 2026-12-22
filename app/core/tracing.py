"""Сквозной trace_id запросов."""

from __future__ import annotations

import uuid
from contextvars import ContextVar, Token

from starlette.middleware.base import RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

TRACE_HEADER = "X-Request-ID"

_trace_id: ContextVar[str | None] = ContextVar("trace_id", default=None)


def current_trace_id() -> str | None:
    """Возвращает trace_id текущего контекста или None."""
    return _trace_id.get()


def set_trace_id(trace_id: str | None) -> Token[str | None]:
    """Кладёт trace_id в контекст и возвращает токен для сброса."""
    return _trace_id.set(trace_id or None)


def reset_trace_id(token: Token[str | None]) -> None:
    """Возвращает контекст к состоянию до установки trace_id."""
    _trace_id.reset(token)


async def trace_middleware(
    request: Request,
    call_next: RequestResponseEndpoint,
) -> Response:
    """Берёт X-Request-ID из запроса или генерирует новый и возвращает его в ответе."""
    incoming = request.headers.get(TRACE_HEADER, "").strip()
    trace_id = incoming or str(uuid.uuid4())
    token = set_trace_id(trace_id)
    try:
        response = await call_next(request)
    finally:
        reset_trace_id(token)
    response.headers[TRACE_HEADER] = trace_id
    return response
