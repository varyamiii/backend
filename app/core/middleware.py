"""Middleware RED-метрик HTTP-запросов."""

from __future__ import annotations

import time

from starlette.middleware.base import RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from app.core.metrics import (
    HTTP_IN_FLIGHT_REQUESTS,
    HTTP_REQUEST_DURATION_SECONDS,
    HTTP_REQUESTS_TOTAL,
)

# /metrics и health-ручки не входят в SLI, иначе искажают его долю ошибок и задержку.
EXCLUDED_PATHS = frozenset({"/metrics", "/health/live", "/health/ready"})
UNMATCHED_PATH = "unmatched"


async def metrics_middleware(request: Request, call_next: RequestResponseEndpoint) -> Response:
    """Пишет RED-метрики запроса с шаблоном пути вместо конкретного URL."""
    if request.url.path in EXCLUDED_PATHS:
        return await call_next(request)

    method = request.method
    HTTP_IN_FLIGHT_REQUESTS.inc()
    started_at = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        route = request.scope.get("route")
        path = getattr(route, "path", None) or UNMATCHED_PATH
        HTTP_REQUEST_DURATION_SECONDS.labels(method=method, path=path).observe(
            time.perf_counter() - started_at
        )
        HTTP_REQUESTS_TOTAL.labels(method=method, path=path, status=str(status_code)).inc()
        HTTP_IN_FLIGHT_REQUESTS.dec()
