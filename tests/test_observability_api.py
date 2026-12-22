"""Тесты RED-метрик, health-ручек и деградации зависимостей."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from app.dependencies import get_item_repository, get_pool, get_redis
from app.main import app
from app.repositories.items import ItemForPrediction, NewItem
from tests.conftest import ItemFactory, UserFactory


def metric(name: str, labels: dict[str, str] | None = None) -> float:
    """Возвращает текущее значение метрики, ноль если ряда ещё нет."""
    value = REGISTRY.get_sample_value(name, labels)
    return 0.0 if value is None else float(value)


class BrokenRedis:
    """Клиент Redis, соединение с которым недоступно."""

    async def ping(self) -> bool:
        raise ConnectionError("redis down")

    async def get(self, key: str) -> Any:
        raise ConnectionError("redis down")

    async def set(self, key: str, value: str, ex: int | None = None) -> None:
        raise ConnectionError("redis down")

    async def delete(self, *keys: str) -> None:
        raise ConnectionError("redis down")


class BrokenItemRepository:
    """Репозиторий объявлений, обработчик которого падает с исключением."""

    async def create(self, item: NewItem) -> Any:
        raise RuntimeError("boom")

    async def get_for_prediction(self, item_id: int) -> ItemForPrediction | None:
        raise RuntimeError("boom")

    async def close(self, item_id: int) -> list[int] | None:
        raise RuntimeError("boom")


class ReadyConnection:
    """Соединение с базой, отвечающее на проверку готовности."""

    async def fetchval(self, query: str) -> int:
        return 1


class ReadyPool:
    """Пул, который выдаёт готовое соединение."""

    def acquire(self) -> Any:
        connection = ReadyConnection()

        class Context:
            async def __aenter__(self) -> ReadyConnection:
                return connection

            async def __aexit__(self, *args: object) -> None:
                return None

        return Context()


class BrokenPool:
    """Пул, ожидание свободного соединения которого истекло."""

    def acquire(self) -> Any:
        class Context:
            async def __aenter__(self) -> Any:
                raise TimeoutError("pool exhausted")

            async def __aexit__(self, *args: object) -> None:
                return None

        return Context()


class ReadyRedis:
    """Клиент Redis, отвечающий на ping."""

    async def ping(self) -> bool:
        return True


def test_middleware_uses_route_template(client: TestClient) -> None:
    """Разные идентификаторы попадают в один ряд с шаблоном пути."""
    labels = {"method": "GET", "path": "/moderation_result/{task_id}", "status": "404"}
    before = metric("http_requests_total", labels)

    client.get("/moderation_result/1")
    client.get("/moderation_result/2")

    assert metric("http_requests_total", labels) - before == 2


def test_middleware_marks_unmatched_path(client: TestClient) -> None:
    """Неизвестный путь пишется с path=unmatched."""
    labels = {"method": "GET", "path": "unmatched", "status": "404"}
    before = metric("http_requests_total", labels)

    client.get("/no-such-route-42")

    assert metric("http_requests_total", labels) - before == 1


def test_middleware_counts_exception_as_500_and_releases_in_flight(client: TestClient) -> None:
    """Исключение обработчика считается как 500, счётчик запросов в работе возвращается."""
    app.dependency_overrides[get_item_repository] = BrokenItemRepository
    labels = {"method": "GET", "path": "/simple_predict", "status": "500"}
    before = metric("http_requests_total", labels)
    in_flight_before = metric("http_in_flight_requests")

    response = client.get("/simple_predict", params={"item_id": 1})

    assert response.status_code == 500
    assert metric("http_requests_total", labels) - before == 1
    assert metric("http_in_flight_requests") == in_flight_before


def test_health_and_metrics_not_counted(client: TestClient) -> None:
    """Метрики и health-ручки не попадают в RED-метрики."""
    client.get("/metrics")
    client.get("/health/live")
    client.get("/health/ready")

    for path in ("/metrics", "/health/live", "/health/ready"):
        assert REGISTRY.get_sample_value(
            "http_requests_total", {"method": "GET", "path": path, "status": "200"}
        ) is None


async def test_model_timeout_returns_503(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Медленная модель даёт 503 и учитывается в метрике timeout."""
    monkeypatch.setenv("MODEL_TIMEOUT_S", "0.01")
    monkeypatch.setenv("MODEL_DELAY_MIN_S", "0.2")
    monkeypatch.setenv("MODEL_DELAY_MAX_S", "0.2")
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    labels = {"result": "timeout"}
    before = metric("model_predictions_total", labels)

    response = client.get("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert metric("model_predictions_total", labels) - before == 1


async def test_model_failure_returns_503(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Доля отказов модели 1 даёт 503 и метрику error."""
    monkeypatch.setenv("MODEL_FAILURE_RATE", "1")
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    labels = {"result": "error"}
    before = metric("model_predictions_total", labels)

    response = client.get("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 503
    assert metric("model_predictions_total", labels) - before == 1


async def test_redis_failure_keeps_simple_predict_200(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Ошибка Redis не роняет запрос: ответ 200, метрика cache error растёт."""
    app.dependency_overrides[get_redis] = BrokenRedis
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id, images_qty=3)
    labels = {"result": "error"}
    before = metric("cache_requests_total", labels)

    response = client.get("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 200
    assert response.json() is False
    assert metric("cache_requests_total", labels) - before >= 1


def test_live_always_200(client: TestClient) -> None:
    """Проверка живости отвечает 200 без обращения к зависимостям."""
    app.dependency_overrides[get_pool] = BrokenPool
    app.dependency_overrides[get_redis] = BrokenRedis

    response = client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.parametrize(
    ("pool_factory", "redis_factory", "expected_status", "expected_status_code"),
    [
        (ReadyPool, ReadyRedis, "ok", 200),
        (BrokenPool, ReadyRedis, "unavailable", 503),
        (ReadyPool, BrokenRedis, "degraded", 200),
    ],
)
def test_ready_reports_dependencies(
    client: TestClient,
    pool_factory: type,
    redis_factory: type,
    expected_status: str,
    expected_status_code: int,
) -> None:
    """Готовность зависит от PostgreSQL, а недоступный Redis только деградирует сервис."""
    app.dependency_overrides[get_pool] = pool_factory
    app.dependency_overrides[get_redis] = redis_factory

    response = client.get("/health/ready")

    assert response.status_code == expected_status_code
    assert response.json()["status"] == expected_status
    assert "postgres" in response.json()
    assert "redis" in response.json()


# Модуль проверяет приложение с живыми PostgreSQL и Redis.
pytestmark = pytest.mark.integration
