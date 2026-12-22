"""Тесты ручки /simple_predict."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.dependencies import get_item_repository
from app.exceptions import DataAccessError, ServiceUnavailableError
from app.main import app
from app.repositories.items import ItemForPrediction, NewItem
from tests.conftest import ItemFactory, UserFactory


@pytest.mark.parametrize(
    ("is_verified", "images_qty", "expected"),
    [
        (False, 0, True),
        (False, 1, False),
        (False, 5, False),
        (True, 0, False),
        (True, 3, False),
    ],
)
async def test_prediction_follows_naive_rule(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    is_verified: bool,
    images_qty: int,
    expected: bool,
) -> None:
    """Подтверждённый продавец не нарушает, неподтверждённый нарушает без изображений."""
    seller = await user_factory(is_verified=is_verified)
    item = await item_factory(seller_id=seller.id, images_qty=images_qty)

    response = client.get("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 200
    assert response.json() is expected


async def test_missing_item_returns_400(client: TestClient) -> None:
    """Отсутствие объявления по идентификатору даёт 400."""
    response = client.get("/simple_predict", params={"item_id": 999})

    assert response.status_code == 400
    assert "не найдено" in response.json()["detail"]


@pytest.mark.parametrize(
    "params",
    [{}, {"item_id": 0}, {"item_id": -5}, {"item_id": "abc"}],
)
def test_invalid_item_id_returns_400(client: TestClient, params: dict[str, Any]) -> None:
    """Отсутствующий, нецелый или неположительный идентификатор не проходит валидацию."""
    response = client.get("/simple_predict", params=params)

    assert response.status_code == 400


class BrokenItemRepository:
    """Репозиторий, который имитирует недоступность базы."""

    async def create(self, item: NewItem) -> Any:
        raise DataAccessError()

    async def get_for_prediction(self, item_id: int) -> ItemForPrediction | None:
        raise DataAccessError()

    async def close(self, item_id: int) -> list[int] | None:
        raise DataAccessError()


class UnavailableItemRepository(BrokenItemRepository):
    """Репозиторий, у которого ожидание свободного соединения из пула истекло."""

    async def get_for_prediction(self, item_id: int) -> ItemForPrediction | None:
        raise ServiceUnavailableError()


async def test_database_failure_returns_500(client: TestClient) -> None:
    """Сбой базы даёт 500 с общим текстом."""
    app.dependency_overrides[get_item_repository] = lambda: BrokenItemRepository()

    response = client.get("/simple_predict", params={"item_id": 1})

    assert response.status_code == 500
    assert response.json() == {"detail": "Внутренняя ошибка сервиса"}


async def test_pool_timeout_returns_503_with_detail(client: TestClient) -> None:
    """Таймаут пула PostgreSQL даёт 503 с текстом недоступности сервиса."""
    app.dependency_overrides[get_item_repository] = lambda: UnavailableItemRepository()

    response = client.get("/simple_predict", params={"item_id": 1})

    assert response.status_code == 503
    assert response.json() == {"detail": "Сервис временно недоступен"}


def test_openapi_declares_boolean_response(client: TestClient) -> None:
    """Схема OpenAPI описывает ответ как булево значение."""
    schema = client.get("/openapi.json").json()

    response_schema = schema["paths"]["/simple_predict"]["get"]["responses"]["200"]
    content = response_schema["content"]["application/json"]["schema"]
    assert content["type"] == "boolean"


# Тесты работают с PostgreSQL и Redis.
pytestmark = pytest.mark.integration
