"""Тесты HTTP-слоя: контракт /predict, коды ответов, обработка ошибок."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.dependencies import get_prediction_service
from app.exceptions import DataAccessError
from app.repositories.sellers import SellerRepository
from app.services.prediction import PredictionService


class BrokenSellerRepository:
    """Репозиторий, который всегда отказывает в доступе к данным."""

    async def is_verified(self, seller_id: int) -> bool:
        raise DataAccessError("база данных недоступна")


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"is_verified_seller": True, "images_qty": 0}, False),
        ({"is_verified_seller": True, "images_qty": 5}, False),
        ({"is_verified_seller": False, "images_qty": 1}, False),
        ({"is_verified_seller": False, "images_qty": 9}, False),
        ({"is_verified_seller": False, "images_qty": 0}, True),
    ],
)
def test_predict_returns_violation_flag(
    client: TestClient,
    payload: dict[str, Any],
    overrides: dict[str, Any],
    expected: bool,
) -> None:
    """Ответ содержит только булево значение: True означает нарушения."""
    response = client.post("/predict", json={**payload, **overrides})

    assert response.status_code == 200
    assert response.json() is expected


def test_predict_response_is_bare_boolean(client: TestClient, payload: dict[str, Any]) -> None:
    """Тело ответа не содержит обёрток и дополнительных полей."""
    response = client.post("/predict", json=payload)

    assert response.json() in (True, False)


@pytest.mark.parametrize(
    "broken_payload",
    [
        {"seller_id": 0},
        {"seller_id": -1},
        {"seller_id": "не число"},
        {"item_id": 0},
        {"category": 0},
        {"images_qty": -1},
        {"images_qty": "много"},
        {"is_verified_seller": "возможно"},
        {"name": ""},
        {"description": ""},
        {"name": "x" * 201},
    ],
)
def test_predict_rejects_invalid_values(
    client: TestClient,
    payload: dict[str, Any],
    broken_payload: dict[str, Any],
) -> None:
    """Некорректные значения полей дают код 400."""
    response = client.post("/predict", json={**payload, **broken_payload})

    assert response.status_code == 400
    body = response.json()
    assert body["detail"] == "Параметры запроса не прошли валидацию"
    assert body["errors"]


@pytest.mark.parametrize(
    "missing_field",
    [
        "seller_id",
        "is_verified_seller",
        "item_id",
        "name",
        "description",
        "category",
        "images_qty",
    ],
)
def test_predict_requires_every_field(
    client: TestClient,
    payload: dict[str, Any],
    missing_field: str,
) -> None:
    """Отсутствие обязательного поля даёт код 400."""
    del payload[missing_field]

    response = client.post("/predict", json=payload)

    assert response.status_code == 400
    assert response.json()["errors"]


def test_predict_rejects_unknown_field(client: TestClient, payload: dict[str, Any]) -> None:
    """Лишнее поле даёт код 400, опечатка в имени аргумента не проходит молча."""
    response = client.post("/predict", json={**payload, "unexpected": 1})

    assert response.status_code == 400


def test_predict_rejects_blank_text(client: TestClient, payload: dict[str, Any]) -> None:
    """Название из одних пробелов отклоняется на уровне предметной области."""
    response = client.post("/predict", json={**payload, "name": "   "})

    assert response.status_code == 400
    assert response.json() == {"detail": "Название и описание объявления должны содержать символы"}


def test_predict_returns_500_when_business_layer_fails(
    client: TestClient,
    payload: dict[str, Any],
) -> None:
    """Сбой на уровне бизнес-логики даёт код 500 без деталей реализации."""
    repository: SellerRepository = BrokenSellerRepository()
    app_overrides = client.app
    app_overrides.dependency_overrides[get_prediction_service] = lambda: PredictionService(
        repository
    )

    response = client.post("/predict", json=payload)

    assert response.status_code == 500
    assert response.json() == {"detail": "Внутренняя ошибка сервиса"}


def test_root_returns_hello_world(client: TestClient) -> None:
    """Корень сервиса отвечает на проверку живости."""
    response = client.get("/")

    assert response.status_code == 200
    assert response.json() == {"message": "Hello World"}


def test_predict_is_documented(client: TestClient) -> None:
    """Метод и ответ обработчика описаны в схеме OpenAPI."""
    schema = client.get("/openapi.json").json()

    operation = schema["paths"]["/predict"]["post"]
    assert (
        operation["responses"]["200"]["content"]["application/json"]["schema"]["type"] == "boolean"
    )
    assert set(operation["responses"]) >= {"200", "400", "500"}


# Тесты работают с PostgreSQL и Redis.
pytestmark = pytest.mark.integration
