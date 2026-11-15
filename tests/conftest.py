"""Общие фикстуры тестов."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.main import app

VALID_PAYLOAD: dict[str, Any] = {
    "seller_id": 42,
    "is_verified_seller": False,
    "item_id": 1001,
    "name": "Велосипед Merida Crossway",
    "description": "Горный велосипед, состояние 7 из 10, тормоза дисковые.",
    "category": 7,
    "images_qty": 3,
}


@pytest.fixture
def client() -> TestClient:
    """Клиент HTTP-приложения.

    Флаг raise_server_exceptions отключён, чтобы тесты получали ответ 500
    от обработчика ошибок, а не исключение из ASGI-приложения.
    """
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def payload() -> dict[str, Any]:
    """Корректный набор полей объявления."""
    return dict(VALID_PAYLOAD)


@pytest.fixture(autouse=True)
def reset_dependency_overrides() -> Iterator[None]:
    """Сбрасывает подмены зависимостей после каждого теста."""
    yield
    app.dependency_overrides.clear()
