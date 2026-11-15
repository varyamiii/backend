"""Тесты бизнес-логики: наивное правило предсказания и ошибки домена."""

from __future__ import annotations

from typing import Any

import pytest

from app.exceptions import DataAccessError, InvalidListingError
from app.repositories.sellers import InMemorySellerRepository, Seller
from app.schemas.predict import PredictRequest
from app.services.prediction import PredictionService

BASE_ITEM: dict[str, Any] = {
    "seller_id": 42,
    "is_verified_seller": False,
    "item_id": 1001,
    "name": "Велосипед Merida Crossway",
    "description": "Горный велосипед, состояние 7 из 10.",
    "category": 7,
    "images_qty": 3,
}


class BrokenSellerRepository:
    """Репозиторий, который отказывает в доступе к данным."""

    async def is_verified(self, seller_id: int) -> bool:
        raise DataAccessError("база данных недоступна")


def build_item(**overrides: Any) -> PredictRequest:
    """Собирает запрос объявления с заданными отклонениями."""
    return PredictRequest(**{**BASE_ITEM, **overrides})


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"is_verified_seller": True, "images_qty": 0}, False),
        ({"is_verified_seller": True, "images_qty": 4}, False),
        ({"is_verified_seller": False, "images_qty": 0}, True),
        ({"is_verified_seller": False, "images_qty": 1}, False),
        ({"is_verified_seller": False, "images_qty": 12}, False),
    ],
)
async def test_predict_applies_naive_rule(overrides: dict[str, Any], expected: bool) -> None:
    """Подтверждённый продавец нарушений не публикует, неподтверждённому нужны изображения."""
    service = PredictionService(InMemorySellerRepository())

    result = await service.predict(build_item(**overrides))

    assert result is expected


async def test_predict_uses_verified_sellers_from_repository() -> None:
    """Продавец, отмеченный в репозитории, считается подтверждённым."""
    service = PredictionService(
        InMemorySellerRepository(sellers=[Seller(seller_id=42, is_verified=True)])
    )

    result = await service.predict(build_item(is_verified_seller=False, images_qty=0))

    assert result is False


async def test_predict_ignores_unknown_seller() -> None:
    """Неизвестный продавец остаётся неподтверждённым."""
    service = PredictionService(
        InMemorySellerRepository(sellers=[Seller(seller_id=7, is_verified=True)])
    )

    result = await service.predict(build_item(seller_id=42, is_verified_seller=False, images_qty=0))

    assert result is True


@pytest.mark.parametrize("field", ["name", "description"])
async def test_predict_rejects_blank_text(field: str) -> None:
    """Пустое после обрезки пробелов поле отклоняется ошибкой домена."""
    service = PredictionService(InMemorySellerRepository())

    with pytest.raises(InvalidListingError):
        await service.predict(build_item(**{field: "   "}))


async def test_predict_propagates_data_access_error() -> None:
    """Сбой источника данных поднимается как ошибка предметной области с кодом 500."""
    service = PredictionService(BrokenSellerRepository())

    with pytest.raises(DataAccessError) as error:
        await service.predict(build_item())

    assert error.value.status_code == 500
