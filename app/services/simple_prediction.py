"""Предсказание по идентификатору объявления."""

from __future__ import annotations

from app.exceptions import ItemNotFoundError
from app.repositories.items import ItemRepository
from app.services.prediction import is_violation


class SimplePredictionService:
    """Предсказывает нарушения, беря данные объявления и продавца из базы."""

    def __init__(self, items: ItemRepository) -> None:
        self._items = items

    async def predict(self, item_id: int) -> bool:
        """Возвращает True, если в объявлении ожидаются нарушения.

        Порядок шагов: один запрос за объявлением вместе с признаками продавца,
        проверка наличия записи, применение правила.
        """
        item = await self._items.get_for_prediction(item_id)
        if item is None:
            raise ItemNotFoundError(f"Объявление {item_id} не найдено")

        return is_violation(item.seller_is_verified, item.images_qty)
