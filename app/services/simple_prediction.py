"""Предсказание по идентификатору объявления."""

from __future__ import annotations

from app.exceptions import ItemNotFoundError
from app.repositories.items import ItemRepository
from app.repositories.predictions import PredictionCache
from app.services.prediction import imitate_model_delay, is_violation


class SimplePredictionService:
    """Предсказывает нарушения, беря данные объявления и продавца из базы.

    Порядок шагов: проверка кэша Redis, при промахе запрос в базу, имитация
    времени модели, применение правила и запись результата в кэш. С кэшем
    повторный запрос по тому же объявлению не доходит до базы.
    """

    def __init__(self, items: ItemRepository, cache: PredictionCache | None = None) -> None:
        self._items = items
        self._cache = cache

    async def predict(self, item_id: int) -> bool:
        """Возвращает True, если в объявлении ожидаются нарушения."""
        if self._cache is not None:
            cached = await self._cache.get_item_prediction(item_id)
            if cached is not None:
                return cached

        item = await self._items.get_for_prediction(item_id)
        if item is None:
            raise ItemNotFoundError(f"Объявление {item_id} не найдено")

        await imitate_model_delay()
        result = is_violation(item.seller_is_verified, item.images_qty)

        if self._cache is not None:
            await self._cache.set_item_prediction(item_id, result)
        return result
