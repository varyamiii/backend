"""Предсказание по идентификатору объявления."""

from __future__ import annotations

from app.exceptions import ItemNotFoundError
from app.repositories.items import ItemRepository
from app.repositories.predictions import PredictionCache
from app.services.prediction import evaluate_model


class SimplePredictionService:
    """Предсказывает нарушения, беря данные объявления и продавца из базы.

    Порядок шагов: проверка кэша Redis, при промахе запрос в базу, вызов
    модели с таймаутом и применение правила, запись результата в кэш. С кэшем
    повторный запрос по тому же объявлению не доходит до базы и модели.
    """

    def __init__(
        self,
        items: ItemRepository,
        cache: PredictionCache | None = None,
        bulkhead: bool = True,
    ) -> None:
        self._items = items
        self._cache = cache
        self._bulkhead = bulkhead

    async def predict(self, item_id: int) -> bool:
        """Возвращает True, если в объявлении ожидаются нарушения."""
        if self._cache is not None:
            cached = await self._cache.get_item_prediction(item_id)
            if cached is not None:
                return cached

        item = await self._items.get_for_prediction(item_id)
        if item is None:
            raise ItemNotFoundError(f"Объявление {item_id} не найдено")

        result = await evaluate_model(
            item.seller_is_verified, item.images_qty, bulkhead=self._bulkhead
        )

        if self._cache is not None:
            await self._cache.set_item_prediction(item_id, result)
        return result
