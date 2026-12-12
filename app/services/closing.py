"""Закрытие объявления."""

from __future__ import annotations

from app.exceptions import NotFoundError
from app.repositories.items import ItemRepository
from app.repositories.predictions import PredictionCache


class ClosingService:
    """Закрывает объявление и сбрасывает связанные результаты предсказаний.

    Порядок шагов: отметка is_closed и удаление задач модерации в одной
    транзакции репозитория, затем удаление ключей кэша по объявлению и по
    каждой удалённой задаче. Кэш сбрасывается сразу, не дожидаясь TTL.
    """

    def __init__(self, items: ItemRepository, cache: PredictionCache) -> None:
        self._items = items
        self._cache = cache

    async def close(self, item_id: int) -> None:
        """Закрывает объявление или поднимает ошибку 404."""
        task_ids = await self._items.close(item_id)
        if task_ids is None:
            raise NotFoundError(f"Объявление {item_id} не найдено")
        await self._cache.delete_item_prediction(item_id)
        for task_id in task_ids:
            await self._cache.delete_task_result(task_id)
