"""Кэш результатов предсказаний в Redis."""

from __future__ import annotations

import json
from typing import Any, Protocol

ITEM_KEY = "prediction:item:{item_id}"
TASK_KEY = "prediction:task:{task_id}"

# TTL 300 секунд: карточку объявления правят редко, за это время изменение
# доезжает до кэша обычным запросом, а устаревшее значение не живёт долго.
# Закрытие объявления сбрасывает кэш сразу, не дожидаясь TTL.
PREDICTION_TTL_SECONDS = 300


class RedisProtocol(Protocol):
    """Минимальный набор команд Redis, который нужен кэшу."""

    async def get(self, key: str) -> Any:
        """Возвращает значение ключа или None."""
        ...

    async def set(self, key: str, value: str, ex: int | None = None) -> Any:
        """Записывает значение с временем жизни в секундах."""
        ...

    async def delete(self, *keys: str) -> Any:
        """Удаляет ключи."""
        ...


class PredictionCache:
    """Хранилище результатов предсказаний в Redis.

    Результат по объявлению хранится как флаг 1 или 0, результат задачи
    модерации как JSON. Кэш опционально подключается к сервисам, поэтому
    логика предсказания не зависит от Redis.
    """

    def __init__(self, redis: RedisProtocol, ttl: int = PREDICTION_TTL_SECONDS) -> None:
        self._redis = redis
        self._ttl = ttl

    async def get_item_prediction(self, item_id: int) -> bool | None:
        """Возвращает закэшированный результат по объявлению или None."""
        value = await self._redis.get(ITEM_KEY.format(item_id=item_id))
        if value is None:
            return None
        return value == "1"

    async def set_item_prediction(self, item_id: int, is_violation: bool) -> None:
        """Записывает результат по объявлению с временем жизни."""
        await self._redis.set(
            ITEM_KEY.format(item_id=item_id),
            "1" if is_violation else "0",
            ex=self._ttl,
        )

    async def delete_item_prediction(self, item_id: int) -> None:
        """Удаляет результат по объявлению."""
        await self._redis.delete(ITEM_KEY.format(item_id=item_id))

    async def get_task_result(self, task_id: int) -> dict[str, Any] | None:
        """Возвращает закэшированный результат задачи модерации или None."""
        value = await self._redis.get(TASK_KEY.format(task_id=task_id))
        if value is None:
            return None
        return json.loads(value)

    async def set_task_result(self, task_id: int, payload: dict[str, Any]) -> None:
        """Записывает результат задачи модерации с временем жизни."""
        await self._redis.set(
            TASK_KEY.format(task_id=task_id),
            json.dumps(payload, ensure_ascii=False),
            ex=self._ttl,
        )

    async def delete_task_result(self, task_id: int) -> None:
        """Удаляет результат задачи модерации."""
        await self._redis.delete(TASK_KEY.format(task_id=task_id))
