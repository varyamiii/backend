"""Кэш результатов предсказаний в Redis."""

from __future__ import annotations

import json
from typing import Any, Protocol

from loguru import logger

from app.core.metrics import CACHE_REQUESTS_TOTAL

ITEM_KEY = "prediction:item:{item_id}"
TASK_KEY = "prediction:task:{task_id}"

# TTL 300 секунд: карточку объявления правят редко, за это время изменение
# доезжает до кэша обычным запросом, а устаревшее значение не живёт долго.
# Закрытие объявления сбрасывает кэш сразу, не дожидаясь TTL.
PREDICTION_TTL_SECONDS = 300


class RedisProtocol(Protocol):
    """Минимальный набор команд Redis, который нужен кэшу и health-ручке."""

    async def ping(self) -> bool:
        """Проверяет соединение с Redis и возвращает True при ответе."""
        ...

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
    логика предсказания не зависит от Redis. Ошибка Redis на чтении, записи
    или удалении не роняет запрос: она пишется в лог и метрикой error, при
    чтении сервис идёт в базу.
    """

    def __init__(self, redis: RedisProtocol, ttl: int = PREDICTION_TTL_SECONDS) -> None:
        self._redis = redis
        self._ttl = ttl

    async def _read(self, key: str) -> str | None:
        """Читает ключ и считает попадание, промах или ошибку Redis."""
        try:
            value = await self._redis.get(key)
        except Exception as exc:
            logger.warning("Redis не прочитал ключ {}: {}", key, exc)
            CACHE_REQUESTS_TOTAL.labels(result="error").inc()
            return None
        if value is None:
            CACHE_REQUESTS_TOTAL.labels(result="miss").inc()
            return None
        CACHE_REQUESTS_TOTAL.labels(result="hit").inc()
        return value

    async def _write(self, key: str, value: str) -> None:
        """Пишет ключ с TTL, ошибку Redis логирует и считает."""
        try:
            await self._redis.set(key, value, ex=self._ttl)
        except Exception as exc:
            logger.warning("Redis не записал ключ {}: {}", key, exc)
            CACHE_REQUESTS_TOTAL.labels(result="error").inc()

    async def _delete(self, key: str) -> None:
        """Удаляет ключ, ошибку Redis логирует и считает."""
        try:
            await self._redis.delete(key)
        except Exception as exc:
            logger.warning("Redis не удалил ключ {}: {}", key, exc)
            CACHE_REQUESTS_TOTAL.labels(result="error").inc()

    async def get_item_prediction(self, item_id: int) -> bool | None:
        """Возвращает закэшированный результат по объявлению или None."""
        value = await self._read(ITEM_KEY.format(item_id=item_id))
        if value is None:
            return None
        return value == "1"

    async def set_item_prediction(self, item_id: int, is_violation: bool) -> None:
        """Записывает результат по объявлению с временем жизни."""
        await self._write(ITEM_KEY.format(item_id=item_id), "1" if is_violation else "0")

    async def delete_item_prediction(self, item_id: int) -> None:
        """Удаляет результат по объявлению."""
        await self._delete(ITEM_KEY.format(item_id=item_id))

    async def get_task_result(self, task_id: int) -> dict[str, Any] | None:
        """Возвращает закэшированный результат задачи модерации или None."""
        value = await self._read(TASK_KEY.format(task_id=task_id))
        if value is None:
            return None
        try:
            return json.loads(value)
        except ValueError as exc:
            logger.warning("Redis вернул некорректный JSON задачи {}: {}", task_id, exc)
            return None

    async def set_task_result(self, task_id: int, payload: dict[str, Any]) -> None:
        """Записывает результат задачи модерации с временем жизни."""
        await self._write(
            TASK_KEY.format(task_id=task_id),
            json.dumps(payload, ensure_ascii=False),
        )

    async def delete_task_result(self, task_id: int) -> None:
        """Удаляет результат задачи модерации."""
        await self._delete(TASK_KEY.format(task_id=task_id))
