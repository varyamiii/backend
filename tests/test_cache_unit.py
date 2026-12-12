"""Юнит-тесты кэша: Redis и репозиторий подменяются, проверяются вызовы."""

from __future__ import annotations

from typing import Any

from app.repositories.moderation import CachedModerationRepository, ModerationTask
from app.repositories.predictions import PREDICTION_TTL_SECONDS, PredictionCache


class FakeRedis:
    """Хранилище в памяти, которое запоминает каждый вызов."""

    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.calls: list[tuple[Any, ...]] = []

    async def get(self, key: str) -> str | None:
        self.calls.append(("get", key))
        return self.data.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.calls.append(("set", key, value, ex))
        self.data[key] = value

    async def delete(self, *keys: str) -> None:
        self.calls.append(("delete", *keys))
        for key in keys:
            self.data.pop(key, None)


class FakeModerationRepository:
    """Репозиторий задач, который считает обращения к базе."""

    def __init__(self, task: ModerationTask | None) -> None:
        self.task = task
        self.get_calls = 0
        self.saved: list[tuple[str, int, bool]] = []

    async def get(self, task_id: int) -> ModerationTask | None:
        self.get_calls += 1
        return self.task

    async def save_result(self, event_id: str, task_id: int, is_violation: bool) -> bool:
        self.saved.append((event_id, task_id, is_violation))
        return True


def make_task(status: str = "completed") -> ModerationTask:
    """Создаёт задачу модерации в заданном статусе."""
    return ModerationTask(
        id=5,
        item_id=9,
        status=status,
        is_violation=True if status == "completed" else None,
        error_message=None,
    )


async def test_item_prediction_miss_uses_expected_key() -> None:
    """Промах кэша читает ключ объявления и возвращает None."""
    redis = FakeRedis()
    cache = PredictionCache(redis)

    assert await cache.get_item_prediction(7) is None
    assert redis.calls == [("get", "prediction:item:7")]


async def test_item_prediction_set_uses_ttl() -> None:
    """Запись результата идёт с временем жизни по умолчанию."""
    redis = FakeRedis()
    cache = PredictionCache(redis)

    await cache.set_item_prediction(7, True)

    assert redis.calls == [("set", "prediction:item:7", "1", PREDICTION_TTL_SECONDS)]


async def test_item_prediction_roundtrip() -> None:
    """Оба значения флага читаются обратно."""
    cache = PredictionCache(FakeRedis())

    await cache.set_item_prediction(1, False)
    await cache.set_item_prediction(2, True)

    assert await cache.get_item_prediction(1) is False
    assert await cache.get_item_prediction(2) is True


async def test_delete_item_prediction_removes_key() -> None:
    """Удаление сбрасывает ключ объявления."""
    redis = FakeRedis()
    cache = PredictionCache(redis)
    await cache.set_item_prediction(3, True)

    await cache.delete_item_prediction(3)

    assert ("delete", "prediction:item:3") in redis.calls
    assert await cache.get_item_prediction(3) is None


async def test_task_result_roundtrip() -> None:
    """Результат задачи хранится как JSON и читается обратно."""
    cache = PredictionCache(FakeRedis())
    payload = {"id": 5, "status": "completed", "is_violation": True}

    await cache.set_task_result(5, payload)

    assert await cache.get_task_result(5) == payload
    assert await cache.get_task_result(6) is None


async def test_cached_repository_serves_terminal_result_from_cache() -> None:
    """Второй запрос завершённой задачи не доходит до базы."""
    redis = FakeRedis()
    repository = FakeModerationRepository(make_task())
    cached = CachedModerationRepository(repository, PredictionCache(redis))

    first = await cached.get(5)
    second = await cached.get(5)

    assert first == second
    assert repository.get_calls == 1
    written = ("set", "prediction:task:5", redis.data["prediction:task:5"], PREDICTION_TTL_SECONDS)
    assert written in redis.calls


async def test_cached_repository_does_not_cache_pending() -> None:
    """Задача в статусе pending в кэш не попадает."""
    redis = FakeRedis()
    repository = FakeModerationRepository(make_task("pending"))
    cached = CachedModerationRepository(repository, PredictionCache(redis))

    task = await cached.get(5)

    assert task is not None
    assert task.status == "pending"
    assert repository.get_calls == 1
    assert not [call for call in redis.calls if call[0] == "set"]


async def test_cached_repository_invalidates_on_new_result() -> None:
    """Запись нового результата сбрасывает ключ задачи."""
    redis = FakeRedis()
    redis.data["prediction:task:5"] = "{}"
    repository = FakeModerationRepository(make_task())
    cached = CachedModerationRepository(repository, PredictionCache(redis))

    assert await cached.save_result("event", 5, True) is True
    assert repository.saved == [("event", 5, True)]
    assert ("delete", "prediction:task:5") in redis.calls
    assert redis.data == {}
