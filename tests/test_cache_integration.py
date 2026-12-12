"""Интеграционные тесты кэша: Redis и PostgreSQL настоящие."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis

from app.repositories.predictions import PredictionCache
from tests.conftest import ItemFactory, UserFactory

pytestmark = pytest.mark.integration


async def test_storage_roundtrip_with_ttl(redis_client: Redis) -> None:
    """Запись, чтение, время жизни и удаление работают на настоящем Redis."""
    cache = PredictionCache(redis_client, ttl=60)

    await cache.set_item_prediction(11, True)

    assert await cache.get_item_prediction(11) is True
    ttl = await redis_client.ttl("prediction:item:11")
    assert 0 < ttl <= 60

    await cache.delete_item_prediction(11)

    assert await cache.get_item_prediction(11) is None


async def test_task_result_storage_roundtrip(redis_client: Redis) -> None:
    """Результат задачи хранится в Redis и читается обратно."""
    cache = PredictionCache(redis_client, ttl=60)
    payload = {"id": 3, "status": "failed", "is_violation": None, "error_message": "сбой"}

    await cache.set_task_result(3, payload)

    assert await cache.get_task_result(3) == payload
    assert 0 < await redis_client.ttl("prediction:task:3") <= 60

    await cache.delete_task_result(3)

    assert await cache.get_task_result(3) is None


async def test_second_simple_predict_served_from_cache(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    pool,
    redis_client: Redis,
) -> None:
    """Повторный запрос берёт результат из кэша, а не из базы."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id, images_qty=3)

    first = client.get("/simple_predict", params={"item_id": item.id})
    assert first.status_code == 200
    assert first.json() is False
    assert await redis_client.exists(f"prediction:item:{item.id}") == 1

    # Правило после правки дало бы true, кэш обязан вернуть прошлый ответ.
    await pool.execute("UPDATE items SET images_qty = 0 WHERE id = $1", item.id)
    second = client.get("/simple_predict", params={"item_id": item.id})

    assert second.json() is False


async def test_moderation_result_cached_after_completion(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    pool,
    redis_client: Redis,
) -> None:
    """Завершённый результат кэшируется, правка базы не меняет ответ."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    task_id = client.post("/async_predict", json={"item_id": item.id}).json()["task_id"]
    await pool.execute(
        """
        UPDATE moderation_results
        SET status = 'completed', is_violation = true, processed_at = now()
        WHERE id = $1
        """,
        task_id,
    )

    first = client.get(f"/moderation_result/{task_id}")
    assert first.json()["status"] == "completed"
    assert await redis_client.exists(f"prediction:task:{task_id}") == 1

    await pool.execute("UPDATE moderation_results SET status = 'failed' WHERE id = $1", task_id)
    second = client.get(f"/moderation_result/{task_id}")

    assert second.json() == first.json()
