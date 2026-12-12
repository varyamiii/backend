"""Тесты закрытия объявления."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis

from tests.conftest import ItemFactory, UserFactory

pytestmark = pytest.mark.integration


async def test_close_marks_item_and_removes_predictions(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    pool,
    redis_client: Redis,
) -> None:
    """Закрытие помечает объявление, удаляет задачи и ключи кэша."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id, images_qty=2)
    task_id = client.post("/async_predict", json={"item_id": item.id}).json()["task_id"]
    client.get("/simple_predict", params={"item_id": item.id})
    assert await redis_client.exists(f"prediction:item:{item.id}") == 1

    response = client.post("/close", params={"item_id": item.id})

    assert response.status_code == 200
    assert response.json() == {"item_id": item.id, "is_closed": True}
    assert await pool.fetchval("SELECT is_closed FROM items WHERE id = $1", item.id) is True
    assert await pool.fetchval("SELECT count(*) FROM moderation_results") == 0
    assert await redis_client.exists(f"prediction:item:{item.id}") == 0
    assert client.get(f"/moderation_result/{task_id}").status_code == 404


async def test_simple_predict_after_close_still_works(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Закрытое объявление по-прежнему получает предсказание."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id, images_qty=2)
    client.post("/close", params={"item_id": item.id})

    response = client.get("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 200
    assert response.json() is False


def test_close_missing_item_returns_404(client: TestClient) -> None:
    """Закрытие несуществующего объявления даёт 404."""
    response = client.post("/close", params={"item_id": 999})

    assert response.status_code == 404
    assert "не найдено" in response.json()["detail"]


@pytest.mark.parametrize("params", [{}, {"item_id": 0}, {"item_id": -1}, {"item_id": "abc"}])
def test_close_invalid_item_id_returns_400(client: TestClient, params: dict) -> None:
    """Некорректный параметр даёт 400."""
    response = client.post("/close", params=params)

    assert response.status_code == 400
