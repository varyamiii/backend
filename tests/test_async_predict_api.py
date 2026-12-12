"""Тесты ручек асинхронной модерации."""

from __future__ import annotations

import json

import asyncpg
import psycopg2
import pytest
from fastapi.testclient import TestClient

from app.exceptions import DataAccessError
from app.repositories.moderation import PostgresModerationRepository
from tests.conftest import DATABASE_URL, ItemFactory, UserFactory


async def create_item(
    user_factory: UserFactory, item_factory: ItemFactory, **overrides: object
) -> int:
    """Создаёт объявление с продавцом и возвращает его идентификатор."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id, **overrides)
    return item.id


async def test_async_predict_creates_task_and_outbox_event(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    pool: asyncpg.Pool,
) -> None:
    """Задача создаётся вместе с событием outbox в одной транзакции."""
    item_id = await create_item(user_factory, item_factory)

    response = client.post("/async_predict", json={"item_id": item_id})

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "pending"
    task = await pool.fetchrow("SELECT * FROM moderation_results WHERE id = $1", body["task_id"])
    assert task["item_id"] == item_id
    assert task["status"] == "pending"
    assert task["is_violation"] is None
    outbox = await pool.fetch("SELECT * FROM outbox")
    assert len(outbox) == 1
    payload = json.loads(outbox[0]["payload"])
    assert outbox[0]["topic"] == "moderation.requests"
    assert outbox[0]["key"] == str(item_id)
    assert payload["task_id"] == body["task_id"]
    assert payload["item_id"] == item_id
    assert payload["event_id"] == outbox[0]["event_id"]
    assert payload["created_at"]


async def test_async_predict_missing_item_returns_404(client: TestClient) -> None:
    """Несуществующее объявление даёт 404."""
    response = client.post("/async_predict", json={"item_id": 999})

    assert response.status_code == 404
    assert "не найдено" in response.json()["detail"]


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": 0},
        {"item_id": -3},
        {"item_id": "abc"},
        {"item_id": 1, "extra": True},
    ],
)
def test_async_predict_invalid_body_returns_400(
    client: TestClient, body: dict[str, object]
) -> None:
    """Ошибки валидации тела дают 400."""
    response = client.post("/async_predict", json=body)

    assert response.status_code == 400


async def test_outbox_failure_rolls_back_task(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Сбой записи в outbox откатывает создание задачи."""
    item_id = await create_item(user_factory, item_factory)
    repository = PostgresModerationRepository(pool)
    with psycopg2.connect(DATABASE_URL) as connection, connection.cursor() as cursor:
        cursor.execute(
            """
            CREATE OR REPLACE FUNCTION fail_outbox() RETURNS trigger AS $$
            BEGIN
                RAISE EXCEPTION 'outbox is down';
            END;
            $$ LANGUAGE plpgsql
            """
        )
        cursor.execute(
            "CREATE TRIGGER fail_outbox_trigger BEFORE INSERT ON outbox "
            "FOR EACH ROW EXECUTE FUNCTION fail_outbox()"
        )
    try:
        with pytest.raises(DataAccessError):
            await repository.create_task(item_id)
    finally:
        with psycopg2.connect(DATABASE_URL) as connection, connection.cursor() as cursor:
            cursor.execute("DROP TRIGGER IF EXISTS fail_outbox_trigger ON outbox")
            cursor.execute("DROP FUNCTION IF EXISTS fail_outbox()")

    assert await pool.fetchval("SELECT count(*) FROM moderation_results") == 0
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 0


async def test_moderation_result_pending(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Новая задача отдаётся в статусе pending без результата."""
    item_id = await create_item(user_factory, item_factory)
    task_id = client.post("/async_predict", json={"item_id": item_id}).json()["task_id"]

    response = client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id,
        "status": "pending",
        "is_violation": None,
        "error_message": None,
    }


async def test_moderation_result_completed(
    client: TestClient,
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Завершённая задача отдаёт результат предсказания."""
    item_id = await create_item(user_factory, item_factory)
    task_id = client.post("/async_predict", json={"item_id": item_id}).json()["task_id"]
    await pool.execute(
        """
        UPDATE moderation_results
        SET status = 'completed', is_violation = true, processed_at = now()
        WHERE id = $1
        """,
        task_id,
    )

    body = client.get(f"/moderation_result/{task_id}").json()

    assert body["status"] == "completed"
    assert body["is_violation"] is True


async def test_moderation_result_failed(
    client: TestClient,
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Упавшая задача отдаёт текст ошибки."""
    item_id = await create_item(user_factory, item_factory)
    task_id = client.post("/async_predict", json={"item_id": item_id}).json()["task_id"]
    await pool.execute(
        """
        UPDATE moderation_results
        SET status = 'failed', error_message = 'модель недоступна', processed_at = now()
        WHERE id = $1
        """,
        task_id,
    )

    body = client.get(f"/moderation_result/{task_id}").json()

    assert body["status"] == "failed"
    assert body["is_violation"] is None
    assert body["error_message"] == "модель недоступна"


def test_moderation_result_missing_task_returns_404(client: TestClient) -> None:
    """Несуществующая задача даёт 404."""
    response = client.get("/moderation_result/999")

    assert response.status_code == 404


@pytest.mark.parametrize("task_id", ["0", "-1", "abc"])
def test_moderation_result_invalid_task_id_returns_400(client: TestClient, task_id: str) -> None:
    """Некорректный идентификатор задачи даёт 400."""
    response = client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 400


# Тесты работают с PostgreSQL и Redis.
pytestmark = pytest.mark.integration
