"""Тесты репозиториев пользователей и объявлений."""

from __future__ import annotations

import asyncpg
import pytest

from app.exceptions import DataAccessError, ServiceUnavailableError
from app.repositories.items import NewItem, PostgresItemRepository
from app.repositories.users import NewUser, PostgresUserRepository
from tests.conftest import DATABASE_URL, ItemFactory, UserFactory


async def test_create_user_returns_record_with_id(pool: asyncpg.Pool) -> None:
    """Создание пользователя возвращает запись с присвоенным идентификатором."""
    repository = PostgresUserRepository(pool)

    user = await repository.create(
        NewUser(first_name="Анна", last_name="Сидорова", is_verified=True, violations_qty=2)
    )

    assert user.id > 0
    assert user.first_name == "Анна"
    assert user.last_name == "Сидорова"
    assert user.is_verified is True
    assert user.violations_qty == 2


async def test_get_user_returns_created_record(
    pool: asyncpg.Pool, user_factory: UserFactory
) -> None:
    """Чтение пользователя возвращает те же данные, что были записаны."""
    created = await user_factory(first_name="Пётр", is_verified=True)

    found = await PostgresUserRepository(pool).get(created.id)

    assert found == created


async def test_get_missing_user_returns_none(pool: asyncpg.Pool) -> None:
    """Чтение отсутствующего пользователя возвращает None."""
    assert await PostgresUserRepository(pool).get(999) is None


async def test_create_item_returns_record_with_id(
    pool: asyncpg.Pool, user_factory: UserFactory
) -> None:
    """Создание объявления возвращает запись с присвоенным идентификатором."""
    seller = await user_factory()

    item = await PostgresItemRepository(pool).create(
        NewItem(
            seller_id=seller.id,
            name="Ноутбук",
            description="Рабочий ноутбук",
            category=3,
            images_qty=2,
        )
    )

    assert item.id > 0
    assert item.seller_id == seller.id
    assert item.images_qty == 2


async def test_get_for_prediction_returns_item_with_seller(
    pool: asyncpg.Pool, user_factory: UserFactory, item_factory: ItemFactory
) -> None:
    """Один запрос возвращает объявление вместе с признаками продавца."""
    seller = await user_factory(is_verified=True, violations_qty=4)
    item = await item_factory(seller_id=seller.id, images_qty=0)

    data = await PostgresItemRepository(pool).get_for_prediction(item.id)

    assert data is not None
    assert data.item_id == item.id
    assert data.images_qty == 0
    assert data.seller_is_verified is True
    assert data.seller_violations_qty == 4


async def test_get_for_prediction_missing_item_returns_none(pool: asyncpg.Pool) -> None:
    """Чтение отсутствующего объявления возвращает None."""
    assert await PostgresItemRepository(pool).get_for_prediction(999) is None


async def test_create_item_with_unknown_seller_raises_data_access_error(
    pool: asyncpg.Pool,
) -> None:
    """Нарушение внешнего ключа превращается в ошибку доступа к данным."""
    repository = PostgresItemRepository(pool)

    with pytest.raises(DataAccessError):
        await repository.create(
            NewItem(
                seller_id=999,
                name="Товар",
                description="Описание",
                category=1,
                images_qty=1,
            )
        )


# Тесты работают с PostgreSQL и Redis.
pytestmark = pytest.mark.integration



@pytest.mark.integration
async def test_pool_acquire_timeout_becomes_service_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Занятый пул из одного соединения даёт ServiceUnavailableError без ожидания."""
    test_pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=1)
    held = await test_pool.acquire()
    try:
        monkeypatch.setenv("DB_POOL_TIMEOUT_S", "0.05")
        repository = PostgresItemRepository(test_pool)

        with pytest.raises(ServiceUnavailableError):
            await repository.get_for_prediction(1)
    finally:
        await test_pool.release(held)
        await test_pool.close()
