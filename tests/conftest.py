"""Общие фикстуры тестов."""

from __future__ import annotations

import os
import tempfile
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any

import asyncpg
import psycopg2
import pytest
import redis as redis_sync
from fastapi.testclient import TestClient
from redis.asyncio import Redis

from app.main import app
from app.repositories.items import Item, NewItem, PostgresItemRepository
from app.repositories.users import NewUser, PostgresUserRepository, User

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
# Тесты не должны писать аудит в рабочий журнал репозитория.
os.environ.setdefault(
    "AUDIT_LOG_PATH", str(Path(tempfile.gettempdir()) / "hw_tests_predictions.jsonl")
)
# Имитация задержки и отказов модели выключена, иначе тесты ждут секунды.
os.environ["MODEL_DELAY_MIN_S"] = "0"
os.environ["MODEL_DELAY_MAX_S"] = "0"
os.environ["MODEL_FAILURE_RATE"] = "0"

VALID_PAYLOAD: dict[str, Any] = {
    "seller_id": 42,
    "is_verified_seller": False,
    "item_id": 1001,
    "name": "Велосипед Merida Crossway",
    "description": "Горный велосипед, состояние 7 из 10, тормоза дисковые.",
    "category": 7,
    "images_qty": 3,
}

UserFactory = Callable[..., Awaitable[User]]
ItemFactory = Callable[..., Awaitable[Item]]


@pytest.fixture
def client() -> Iterator[TestClient]:
    """Клиент HTTP-приложения с запущенным жизненным циклом.

    Флаг raise_server_exceptions отключён, чтобы тесты получали ответ 500
    от обработчика ошибок, а не исключение из ASGI-приложения.
    """
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def payload() -> dict[str, Any]:
    """Корректный набор полей объявления."""
    return dict(VALID_PAYLOAD)


@pytest.fixture(autouse=True)
def reset_dependency_overrides() -> Iterator[None]:
    """Сбрасывает подмены зависимостей после каждого теста."""
    yield
    app.dependency_overrides.clear()


@pytest.fixture(autouse=True)
def clean_tables(request: pytest.FixtureRequest) -> Iterator[None]:
    """Очищает таблицы перед интеграционным тестом.

    Юнит-тесты не требуют PostgreSQL, поэтому для них очистка пропускается.
    """
    if request.node.get_closest_marker("integration") is None:
        yield
        return
    with psycopg2.connect(DATABASE_URL) as connection, connection.cursor() as cursor:
        cursor.execute(
            "TRUNCATE moderation_results, processed_events, outbox, items, users "
            "RESTART IDENTITY CASCADE"
        )
    yield


@pytest.fixture(autouse=True)
def clean_redis(request: pytest.FixtureRequest) -> Iterator[None]:
    """Удаляет ключи кэша предсказаний перед интеграционным тестом.

    Удаляются только ключи с префиксом приложения, чужие данные в Redis
    остаются нетронутыми. Юнит-тесты Redis не требуют.
    """
    if request.node.get_closest_marker("integration") is None:
        yield
        return
    client = redis_sync.Redis.from_url(REDIS_URL, decode_responses=True)
    for key in client.scan_iter("prediction:*"):
        client.delete(key)
    yield


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
    """Асинхронный клиент Redis для интеграционных проверок хранилища."""
    client = Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        yield client
    finally:
        await client.aclose()


@pytest.fixture
async def pool() -> AsyncIterator[asyncpg.Pool]:
    """Пул соединений для проверок уровня репозиториев."""
    test_pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=2)
    try:
        yield test_pool
    finally:
        await test_pool.close()


@pytest.fixture
def user_factory(pool: asyncpg.Pool) -> UserFactory:
    """Создаёт пользователей через репозиторий с подстановкой полей по умолчанию."""
    repository = PostgresUserRepository(pool)

    async def create_user(**overrides: Any) -> User:
        data: dict[str, Any] = {
            "first_name": "Иван",
            "last_name": "Петров",
            "is_verified": False,
            "violations_qty": 0,
        } | overrides
        return await repository.create(NewUser(**data))

    return create_user


@pytest.fixture
def item_factory(pool: asyncpg.Pool) -> ItemFactory:
    """Создаёт объявления через репозиторий с подстановкой полей по умолчанию."""
    repository = PostgresItemRepository(pool)

    async def create_item(**overrides: Any) -> Item:
        data: dict[str, Any] = {
            "seller_id": 1,
            "name": "Велосипед Merida",
            "description": "Горный велосипед",
            "category": 7,
            "images_qty": 3,
        } | overrides
        return await repository.create(NewItem(**data))

    return create_item
