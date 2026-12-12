"""Сборка зависимостей приложения."""

from __future__ import annotations

from typing import cast

import asyncpg
from fastapi import Depends, Request

from app.repositories.items import ItemRepository, PostgresItemRepository
from app.repositories.moderation import (
    CachedModerationRepository,
    ModerationRepository,
    PostgresModerationRepository,
)
from app.repositories.predictions import PredictionCache, RedisProtocol
from app.repositories.sellers import InMemorySellerRepository, SellerRepository
from app.repositories.users import PostgresUserRepository, UserRepository
from app.services.closing import ClosingService
from app.services.moderation import ModerationService
from app.services.prediction import PredictionService
from app.services.simple_prediction import SimplePredictionService


def get_pool(request: Request) -> asyncpg.Pool:
    """Возвращает пул соединений, созданный при старте приложения."""
    return cast(asyncpg.Pool, request.app.state.pool)


def get_redis(request: Request) -> RedisProtocol:
    """Возвращает клиент Redis, созданный при старте приложения."""
    return cast(RedisProtocol, request.app.state.redis)


def get_prediction_cache(redis: RedisProtocol = Depends(get_redis)) -> PredictionCache:
    """Возвращает кэш результатов предсказаний в Redis."""
    return PredictionCache(redis)


def get_seller_repository() -> SellerRepository:
    """Возвращает репозиторий продавцов.

    Ручка /predict сохраняет наивный этап, источник данных в памяти процесса.
    """
    return InMemorySellerRepository()


def get_prediction_service() -> PredictionService:
    """Возвращает сервис предсказания, собранный на репозитории продавцов."""
    return PredictionService(get_seller_repository())


def get_user_repository(pool: asyncpg.Pool = Depends(get_pool)) -> UserRepository:
    """Возвращает репозиторий пользователей в PostgreSQL."""
    return PostgresUserRepository(pool)


def get_item_repository(pool: asyncpg.Pool = Depends(get_pool)) -> ItemRepository:
    """Возвращает репозиторий объявлений в PostgreSQL."""
    return PostgresItemRepository(pool)


def get_moderation_repository(
    pool: asyncpg.Pool = Depends(get_pool),
) -> ModerationRepository:
    """Возвращает репозиторий задач модерации в PostgreSQL."""
    return PostgresModerationRepository(pool)


def get_cached_moderation_repository(
    moderation: ModerationRepository = Depends(get_moderation_repository),
    cache: PredictionCache = Depends(get_prediction_cache),
) -> ModerationRepository:
    """Возвращает репозиторий задач с кэшем терминальных результатов."""
    return CachedModerationRepository(moderation, cache)


def get_simple_prediction_service(
    items: ItemRepository = Depends(get_item_repository),
    cache: PredictionCache = Depends(get_prediction_cache),
) -> SimplePredictionService:
    """Возвращает сервис предсказания по идентификатору объявления с кэшем."""
    return SimplePredictionService(items, cache)


def get_closing_service(
    items: ItemRepository = Depends(get_item_repository),
    cache: PredictionCache = Depends(get_prediction_cache),
) -> ClosingService:
    """Возвращает сервис закрытия объявления."""
    return ClosingService(items, cache)


def get_moderation_service(
    items: ItemRepository = Depends(get_item_repository),
    moderation: ModerationRepository = Depends(get_cached_moderation_repository),
) -> ModerationService:
    """Возвращает сервис постановки задач и чтения их состояния."""
    return ModerationService(items, moderation)
