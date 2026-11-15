"""Сборка зависимостей приложения."""

from __future__ import annotations

from app.repositories.sellers import InMemorySellerRepository, SellerRepository
from app.services.prediction import PredictionService


def get_seller_repository() -> SellerRepository:
    """Возвращает репозиторий продавцов.

    На наивном этапе источник данных находится в памяти процесса.
    """
    return InMemorySellerRepository()


def get_prediction_service() -> PredictionService:
    """Возвращает сервис предсказания, собранный на репозитории продавцов."""
    return PredictionService(get_seller_repository())
