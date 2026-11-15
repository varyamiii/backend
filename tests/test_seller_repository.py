"""Тесты слоя доступа к данным."""

from __future__ import annotations

import pytest

from app.repositories.sellers import InMemorySellerRepository, Seller


@pytest.mark.parametrize(
    ("seller_id", "expected"),
    [(7, True), (8, False), (0, False), (-1, False)],
)
async def test_is_verified_reports_known_seller(seller_id: int, expected: bool) -> None:
    """Репозиторий отвечает по наличию продавца в списке подтверждённых."""
    repository = InMemorySellerRepository(sellers=[Seller(seller_id=7, is_verified=True)])

    assert await repository.is_verified(seller_id) is expected


async def test_is_verified_on_empty_repository() -> None:
    """Пустое хранилище не подтверждает ни одного продавца."""
    repository = InMemorySellerRepository()

    assert await repository.is_verified(7) is False


async def test_repository_ignores_unverified_seller_records() -> None:
    """Запись с признаком is_verified=False не даёт подтверждения."""
    repository = InMemorySellerRepository(sellers=[Seller(seller_id=7, is_verified=False)])

    assert await repository.is_verified(7) is False
