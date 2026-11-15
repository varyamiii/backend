"""Доступ к данным о продавцах."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class Seller:
    """Запись о продавце из хранилища."""

    seller_id: int
    is_verified: bool


class SellerRepository(Protocol):
    """Источник данных о подтверждении продавцов."""

    async def is_verified(self, seller_id: int) -> bool:
        """Сообщает, подтверждён ли продавец с указанным идентификатором."""
        ...


class InMemorySellerRepository:
    """Хранилище подтверждений продавцов в памяти процесса.

    На наивном этапе база данных отсутствует, поэтому хранится множество
    идентификаторов продавцов, отмеченных как подтверждённые.
    """

    def __init__(self, sellers: Iterable[Seller] = ()) -> None:
        self._verified_ids = {seller.seller_id for seller in sellers if seller.is_verified}

    async def is_verified(self, seller_id: int) -> bool:
        return seller_id in self._verified_ids
