"""Доступ к данным об объявлениях."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

import asyncpg

from app.db import acquired_connection
from app.exceptions import DataAccessError, ServiceUnavailableError

ITEM_COLUMNS = "id, seller_id, name, description, category, images_qty"


@dataclass(frozen=True, slots=True)
class Item:
    """Запись об объявлении из базы."""

    id: int
    seller_id: int
    name: str
    description: str
    category: int
    images_qty: int


@dataclass(frozen=True, slots=True)
class NewItem:
    """Данные для создания объявления."""

    seller_id: int
    name: str
    description: str
    category: int
    images_qty: int


@dataclass(frozen=True, slots=True)
class ItemForPrediction:
    """Объявление вместе с признаками продавца для предсказания."""

    item_id: int
    name: str
    description: str
    category: int
    images_qty: int
    seller_is_verified: bool
    seller_violations_qty: int


class ItemRepository(Protocol):
    """Хранилище объявлений."""

    async def create(self, item: NewItem) -> Item:
        """Создаёт объявление и возвращает запись с присвоенным идентификатором."""
        ...

    async def get_for_prediction(self, item_id: int) -> ItemForPrediction | None:
        """Возвращает объявление с данными продавца или None, если записи нет."""
        ...

    async def close(self, item_id: int) -> list[int] | None:
        """Закрывает объявление и удаляет его задачи модерации.

        Возвращает идентификаторы удалённых задач, чтобы сбросить их кэш,
        или None, если объявления нет.
        """
        ...


class PostgresItemRepository:
    """Хранилище объявлений в PostgreSQL."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def create(self, item: NewItem) -> Item:
        try:
            async with acquired_connection(self._pool) as connection:
                row = await connection.fetchrow(
                    f"""
                    INSERT INTO items (seller_id, name, description, category, images_qty)
                    VALUES ($1, $2, $3, $4, $5)
                    RETURNING {ITEM_COLUMNS}
                    """,
                    item.seller_id,
                    item.name,
                    item.description,
                    item.category,
                    item.images_qty,
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError() from exc
        return _to_item(row)

    async def close(self, item_id: int) -> list[int] | None:
        try:
            async with acquired_connection(self._pool) as connection, connection.transaction():
                closed = await connection.fetchval(
                    "UPDATE items SET is_closed = true WHERE id = $1 RETURNING id",
                    item_id,
                )
                if closed is None:
                    return None
                rows = await connection.fetch(
                    "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id",
                    item_id,
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError() from exc
        return [row["id"] for row in rows]

    async def get_for_prediction(self, item_id: int) -> ItemForPrediction | None:
        try:
            async with acquired_connection(self._pool) as connection:
                row = await connection.fetchrow(
                    """
                    SELECT i.id, i.name, i.description, i.category, i.images_qty,
                           u.is_verified, u.violations_qty
                    FROM items AS i
                    JOIN users AS u ON u.id = i.seller_id
                    WHERE i.id = $1
                    """,
                    item_id,
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError() from exc
        if row is None:
            return None
        return ItemForPrediction(
            item_id=row["id"],
            name=row["name"],
            description=row["description"],
            category=row["category"],
            images_qty=row["images_qty"],
            seller_is_verified=row["is_verified"],
            seller_violations_qty=row["violations_qty"],
        )


def _to_item(row: asyncpg.Record) -> Item:
    return Item(
        id=row["id"],
        seller_id=row["seller_id"],
        name=row["name"],
        description=row["description"],
        category=row["category"],
        images_qty=row["images_qty"],
    )
