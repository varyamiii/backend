"""Доступ к данным о пользователях."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

import asyncpg

from app.db import acquired_connection
from app.exceptions import DataAccessError, ServiceUnavailableError

USER_COLUMNS = "id, first_name, last_name, is_verified, violations_qty"


@dataclass(frozen=True, slots=True)
class User:
    """Запись о пользователе из базы."""

    id: int
    first_name: str
    last_name: str
    is_verified: bool
    violations_qty: int


@dataclass(frozen=True, slots=True)
class NewUser:
    """Данные для создания пользователя."""

    first_name: str
    last_name: str
    is_verified: bool
    violations_qty: int = 0


class UserRepository(Protocol):
    """Хранилище пользователей."""

    async def create(self, user: NewUser) -> User:
        """Создаёт пользователя и возвращает запись с присвоенным идентификатором."""
        ...

    async def get(self, user_id: int) -> User | None:
        """Возвращает пользователя или None, если записи нет."""
        ...


class PostgresUserRepository:
    """Хранилище пользователей в PostgreSQL."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def create(self, user: NewUser) -> User:
        try:
            async with acquired_connection(self._pool) as connection:
                row = await connection.fetchrow(
                    f"""
                    INSERT INTO users (first_name, last_name, is_verified, violations_qty)
                    VALUES ($1, $2, $3, $4)
                    RETURNING {USER_COLUMNS}
                    """,
                    user.first_name,
                    user.last_name,
                    user.is_verified,
                    user.violations_qty,
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError() from exc
        return _to_user(row)

    async def get(self, user_id: int) -> User | None:
        try:
            async with acquired_connection(self._pool) as connection:
                row = await connection.fetchrow(
                    f"SELECT {USER_COLUMNS} FROM users WHERE id = $1",
                    user_id,
                )
        except TimeoutError as exc:
            raise ServiceUnavailableError() from exc
        except asyncpg.PostgresError as exc:
            raise DataAccessError() from exc
        return None if row is None else _to_user(row)


def _to_user(row: asyncpg.Record) -> User:
    return User(
        id=row["id"],
        first_name=row["first_name"],
        last_name=row["last_name"],
        is_verified=row["is_verified"],
        violations_qty=row["violations_qty"],
    )
