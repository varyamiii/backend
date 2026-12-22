"""Наполняет базу набором объявлений для нагрузочного теста.

Запуск: python scripts/seed.py
Скрипт очищает таблицы модерации и создаёт 20 продавцов и 1000 объявлений,
поэтому идентификаторы объявлений всегда лежат в диапазоне от 1 до 1000.
"""

from __future__ import annotations

import sys
from pathlib import Path

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.settings import database_url

SELLERS_QTY = 20
ITEMS_QTY = 1000


def main() -> None:
    """Очищает таблицы и вставляет детерминированный набор данных."""
    with psycopg2.connect(database_url()) as connection, connection.cursor() as cursor:
        cursor.execute(
            "TRUNCATE moderation_results, processed_events, outbox, items, users "
            "RESTART IDENTITY CASCADE"
        )
        cursor.executemany(
            "INSERT INTO users (first_name, last_name, is_verified, violations_qty) "
            "VALUES (%s, %s, %s, 0)",
            [
                (f"Продавец {index}", f"Тестов {index}", index % 2 == 0)
                for index in range(SELLERS_QTY)
            ],
        )
        cursor.executemany(
            "INSERT INTO items (seller_id, name, description, category, images_qty) "
            "VALUES (%s, %s, %s, %s, %s)",
            [
                (
                    index % SELLERS_QTY + 1,
                    f"Объявление {index}",
                    f"Описание нагрузочного объявления {index}",
                    index % 10 + 1,
                    index % 5,
                )
                for index in range(ITEMS_QTY)
            ],
        )
    print(f"Создано продавцов: {SELLERS_QTY}, объявлений: {ITEMS_QTY}, id от 1 до {ITEMS_QTY}")


if __name__ == "__main__":
    main()
