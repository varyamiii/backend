"""Мониторинг очереди модерации для запуска по cron.

Запуск: python -m jobs.moderation_monitor
"""

from __future__ import annotations

import json
from contextlib import closing
from datetime import UTC, datetime
from typing import Any

import psycopg2
from loguru import logger

from app.core.logging import setup_logging
from app.db import database_url
from app.settings import (
    monitor_alert_age_seconds,
    monitor_lock_key,
    monitor_log_path,
    outbox_retention_days,
    processed_events_retention_days,
)

PENDING_SQL = """
SELECT count(*) AS qty,
       COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::int AS oldest_seconds
FROM moderation_results
WHERE status = 'pending'
"""

OUTBOX_SQL = """
SELECT count(*) AS qty,
       COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::int AS oldest_seconds
FROM outbox
WHERE published_at IS NULL
"""

FAILED_SQL = """
SELECT count(*) AS qty
FROM moderation_results
WHERE status = 'failed' AND processed_at >= now() - interval '1 hour'
"""

CLEANUP_OUTBOX_SQL = """
DELETE FROM outbox
WHERE published_at IS NOT NULL
  AND published_at < NOW() - make_interval(days => %s)
"""

CLEANUP_PROCESSED_SQL = """
DELETE FROM processed_events
WHERE processed_at < NOW() - make_interval(days => %s)
"""


def alert_age_seconds() -> int:
    """Возвращает порог возраста очереди для тревоги в секундах."""
    return monitor_alert_age_seconds()


def retention_days(env_name: str) -> int:
    """Возвращает срок хранения строк по имени переменной окружения."""
    if env_name == "PROCESSED_EVENTS_RETENTION_DAYS":
        return processed_events_retention_days()
    return outbox_retention_days()


def lock_key() -> int:
    """Возвращает 64-битный ключ сессионной advisory-блокировки."""
    return monitor_lock_key()


def _collect_metrics(connection: psycopg2.extensions.connection) -> dict[str, Any]:
    with connection.cursor() as cursor:
        cursor.execute(PENDING_SQL)
        pending_qty, pending_age = cursor.fetchone()
        cursor.execute(OUTBOX_SQL)
        outbox_qty, outbox_age = cursor.fetchone()
        cursor.execute(FAILED_SQL)
        (failed_qty,) = cursor.fetchone()
    threshold = alert_age_seconds()
    return {
        "pending_count": pending_qty,
        "pending": pending_qty,
        "oldest_pending_seconds": pending_age,
        "outbox_unpublished_count": outbox_qty,
        "outbox_unpublished": outbox_qty,
        "oldest_outbox_seconds": outbox_age,
        "failed_last_hour": failed_qty,
        "alert": pending_age > threshold or outbox_age > threshold,
    }


def collect_metrics(
    connection: psycopg2.extensions.connection | None = None,
) -> dict[str, Any]:
    """Собирает метрики очереди и флаг тревоги.

    Без переданного соединения открывает собственное подключение.
    """
    if connection is not None:
        return _collect_metrics(connection)
    with closing(psycopg2.connect(database_url())) as own:
        return _collect_metrics(own)


def _cleanup_old_rows(connection: psycopg2.extensions.connection) -> dict[str, int]:
    outbox_days = outbox_retention_days()
    processed_days = processed_events_retention_days()
    with connection.cursor() as cursor:
        cursor.execute(CLEANUP_OUTBOX_SQL, (outbox_days,))
        outbox_deleted = cursor.rowcount
        cursor.execute(CLEANUP_PROCESSED_SQL, (processed_days,))
        processed_deleted = cursor.rowcount
    return {
        "outbox_cleanup_deleted": outbox_deleted,
        "processed_events_cleanup_deleted": processed_deleted,
    }


def cleanup_old_rows(
    connection: psycopg2.extensions.connection | None = None,
) -> dict[str, int]:
    """Удаляет старые опубликованные строки outbox и обработанные события.

    Без переданного соединения открывает собственное и коммитит удаление.
    """
    if connection is not None:
        return _cleanup_old_rows(connection)
    with closing(psycopg2.connect(database_url())) as own:
        counts = _cleanup_old_rows(own)
        own.commit()
        return counts


def acquire_lock(connection: psycopg2.extensions.connection, key: int) -> bool:
    """Берёт сессионную advisory-блокировку PostgreSQL без ожидания."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_lock(%s)", (key,))
        row = cursor.fetchone()
    connection.commit()
    return bool(row and row[0])


def release_lock(connection: psycopg2.extensions.connection, key: int) -> None:
    """Откатывает незавершённую транзакцию и снимает advisory-блокировку."""
    connection.rollback()
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_unlock(%s)", (key,))
    connection.commit()


def append_line(line: str) -> None:
    """Дописывает строку метрик в журнал."""
    path = monitor_log_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(line + "\n")


def main() -> None:
    """Собирает метрики и чистит старые строки под advisory-блокировкой."""
    setup_logging()
    line: dict[str, Any] = {"collected_at": datetime.now(UTC).isoformat()}
    key = lock_key()
    connection: psycopg2.extensions.connection | None = None
    locked = False
    try:
        try:
            connection = psycopg2.connect(database_url())
            locked = acquire_lock(connection, key)
        except psycopg2.Error as exc:
            line |= {"ok": False, "error": str(exc)}
            logger.error("Мониторинг не подключился к базе: {}", exc)
            if connection is not None:
                connection.rollback()
            return
        if not locked:
            line |= {"ok": True, "skipped": True, "locked": True}
            logger.info("Предыдущий запуск ещё идёт, выход")
            return
        try:
            metrics = collect_metrics(connection)
            cleanup = cleanup_old_rows(connection)
            connection.commit()
        except psycopg2.Error as exc:
            line |= {"ok": False, "error": str(exc)}
            logger.error("Мониторинг не собрал метрики: {}", exc)
            connection.rollback()
        else:
            line |= {"ok": True} | metrics | cleanup
    finally:
        try:
            append_line(json.dumps(line, ensure_ascii=False))
        finally:
            try:
                if locked and connection is not None:
                    release_lock(connection, key)
            finally:
                if connection is not None:
                    connection.close()


if __name__ == "__main__":
    main()
