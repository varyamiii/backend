"""Мониторинг очереди модерации для запуска по cron.

Запуск: python -m jobs.moderation_monitor
"""

from __future__ import annotations

import fcntl
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg2
from loguru import logger

from app.core.logging import setup_logging
from app.db import database_url

DEFAULT_MONITOR_LOG_PATH = "logs/moderation_monitor.log"
LOCK_PATH = "logs/moderation_monitor.lock"
ALERT_AGE_SECONDS = 600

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


def monitor_log_path() -> Path:
    """Возвращает путь журнала метрик из окружения или значение по умолчанию."""
    return Path(os.getenv("MONITOR_LOG_PATH", DEFAULT_MONITOR_LOG_PATH))


def collect_metrics() -> dict[str, Any]:
    """Собирает метрики очереди одним подключением.

    Порядок шагов: три запроса, затем флаг тревоги по возрасту самой старой
    задачи в pending.
    """
    with psycopg2.connect(database_url()) as connection, connection.cursor() as cursor:
        cursor.execute(PENDING_SQL)
        pending_qty, pending_age = cursor.fetchone()
        cursor.execute(OUTBOX_SQL)
        outbox_qty, outbox_age = cursor.fetchone()
        cursor.execute(FAILED_SQL)
        (failed_qty,) = cursor.fetchone()
    return {
        "pending": pending_qty,
        "oldest_pending_seconds": pending_age,
        "outbox_unpublished": outbox_qty,
        "oldest_outbox_seconds": outbox_age,
        "failed_last_hour": failed_qty,
        "alert": pending_age > ALERT_AGE_SECONDS,
    }


def acquire_lock(path: Path) -> Any:
    """Берёт неблокирующую блокировку файла, чтобы не было наложения запусков."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("w")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        return None
    return handle


def append_line(line: str) -> None:
    """Дописывает строку метрик в журнал."""
    path = monitor_log_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(line + "\n")


def main() -> None:
    """Собирает метрики и пишет одну строку JSON, не падая на ошибках базы."""
    setup_logging()
    lock = acquire_lock(Path(LOCK_PATH))
    if lock is None:
        logger.info("Предыдущий запуск ещё идёт, выход")
        return
    line: dict[str, Any] = {"collected_at": datetime.now(UTC).isoformat()}
    try:
        line |= {"ok": True} | collect_metrics()
    except Exception as exc:
        line |= {"ok": False, "error": str(exc)}
        logger.error("Мониторинг не собрал метрики: {}", exc)
    finally:
        append_line(json.dumps(line, ensure_ascii=False))
        lock.close()


if __name__ == "__main__":
    main()
