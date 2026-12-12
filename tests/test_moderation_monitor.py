"""Тесты мониторинга очереди модерации."""

from __future__ import annotations

import json
from pathlib import Path

import psycopg2
import pytest

from jobs import moderation_monitor
from tests.conftest import DATABASE_URL


def prepare_queue(pending_minutes: int) -> None:
    """Создаёт задачу в pending, событие в outbox и упавшую задачу."""
    with psycopg2.connect(DATABASE_URL) as connection, connection.cursor() as cursor:
        cursor.execute(
            "INSERT INTO users (first_name, last_name, is_verified) "
            "VALUES ('Иван', 'Петров', false)"
        )
        cursor.execute(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES (1, 'Товар', 'Описание', 1, 1)
            """
        )
        cursor.execute(
            """
            INSERT INTO moderation_results (item_id, status, created_at)
            VALUES (1, 'pending', now() - make_interval(mins => %s))
            """,
            (pending_minutes,),
        )
        cursor.execute(
            """
            INSERT INTO moderation_results (item_id, status, processed_at)
            VALUES (1, 'failed', now())
            """
        )
        cursor.execute(
            "INSERT INTO outbox (event_id, topic, key, payload) VALUES ('e1', 't', '1', '{}')"
        )


@pytest.mark.integration
def test_collect_metrics_counts_queue() -> None:
    """Метрики показывают очередь, outbox и падения за час."""
    prepare_queue(pending_minutes=1)

    metrics = moderation_monitor.collect_metrics()

    assert metrics["pending"] == 1
    assert metrics["oldest_pending_seconds"] >= 60
    assert metrics["outbox_unpublished"] == 1
    assert metrics["oldest_outbox_seconds"] >= 0
    assert metrics["failed_last_hour"] == 1
    assert metrics["alert"] is False


@pytest.mark.integration
def test_collect_metrics_alerts_on_stale_task() -> None:
    """Задача старше 10 минут поднимает флаг тревоги."""
    prepare_queue(pending_minutes=11)

    assert moderation_monitor.collect_metrics()["alert"] is True


def test_main_writes_error_line_without_traceback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """При недоступной базе пишется строка ok false и процесс не падает."""
    log_path = tmp_path / "monitor.log"
    monkeypatch.setenv("MONITOR_LOG_PATH", str(log_path))
    monkeypatch.setenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:1/hw")

    moderation_monitor.main()

    entry = json.loads(log_path.read_text(encoding="utf-8").splitlines()[-1])
    assert entry["ok"] is False
    assert entry["error"]


def test_lock_blocks_second_instance(tmp_path: Path) -> None:
    """Второй экземпляр не получает блокировку."""
    lock_path = tmp_path / "monitor.lock"

    first = moderation_monitor.acquire_lock(lock_path)
    second = moderation_monitor.acquire_lock(lock_path)

    assert first is not None
    assert second is None
    first.close()
