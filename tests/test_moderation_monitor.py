"""Тесты мониторинга очереди модерации."""

from __future__ import annotations

import json
from contextlib import closing
from pathlib import Path

import psycopg2
import pytest

from jobs import moderation_monitor
from tests.conftest import DATABASE_URL

TEST_LOCK_KEY = 1112223334445556667


def prepare_queue(pending_minutes: int = 1, outbox_minutes: int = 0) -> None:
    """Создаёт pending-задачу, упавшую задачу и неотправленное событие outbox."""
    with closing(psycopg2.connect(DATABASE_URL)) as connection:
        with connection.cursor() as cursor:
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
                """
                INSERT INTO outbox (event_id, topic, key, payload, created_at)
                VALUES ('e1', 't', '1', '{}', now() - make_interval(mins => %s))
                """,
                (outbox_minutes,),
            )
        connection.commit()


def insert_cleanup_rows(
    connection: psycopg2.extensions.connection,
    *,
    outbox_age_days: float,
    processed_age_days: float,
) -> None:
    """Добавляет старые и свежие строки для проверки очистки."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
            VALUES
                ('old_published', 't', '1', '{}', now() - make_interval(days => %s),
                 now() - make_interval(days => %s)),
                ('recent_published', 't', '1', '{}', now(), now()),
                ('old_unpublished', 't', '1', '{}', now() - make_interval(days => %s), NULL)
            """,
            (outbox_age_days + 2, outbox_age_days, outbox_age_days + 2),
        )
        cursor.execute(
            """
            INSERT INTO processed_events (event_id, processed_at)
            VALUES
                ('old_processed', now() - make_interval(days => %s)),
                ('recent_processed', now())
            """,
            (processed_age_days,),
        )
    connection.commit()


def read_last_log(path: Path) -> dict[str, object]:
    return json.loads(path.read_text(encoding="utf-8").splitlines()[-1])


def test_main_writes_error_line_without_traceback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """При недоступной базе пишется строка ok false и процесс не падает."""
    log_path = tmp_path / "monitor.log"
    monkeypatch.setenv("MONITOR_LOG_PATH", str(log_path))
    monkeypatch.setenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:1/hw")
    monkeypatch.setattr(moderation_monitor, "setup_logging", lambda: None)

    moderation_monitor.main()

    entry = read_last_log(log_path)
    assert entry["ok"] is False
    assert entry["error"]


@pytest.mark.integration
def test_collect_metrics_counts_queue() -> None:
    """Метрики показывают очередь, outbox и падения за час."""
    prepare_queue(pending_minutes=1)

    metrics = moderation_monitor.collect_metrics()

    assert metrics["pending_count"] == 1
    assert metrics["pending"] == 1
    assert metrics["oldest_pending_seconds"] >= 60
    assert metrics["outbox_unpublished_count"] == 1
    assert metrics["outbox_unpublished"] == 1
    assert metrics["oldest_outbox_seconds"] >= 0
    assert metrics["failed_last_hour"] == 1
    assert metrics["alert"] is False


@pytest.mark.integration
def test_collect_metrics_alerts_on_stale_task() -> None:
    """Задача старше 10 минут поднимает флаг тревоги."""
    prepare_queue(pending_minutes=11)

    assert moderation_monitor.collect_metrics()["alert"] is True


@pytest.mark.integration
def test_collect_metrics_alerts_on_stale_outbox() -> None:
    """Старое неотправленное событие outbox поднимает флаг тревоги."""
    prepare_queue(pending_minutes=1, outbox_minutes=11)

    assert moderation_monitor.collect_metrics()["alert"] is True


@pytest.mark.integration
def test_cleanup_deletes_only_old_published_and_processed() -> None:
    """Очистка удаляет старые опубликованные outbox и processed_events."""
    with closing(psycopg2.connect(DATABASE_URL)) as connection:
        insert_cleanup_rows(connection, outbox_age_days=8, processed_age_days=8)

        counts = moderation_monitor.cleanup_old_rows(connection)

        assert counts == {
            "outbox_cleanup_deleted": 1,
            "processed_events_cleanup_deleted": 1,
        }
        with connection.cursor() as cursor:
            cursor.execute("SELECT event_id FROM outbox ORDER BY event_id")
            outbox_ids = [row[0] for row in cursor.fetchall()]
            cursor.execute("SELECT event_id FROM processed_events ORDER BY event_id")
            processed_ids = [row[0] for row in cursor.fetchall()]
        assert outbox_ids == ["old_unpublished", "recent_published"]
        assert processed_ids == ["recent_processed"]


@pytest.mark.integration
def test_cleanup_respects_retention_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Сроки хранения задаются переменными окружения."""
    monkeypatch.setenv("OUTBOX_RETENTION_DAYS", "1")
    monkeypatch.setenv("PROCESSED_EVENTS_RETENTION_DAYS", "30")
    with closing(psycopg2.connect(DATABASE_URL)) as connection:
        insert_cleanup_rows(connection, outbox_age_days=2, processed_age_days=2)
        with connection.cursor() as cursor:
            cursor.execute(
                "UPDATE outbox SET published_at = now() - interval '2 days' "
                "WHERE event_id = 'old_published'"
            )
        connection.commit()

        counts = moderation_monitor.cleanup_old_rows(connection)

        assert counts["outbox_cleanup_deleted"] == 1
        assert counts["processed_events_cleanup_deleted"] == 0


@pytest.mark.integration
def test_main_cleans_up_and_reports_counts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Запуск пишет метрики и число удалённых строк, затем снимает блокировку."""
    monkeypatch.setenv("MONITOR_LOG_PATH", str(tmp_path / "monitor.log"))
    monkeypatch.setenv("MONITOR_LOCK_KEY", str(TEST_LOCK_KEY))
    monkeypatch.setattr(moderation_monitor, "setup_logging", lambda: None)
    prepare_queue()
    with closing(psycopg2.connect(DATABASE_URL)) as connection:
        insert_cleanup_rows(connection, outbox_age_days=8, processed_age_days=8)

    moderation_monitor.main()

    entry = read_last_log(tmp_path / "monitor.log")
    assert entry["ok"] is True
    assert entry["outbox_cleanup_deleted"] == 1
    assert entry["processed_events_cleanup_deleted"] == 1
    assert entry["pending_count"] == 1
    assert entry["outbox_unpublished_count"] == 2
    assert entry["alert"] is True
    with closing(psycopg2.connect(DATABASE_URL)) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(%s)", (TEST_LOCK_KEY,))
            assert cursor.fetchone()[0] is True
            cursor.execute("SELECT pg_advisory_unlock(%s)", (TEST_LOCK_KEY,))
        connection.commit()


@pytest.mark.integration
def test_main_skips_when_lock_held(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Второй экземпляр не чистит строки, если advisory-блокировка занята."""
    log_path = tmp_path / "monitor.log"
    monkeypatch.setenv("MONITOR_LOG_PATH", str(log_path))
    monkeypatch.setenv("MONITOR_LOCK_KEY", str(TEST_LOCK_KEY))
    monkeypatch.setattr(moderation_monitor, "setup_logging", lambda: None)
    with closing(psycopg2.connect(DATABASE_URL)) as holder:
        with holder.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(%s)", (TEST_LOCK_KEY,))
            assert cursor.fetchone()[0] is True
        holder.commit()
        try:
            with closing(psycopg2.connect(DATABASE_URL)) as connection:
                insert_cleanup_rows(connection, outbox_age_days=8, processed_age_days=8)
            moderation_monitor.main()
            entry = read_last_log(log_path)
            assert entry["ok"] is True
            assert entry["skipped"] is True
            assert entry["locked"] is True
            with (
                closing(psycopg2.connect(DATABASE_URL)) as connection,
                connection.cursor() as cursor,
            ):
                cursor.execute(
                    "SELECT count(*) FROM outbox WHERE event_id = 'old_published'"
                )
                assert cursor.fetchone()[0] == 1
        finally:
            with holder.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s)", (TEST_LOCK_KEY,))
            holder.commit()


@pytest.mark.integration
def test_main_releases_lock_when_log_write_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ошибка записи строки не оставляет advisory-блокировку занятой."""
    monkeypatch.setenv("MONITOR_LOCK_KEY", str(TEST_LOCK_KEY))
    monkeypatch.setattr(moderation_monitor, "setup_logging", lambda: None)

    def fail_append(_line: str) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(moderation_monitor, "append_line", fail_append)

    with pytest.raises(OSError, match="disk full"):
        moderation_monitor.main()

    with closing(psycopg2.connect(DATABASE_URL)) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(%s)", (TEST_LOCK_KEY,))
            assert cursor.fetchone()[0] is True
            cursor.execute("SELECT pg_advisory_unlock(%s)", (TEST_LOCK_KEY,))
        connection.commit()
