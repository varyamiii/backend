"""Юнит-тесты центральных настроек."""

from __future__ import annotations

from pathlib import Path

import pytest

from app import settings

DEFAULTS = [
    ("LOG_LEVEL", settings.log_level, "INFO"),
    ("PROCESS_NAME", settings.process_name, "app"),
    ("DATABASE_URL", settings.database_url, "postgresql://postgres:postgres@localhost:5435/hw"),
    ("DB_POOL_TIMEOUT_S", settings.db_pool_timeout_seconds, 1.0),
    ("DB_POOL_MIN_SIZE", settings.db_pool_min_size, 1),
    ("DB_POOL_MAX_SIZE", settings.db_pool_max_size, 10),
    ("REDIS_URL", settings.redis_url, "redis://localhost:6379/0"),
    ("REDIS_CONNECT_TIMEOUT_S", settings.redis_connect_timeout_seconds, 0.2),
    ("REDIS_SOCKET_TIMEOUT_S", settings.redis_socket_timeout_seconds, 0.2),
    ("AUDIT_LOG_PATH", settings.audit_log_path, Path("logs/predictions.jsonl")),
    ("MONITOR_LOG_PATH", settings.monitor_log_path, Path("logs/moderation_monitor.log")),
    ("MODEL_DELAY_MIN_S", settings.model_delay_min_seconds, 0.1),
    ("MODEL_DELAY_MAX_S", settings.model_delay_max_seconds, 6.0),
    ("MODEL_FAILURE_RATE", settings.model_failure_rate, 0.0),
    ("MODEL_TIMEOUT_S", settings.model_timeout_seconds, 3.0),
    ("MODEL_MAX_CONCURRENCY", settings.model_max_concurrency, 10),
    ("MODEL_QUEUE_TIMEOUT_S", settings.model_queue_timeout_seconds, 0.5),
    ("KAFKA_BOOTSTRAP_SERVERS", settings.kafka_bootstrap_servers, "localhost:9092"),
    ("KAFKA_GROUP_ID", settings.kafka_group_id, "moderation-worker"),
    ("KAFKA_REQUESTS_TOPIC", settings.kafka_requests_topic, "moderation.requests"),
    ("KAFKA_DLQ_TOPIC", settings.kafka_dlq_topic, "moderation.requests.dlq"),
    ("WORKER_METRICS_PORT", settings.worker_metrics_port, 8001),
    ("RELAY_METRICS_PORT", settings.relay_metrics_port, 8002),
    ("OUTBOX_RETENTION_DAYS", settings.outbox_retention_days, 7),
    ("PROCESSED_EVENTS_RETENTION_DAYS", settings.processed_events_retention_days, 7),
    ("MONITOR_ALERT_AGE_SECONDS", settings.monitor_alert_age_seconds, 600),
]


def test_settings_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    """Без переменных окружения геттеры возвращают прежние значения по умолчанию."""
    for name, _, _ in DEFAULTS:
        monkeypatch.delenv(name, raising=False)

    for name, getter, expected in DEFAULTS:
        assert getter() == expected, name


def test_settings_read_environment_at_call_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """Геттеры читают окружение при вызове, а не при импорте модуля."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://example:5432/other")
    monkeypatch.setenv("DB_POOL_MAX_SIZE", "3")
    monkeypatch.setenv("REDIS_SOCKET_TIMEOUT_S", "0.7")
    monkeypatch.setenv("PROCESS_NAME", "worker")
    monkeypatch.setenv("KAFKA_REQUESTS_TOPIC", "custom.requests")
    monkeypatch.setenv("OUTBOX_RETENTION_DAYS", "14")

    assert settings.database_url() == "postgresql://example:5432/other"
    assert settings.db_pool_max_size() == 3
    assert settings.redis_socket_timeout_seconds() == 0.7
    assert settings.process_name() == "worker"
    assert settings.kafka_requests_topic() == "custom.requests"
    assert settings.outbox_retention_days() == 14
