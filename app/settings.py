"""Центральные настройки приложения из переменных окружения.

Каждый геттер читает окружение при вызове, чтобы тесты могли менять
переменные через monkeypatch после импорта модуля. Значения по умолчанию
сохраняют поведение этапов до выноса настроек.
"""

from __future__ import annotations

import os
from pathlib import Path

DEFAULT_LOG_LEVEL = "INFO"
DEFAULT_PROCESS_NAME = "app"
DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
DEFAULT_DB_POOL_TIMEOUT_S = 1.0
DEFAULT_DB_POOL_MIN_SIZE = 1
DEFAULT_DB_POOL_MAX_SIZE = 10
DEFAULT_REDIS_URL = "redis://localhost:6379/0"
DEFAULT_REDIS_CONNECT_TIMEOUT_S = 0.2
DEFAULT_REDIS_SOCKET_TIMEOUT_S = 0.2
DEFAULT_AUDIT_LOG_PATH = "logs/predictions.jsonl"
DEFAULT_MONITOR_LOG_PATH = "logs/moderation_monitor.log"
DEFAULT_MODEL_DELAY_MIN_S = 0.1
DEFAULT_MODEL_DELAY_MAX_S = 6.0
DEFAULT_MODEL_FAILURE_RATE = 0.0
DEFAULT_MODEL_TIMEOUT_S = 3.0
DEFAULT_MODEL_MAX_CONCURRENCY = 10
DEFAULT_MODEL_QUEUE_TIMEOUT_S = 0.5
DEFAULT_KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_KAFKA_GROUP_ID = "moderation-worker"
DEFAULT_KAFKA_REQUESTS_TOPIC = "moderation.requests"
DEFAULT_KAFKA_DLQ_TOPIC = "moderation.requests.dlq"
DEFAULT_WORKER_METRICS_PORT = 8001
DEFAULT_RELAY_METRICS_PORT = 8002
DEFAULT_OUTBOX_RETENTION_DAYS = 7
DEFAULT_PROCESSED_EVENTS_RETENTION_DAYS = 7
DEFAULT_MONITOR_ALERT_AGE_SECONDS = 600
DEFAULT_MONITOR_LOCK_KEY = 5570757340934656513


def _float_env(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def _int_env(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def log_level() -> str:
    """Возвращает уровень логирования консоли."""
    return os.getenv("LOG_LEVEL", DEFAULT_LOG_LEVEL)


def process_name() -> str:
    """Возвращает имя процесса для файла лога logs/<PROCESS_NAME>.log."""
    return os.getenv("PROCESS_NAME", DEFAULT_PROCESS_NAME)


def database_url() -> str:
    """Возвращает строку подключения к PostgreSQL."""
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


def db_pool_timeout_seconds() -> float:
    """Возвращает предел ожидания связи и свободного соединения из пула."""
    return _float_env("DB_POOL_TIMEOUT_S", DEFAULT_DB_POOL_TIMEOUT_S)


def db_pool_min_size() -> int:
    """Возвращает минимальный размер пула PostgreSQL."""
    return _int_env("DB_POOL_MIN_SIZE", DEFAULT_DB_POOL_MIN_SIZE)


def db_pool_max_size() -> int:
    """Возвращает максимальный размер пула PostgreSQL."""
    return _int_env("DB_POOL_MAX_SIZE", DEFAULT_DB_POOL_MAX_SIZE)


def redis_url() -> str:
    """Возвращает строку подключения к Redis."""
    return os.getenv("REDIS_URL", DEFAULT_REDIS_URL)


def redis_connect_timeout_seconds() -> float:
    """Возвращает таймаут подключения к Redis."""
    return _float_env("REDIS_CONNECT_TIMEOUT_S", DEFAULT_REDIS_CONNECT_TIMEOUT_S)


def redis_socket_timeout_seconds() -> float:
    """Возвращает таймаут операций сокета Redis."""
    return _float_env("REDIS_SOCKET_TIMEOUT_S", DEFAULT_REDIS_SOCKET_TIMEOUT_S)


def audit_log_path() -> Path:
    """Возвращает путь журнала аудита решений."""
    return Path(os.getenv("AUDIT_LOG_PATH", DEFAULT_AUDIT_LOG_PATH))


def monitor_log_path() -> Path:
    """Возвращает путь журнала монитора очереди."""
    return Path(os.getenv("MONITOR_LOG_PATH", DEFAULT_MONITOR_LOG_PATH))


def model_delay_min_seconds() -> float:
    """Возвращает нижнюю границу паузы модели."""
    return _float_env("MODEL_DELAY_MIN_S", DEFAULT_MODEL_DELAY_MIN_S)


def model_delay_max_seconds() -> float:
    """Возвращает верхнюю границу паузы модели."""
    return _float_env("MODEL_DELAY_MAX_S", DEFAULT_MODEL_DELAY_MAX_S)


def model_failure_rate() -> float:
    """Возвращает долю вызовов модели, падающих ошибкой."""
    return _float_env("MODEL_FAILURE_RATE", DEFAULT_MODEL_FAILURE_RATE)


def model_timeout_seconds() -> float:
    """Возвращает таймаут вызова модели."""
    return _float_env("MODEL_TIMEOUT_S", DEFAULT_MODEL_TIMEOUT_S)


def model_max_concurrency() -> int:
    """Возвращает число одновременных слотов модели в bulkhead."""
    return _int_env("MODEL_MAX_CONCURRENCY", DEFAULT_MODEL_MAX_CONCURRENCY)


def model_queue_timeout_seconds() -> float:
    """Возвращает ожидание свободного слота модели до отказа 503."""
    return _float_env("MODEL_QUEUE_TIMEOUT_S", DEFAULT_MODEL_QUEUE_TIMEOUT_S)


def kafka_bootstrap_servers() -> str:
    """Возвращает адрес брокера Kafka."""
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP_SERVERS)


def kafka_group_id() -> str:
    """Возвращает идентификатор группы потребителя Kafka."""
    return os.getenv("KAFKA_GROUP_ID", DEFAULT_KAFKA_GROUP_ID)


def kafka_requests_topic() -> str:
    """Возвращает топик запросов модерации."""
    return os.getenv("KAFKA_REQUESTS_TOPIC", DEFAULT_KAFKA_REQUESTS_TOPIC)


def kafka_dlq_topic() -> str:
    """Возвращает топик недоставленных сообщений модерации."""
    return os.getenv("KAFKA_DLQ_TOPIC", DEFAULT_KAFKA_DLQ_TOPIC)


def worker_metrics_port() -> int:
    """Возвращает порт метрик воркера."""
    return _int_env("WORKER_METRICS_PORT", DEFAULT_WORKER_METRICS_PORT)


def relay_metrics_port() -> int:
    """Возвращает порт метрик relay."""
    return _int_env("RELAY_METRICS_PORT", DEFAULT_RELAY_METRICS_PORT)


def outbox_retention_days() -> int:
    """Возвращает срок хранения опубликованных строк outbox в днях."""
    return _int_env("OUTBOX_RETENTION_DAYS", DEFAULT_OUTBOX_RETENTION_DAYS)


def processed_events_retention_days() -> int:
    """Возвращает срок хранения отметок processed_events в днях."""
    return _int_env(
        "PROCESSED_EVENTS_RETENTION_DAYS", DEFAULT_PROCESSED_EVENTS_RETENTION_DAYS
    )


def monitor_alert_age_seconds() -> int:
    """Возвращает возраст задачи в pending для флага тревоги монитора."""
    return _int_env("MONITOR_ALERT_AGE_SECONDS", DEFAULT_MONITOR_ALERT_AGE_SECONDS)


def monitor_lock_key() -> int:
    """Возвращает 64-битный ключ сессионной advisory-блокировки монитора."""
    return _int_env("MONITOR_LOCK_KEY", DEFAULT_MONITOR_LOCK_KEY)
