"""Метрики воркера и relay для Prometheus."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

MODERATION_MESSAGES_TOTAL = Counter(
    "moderation_messages_total",
    "Обработанные воркером сообщения по статусу",
    ["status"],
)
MODERATION_RETRIES_TOTAL = Counter(
    "moderation_retries_total",
    "Повторы обработки сообщений после временной ошибки",
)
MODERATION_DLQ_TOTAL = Counter(
    "moderation_dlq_total",
    "Сообщения, отправленные в DLQ",
)
# Задержка сценария включает модель до 6 секунд, ретраи с backoff до 30 секунд
# и ожидание в очереди, поэтому границы от 100 мс до 5 минут.
MODERATION_TASK_E2E_SECONDS = Histogram(
    "moderation_task_e2e_seconds",
    "Время от создания задачи до сохранения результата",
    buckets=(0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 8.0, 15.0, 30.0, 60.0, 120.0, 300.0),
)
OUTBOX_UNPUBLISHED = Gauge(
    "outbox_unpublished",
    "Число неотправленных строк outbox",
)
OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS = Gauge(
    "outbox_oldest_unpublished_age_seconds",
    "Возраст самой старой неотправленной строки outbox в секундах",
)
