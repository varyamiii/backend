"""Аудит решений модерации."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from loguru import logger

from app.core.tracing import current_trace_id
from app.settings import audit_log_path


@dataclass(frozen=True, slots=True)
class ModerationAuditRecord:
    """Поля строки аудита результата задачи модерации."""

    task_id: int
    item_id: int
    status: str
    is_violation: bool | None
    error_message: str | None
    trace_id: str | None = None


def _append_entry(entry: dict[str, Any]) -> None:
    """Дописывает строку в JSONL, ошибку записи только логирует."""
    path = audit_log_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as file:
            file.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError as exc:
        logger.error("Не удалось записать аудит в {}: {}", path, exc)


def write_prediction_audit(item_id: int, is_violation: bool, endpoint: str) -> None:
    """Дописывает строку аудита предсказания в JSONL.

    Запускается как фоновая задача после ответа клиенту, поэтому ошибка записи
    только логируется и на ответ не влияет.
    """
    _append_entry(
        {
            "timestamp": datetime.now(UTC).isoformat(),
            "item_id": item_id,
            "is_violation": is_violation,
            "endpoint": endpoint,
        }
    )


def write_moderation_audit(record: ModerationAuditRecord, endpoint: str) -> None:
    """Дописывает строку аудита терминальной задачи модерации в JSONL.

    Запускается как фоновая задача после ответа клиенту, ошибка записи только
    логируется и на ответ не влияет.
    """
    _append_entry(
        {
            "timestamp": datetime.now(UTC).isoformat(),
            "task_id": record.task_id,
            "item_id": record.item_id,
            "status": record.status,
            "is_violation": record.is_violation,
            "error_message": record.error_message,
            "trace_id": record.trace_id or current_trace_id() or "-",
            "endpoint": endpoint,
        }
    )
