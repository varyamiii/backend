"""Аудит решений модерации."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path

from loguru import logger

DEFAULT_AUDIT_LOG_PATH = "logs/predictions.jsonl"


def write_prediction_audit(item_id: int, is_violation: bool, endpoint: str) -> None:
    """Дописывает строку аудита в JSONL.

    Запускается как фоновая задача после ответа клиенту, поэтому ошибка записи
    только логируется и на ответ не влияет.
    """
    path = Path(os.getenv("AUDIT_LOG_PATH", DEFAULT_AUDIT_LOG_PATH))
    entry = {
        "timestamp": datetime.now(UTC).isoformat(),
        "item_id": item_id,
        "is_violation": is_violation,
        "endpoint": endpoint,
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as file:
            file.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError as exc:
        logger.error("Не удалось записать аудит в {}: {}", path, exc)
