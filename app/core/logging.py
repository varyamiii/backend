"""Настройка структурированного JSON-логирования."""

from __future__ import annotations

import json
import sys
import traceback
from pathlib import Path
from typing import Any

from loguru import logger

from app.core.tracing import current_trace_id
from app.settings import log_level as configured_log_level
from app.settings import process_name

_LOG_DIR = Path("logs")
_file_stream: Any = None


def _log_path() -> Path:
    return _LOG_DIR / f"{process_name()}.log"


def _log_entry(record: Any) -> str:
    payload = {
        "time": record["time"].isoformat(),
        "level": record["level"].name,
        "logger": record["name"],
        "function": record["function"],
        "line": record["line"],
        "process": record["process"].id,
        "message": record["message"],
        "trace_id": record["extra"].get("trace_id") or current_trace_id() or "-",
    }
    exception = record["exception"]
    if exception is not None:
        payload["exception"] = "".join(
            traceback.format_exception(exception.type, exception.value, exception.traceback)
        )
    return json.dumps(payload, ensure_ascii=False, default=str)


def _stdout_sink(message: Any) -> None:
    sys.stdout.write(_log_entry(message.record) + "\n")
    sys.stdout.flush()


def _file_sink(message: Any) -> None:
    global _file_stream
    if _file_stream is None:
        path = _log_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        _file_stream = path.open("a", encoding="utf-8", buffering=1)
    _file_stream.write(_log_entry(message.record) + "\n")


def _patch(record: Any) -> None:
    record["extra"]["trace_id"] = current_trace_id() or "-"


def setup_logging(level: str | None = None) -> None:
    """Настраивает JSON-логи loguru в консоль и в файл logs/<PROCESS_NAME>.log."""
    log_level = (level or configured_log_level()).upper()

    global _file_stream
    logger.remove()
    if _file_stream is not None:
        _file_stream.close()
        _file_stream = None
    logger.configure(patcher=_patch)
    logger.add(_stdout_sink, level=log_level)
    logger.add(_file_sink, level="DEBUG")
