"""Настройка логирования."""

from __future__ import annotations

import os
import sys

from loguru import logger

_LOG_FORMAT = "{time:YYYY-MM-DD HH:mm:ss.SSS} | {level: <8} | {name}:{function}:{line} | {message}"


def setup_logging(level: str | None = None) -> None:
    """Настраивает вывод логов loguru в консоль и в файл.

    В консоль пишутся сообщения уровня не ниже LOG_LEVEL, в файл logs/app.log
    попадают сообщения уровня DEBUG и выше. Файл ограничен по размеру
    и очищается через 7 дней.
    """
    log_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()

    logger.remove()
    logger.add(sys.stdout, level=log_level, format=_LOG_FORMAT)
    logger.add(
        "logs/app.log",
        level="DEBUG",
        format=_LOG_FORMAT,
        rotation="10 MB",
        retention="7 days",
        encoding="utf-8",
    )
