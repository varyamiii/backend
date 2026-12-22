"""Бизнес-логика фоновой модерации."""

from __future__ import annotations

from typing import Any

from loguru import logger

from app.exceptions import (
    DataAccessError,
    ItemNotFoundError,
    ModelError,
    NotFoundError,
)
from app.repositories.items import ItemRepository
from app.repositories.moderation import ModerationRepository, ModerationTask
from app.services.simple_prediction import SimplePredictionService

REQUIRED_EVENT_FIELDS = ("event_id", "task_id", "item_id")


class TemporaryModerationError(Exception):
    """Временная ошибка: повтор обработки имеет смысл."""


class PermanentModerationError(Exception):
    """Постоянная ошибка: повтор не поможет, сообщение уходит в DLQ."""


class ModerationService:
    """Ставит задачи модерации и отдаёт их состояние."""

    def __init__(self, items: ItemRepository, moderation: ModerationRepository) -> None:
        self._items = items
        self._moderation = moderation

    async def create_task(self, item_id: int) -> int:
        """Создаёт задачу, если объявление существует.

        Порядок шагов: проверка объявления, создание задачи и события outbox
        в одной транзакции репозитория.
        """
        if await self._items.get_for_prediction(item_id) is None:
            raise NotFoundError(f"Объявление {item_id} не найдено")
        return await self._moderation.create_task(item_id)

    async def get_result(self, task_id: int) -> ModerationTask:
        """Возвращает задачу или поднимает ошибку 404."""
        task = await self._moderation.get(task_id)
        if task is None:
            raise NotFoundError(f"Задача {task_id} не найдена")
        return task


class ModerationProcessor:
    """Обрабатывает одно событие из Kafka.

    Дубли отсекаются отметкой в processed_events, поэтому предсказание для уже
    обработанного события не выполняется повторно. Ошибки делятся на временные
    и постоянные, решение о повторе принимает вызывающая сторона.
    """

    def __init__(
        self,
        prediction: SimplePredictionService,
        moderation: ModerationRepository,
    ) -> None:
        self._prediction = prediction
        self._moderation = moderation

    async def process(self, event: dict[str, Any]) -> bool:
        """Возвращает True, если результат сохранён, и False для дубля."""
        if "event_id" not in event:
            missing = [name for name in REQUIRED_EVENT_FIELDS if name not in event]
            raise PermanentModerationError(f"В событии нет полей: {', '.join(missing)}")
        event_id = str(event["event_id"])
        try:
            processed = await self._moderation.is_processed(event_id)
        except DataAccessError as exc:
            raise TemporaryModerationError(str(exc) or exc.detail) from exc
        if processed:
            logger.info("Событие {} уже обработано, предсказание пропущено", event_id)
            return False

        missing = [name for name in REQUIRED_EVENT_FIELDS if name not in event]
        if missing:
            raise PermanentModerationError(f"В событии нет полей: {', '.join(missing)}")
        try:
            task_id = int(event["task_id"])
            item_id = int(event["item_id"])
        except (TypeError, ValueError) as exc:
            raise PermanentModerationError(f"Некорректное событие: {exc}") from exc

        try:
            is_violation = await self._prediction.predict(item_id)
        except ItemNotFoundError as exc:
            raise PermanentModerationError(str(exc)) from exc
        except (DataAccessError, ModelError) as exc:
            raise TemporaryModerationError(str(exc) or exc.detail) from exc

        try:
            saved = await self._moderation.save_result(event_id, task_id, is_violation)
        except DataAccessError as exc:
            raise TemporaryModerationError(str(exc) or exc.detail) from exc
        if not saved:
            logger.info("Событие {} отмечено параллельно, результат пропущен", event_id)
        return saved

    async def mark_failed(
        self,
        task_id: int | None,
        error_message: str,
        *,
        event_id: str | None = None,
    ) -> bool:
        """Переводит задачу в failed и отмечает событие обработанным."""
        if event_id is None:
            return await self._moderation.mark_failed(task_id, error_message)
        return await self._moderation.mark_failed(
            task_id, error_message, event_id=event_id
        )

    async def e2e_seconds(self, task_id: int) -> float | None:
        """Возвращает время от создания задачи до сохранения результата."""
        return await self._moderation.task_e2e_seconds(task_id)
