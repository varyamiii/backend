"""HTTP-слой: асинхронная модерация."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Path, status
from loguru import logger

from app.dependencies import get_moderation_service
from app.schemas.moderation import (
    AsyncPredictRequest,
    ModerationResultResponse,
    ModerationTaskCreated,
)
from app.services.moderation import ModerationService

router = APIRouter(tags=["moderation"])


@router.post(
    "/async_predict",
    response_model=ModerationTaskCreated,
    status_code=status.HTTP_200_OK,
    summary="Поставить задачу модерации в очередь",
    responses={
        status.HTTP_400_BAD_REQUEST: {"description": "Параметры запроса не прошли валидацию"},
        status.HTTP_404_NOT_FOUND: {"description": "Объявление не найдено"},
        status.HTTP_500_INTERNAL_SERVER_ERROR: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def async_predict(
    payload: AsyncPredictRequest,
    service: ModerationService = Depends(get_moderation_service),
) -> ModerationTaskCreated:
    """Создаёт задачу и событие outbox, не обращаясь к Kafka и не ожидая предсказания."""
    task_id = await service.create_task(payload.item_id)
    logger.info("async_predict item_id={} task_id={}", payload.item_id, task_id)
    return ModerationTaskCreated(task_id=task_id, status="pending")


@router.get(
    "/moderation_result/{task_id}",
    response_model=ModerationResultResponse,
    status_code=status.HTTP_200_OK,
    summary="Состояние задачи модерации",
    responses={
        status.HTTP_400_BAD_REQUEST: {"description": "Некорректный идентификатор задачи"},
        status.HTTP_404_NOT_FOUND: {"description": "Задача не найдена"},
    },
)
async def moderation_result(
    task_id: int = Path(ge=1, description="Идентификатор задачи модерации"),
    service: ModerationService = Depends(get_moderation_service),
) -> ModerationResultResponse:
    """Отдаёт статус, результат предсказания и текст ошибки."""
    task = await service.get_result(task_id)
    return ModerationResultResponse(
        task_id=task.id,
        status=task.status,
        is_violation=task.is_violation,
        error_message=task.error_message,
    )
