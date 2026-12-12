"""HTTP-слой: предсказание по идентификатору объявления."""

from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, Depends, Query, status
from loguru import logger

from app.core.audit import write_prediction_audit
from app.dependencies import get_simple_prediction_service
from app.services.simple_prediction import SimplePredictionService

router = APIRouter(prefix="/simple_predict", tags=["predict"])


@router.get(
    "",
    response_model=bool,
    status_code=status.HTTP_200_OK,
    summary="Предсказание нарушений по идентификатору объявления",
    response_description="True, если в объявлении ожидаются нарушения",
    responses={
        status.HTTP_400_BAD_REQUEST: {
            "description": "Объявление не найдено или параметр некорректен"
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def simple_predict(
    background: BackgroundTasks,
    item_id: int = Query(ge=1, description="Идентификатор объявления"),
    service: SimplePredictionService = Depends(get_simple_prediction_service),
) -> bool:
    """Обрабатывает запрос предсказания по идентификатору и возвращает признак нарушений."""
    has_violation = await service.predict(item_id)
    background.add_task(write_prediction_audit, item_id, has_violation, "/simple_predict")
    logger.info("simple_predict item_id={} has_violation={}", item_id, has_violation)
    return has_violation
