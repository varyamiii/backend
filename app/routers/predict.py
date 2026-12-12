"""HTTP-слой: обработчики запросов."""

from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, Depends, status
from loguru import logger

from app.core.audit import write_prediction_audit
from app.dependencies import get_prediction_service
from app.schemas.predict import PredictRequest
from app.services.prediction import PredictionService

router = APIRouter(prefix="/predict", tags=["predict"])


@router.post(
    "",
    response_model=bool,
    status_code=status.HTTP_200_OK,
    summary="Предсказание нарушений в объявлении",
    response_description="True, если в объявлении ожидаются нарушения",
    responses={
        status.HTTP_400_BAD_REQUEST: {"description": "Параметры запроса не прошли валидацию"},
        status.HTTP_500_INTERNAL_SERVER_ERROR: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def predict(
    item: PredictRequest,
    background: BackgroundTasks,
    service: PredictionService = Depends(get_prediction_service),
) -> bool:
    """Обрабатывает запрос предсказания и возвращает признак нарушений."""
    has_violation = await service.predict(item)
    background.add_task(write_prediction_audit, item.item_id, has_violation, "/predict")
    logger.info(
        "predict seller_id={} item_id={} has_violation={}",
        item.seller_id,
        item.item_id,
        has_violation,
    )
    return has_violation
