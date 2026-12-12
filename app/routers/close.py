"""HTTP-слой: закрытие объявления."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, status
from loguru import logger

from app.dependencies import get_closing_service
from app.schemas.items import ClosedItem
from app.services.closing import ClosingService

router = APIRouter(prefix="/close", tags=["items"])


@router.post(
    "",
    response_model=ClosedItem,
    status_code=status.HTTP_200_OK,
    summary="Закрыть объявление",
    responses={
        status.HTTP_400_BAD_REQUEST: {"description": "Параметр item_id некорректен"},
        status.HTTP_404_NOT_FOUND: {"description": "Объявление не найдено"},
        status.HTTP_500_INTERNAL_SERVER_ERROR: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def close_item(
    item_id: int = Query(ge=1, description="Идентификатор объявления"),
    service: ClosingService = Depends(get_closing_service),
) -> ClosedItem:
    """Отмечает объявление закрытым и удаляет результаты предсказаний."""
    await service.close(item_id)
    logger.info("close item_id={}", item_id)
    return ClosedItem(item_id=item_id, is_closed=True)
