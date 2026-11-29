"""Бизнес-логика предсказания."""

from __future__ import annotations

from app.exceptions import InvalidListingError
from app.repositories.sellers import SellerRepository
from app.schemas.predict import PredictRequest


def is_violation(verified: bool, images_qty: int) -> bool:
    """Применяет наивное правило: подтверждённый продавец не нарушает,
    неподтверждённый нарушает только при отсутствии изображений.
    """
    if verified:
        return False
    return images_qty == 0


class PredictionService:
    """Предсказывает наличие нарушений в объявлении.

    Наивное правило этапа 0: подтверждённый продавец публикует объявления без
    нарушений, неподтверждённый продавец публикует объявления без нарушений
    только при наличии изображений. Признак подтверждения берётся из запроса
    и дополняется данными репозитория: подтверждённым считается продавец,
    отмеченный хотя бы одним из источников.
    """

    def __init__(self, sellers: SellerRepository) -> None:
        self._sellers = sellers

    async def predict(self, item: PredictRequest) -> bool:
        """Возвращает True, если в объявлении ожидаются нарушения.

        Порядок шагов: проверка смысловых ограничений, определение признака
        подтверждения, применение правила по количеству изображений.
        """
        self._check_text_fields(item)

        verified = item.is_verified_seller or await self._sellers.is_verified(item.seller_id)
        return is_violation(verified, item.images_qty)

    def _check_text_fields(self, item: PredictRequest) -> None:
        """Проверяет ограничения, которые не покрывает схема запроса.

        Схема отсекает пустую строку, строка из пробелов проходит по длине,
        поэтому проверка выполняется в предметной области.
        """
        if not item.name.strip() or not item.description.strip():
            raise InvalidListingError("Название и описание объявления должны содержать символы")
