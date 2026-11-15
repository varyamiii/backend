"""Схемы входных данных и контракт HTTP-слоя."""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

SellerId = Annotated[int, Field(gt=0, description="Идентификатор продавца")]
ItemId = Annotated[int, Field(gt=0, description="Идентификатор объявления")]
CategoryId = Annotated[int, Field(gt=0, description="Идентификатор категории")]
ImagesQty = Annotated[int, Field(ge=0, description="Количество изображений объявления")]


class PredictRequest(BaseModel):
    """Данные объявления, по которым строится предсказание.

    Лишние поля запрещены, чтобы опечатка в имени аргумента не проходила
    молча и не превращалась в дефолтное значение.
    """

    model_config = ConfigDict(extra="forbid")

    seller_id: SellerId
    is_verified_seller: bool = Field(description="Признак подтверждённого продавца")
    item_id: ItemId
    name: Annotated[str, Field(min_length=1, max_length=200, description="Название объявления")]
    description: Annotated[
        str, Field(min_length=1, max_length=5000, description="Описание объявления")
    ]
    category: CategoryId
    images_qty: ImagesQty
