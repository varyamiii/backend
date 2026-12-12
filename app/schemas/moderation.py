"""Схемы асинхронной модерации."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict

from app.schemas.predict import ItemId


class AsyncPredictRequest(BaseModel):
    """Тело запроса на постановку задачи модерации."""

    model_config = ConfigDict(extra="forbid")

    item_id: ItemId


class ModerationTaskCreated(BaseModel):
    """Ответ на постановку задачи: идентификатор и начальный статус."""

    task_id: int
    status: str


class ModerationResultResponse(BaseModel):
    """Текущее состояние задачи модерации."""

    task_id: int
    status: str
    is_violation: bool | None
    error_message: str | None
