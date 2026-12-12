"""Схемы ручки закрытия объявления."""

from __future__ import annotations

from pydantic import BaseModel


class ClosedItem(BaseModel):
    """Состояние объявления после закрытия."""

    item_id: int
    is_closed: bool
