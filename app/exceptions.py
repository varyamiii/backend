"""Ошибки предметной области и их коды ответа."""

from __future__ import annotations


class DomainError(Exception):
    """Базовая ошибка предметной области.

    Поле status_code задаёт код HTTP-ответа: 400 для ошибок входных данных,
    404 для отсутствующих записей, 500 для сбоев сервиса.
    """

    status_code: int = 400
    detail: str = "Некорректные данные запроса"


class InvalidListingError(DomainError):
    """Объявление не проходит проверку предметной области."""

    status_code = 400
    detail = "Объявление заполнено некорректно"


class ItemNotFoundError(DomainError):
    """Объявление с указанным идентификатором отсутствует."""

    status_code = 400
    detail = "Объявление не найдено"


class NotFoundError(DomainError):
    """Запись с указанным идентификатором отсутствует."""

    status_code = 404
    detail = "Запись не найдена"


class DataAccessError(DomainError):
    """Источник данных недоступен."""

    status_code = 500
    detail = "Источник данных недоступен"
