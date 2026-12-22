"""Бизнес-логика предсказания."""

from __future__ import annotations

import asyncio
import os
import random
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from weakref import WeakKeyDictionary

from loguru import logger

from app.core.metrics import (
    MODEL_IN_FLIGHT,
    MODEL_PREDICTION_DURATION_SECONDS,
    MODEL_PREDICTIONS_TOTAL,
    MODEL_REJECTED_TOTAL,
)
from app.exceptions import InvalidListingError, ModelError, ModelOverloadedError, ModelTimeoutError
from app.repositories.sellers import SellerRepository
from app.schemas.predict import PredictRequest

DEFAULT_MODEL_DELAY_MIN_S = 0.1
DEFAULT_MODEL_DELAY_MAX_S = 6.0
DEFAULT_MODEL_FAILURE_RATE = 0.0
DEFAULT_MODEL_TIMEOUT_S = 3.0
DEFAULT_MODEL_MAX_CONCURRENCY = 10
DEFAULT_MODEL_QUEUE_TIMEOUT_S = 0.5


@dataclass(frozen=True, slots=True)
class ModelSettings:
    """Настройки имитации модели из переменных окружения."""

    delay_min: float
    delay_max: float
    failure_rate: float
    timeout: float


@dataclass(frozen=True, slots=True)
class LimiterSettings:
    """Настройки ограничителя одновременных вызовов модели."""

    max_concurrency: int
    queue_timeout: float


def model_settings() -> ModelSettings:
    """Читает границы задержки, долю отказов и таймаут модели из окружения."""
    return ModelSettings(
        delay_min=float(os.getenv("MODEL_DELAY_MIN_S", DEFAULT_MODEL_DELAY_MIN_S)),
        delay_max=float(os.getenv("MODEL_DELAY_MAX_S", DEFAULT_MODEL_DELAY_MAX_S)),
        failure_rate=float(os.getenv("MODEL_FAILURE_RATE", DEFAULT_MODEL_FAILURE_RATE)),
        timeout=float(os.getenv("MODEL_TIMEOUT_S", DEFAULT_MODEL_TIMEOUT_S)),
    )


def limiter_settings() -> LimiterSettings:
    """Читает лимит слотов и ожидание очереди к модели из окружения."""
    return LimiterSettings(
        max_concurrency=max(
            0, int(os.getenv("MODEL_MAX_CONCURRENCY", str(DEFAULT_MODEL_MAX_CONCURRENCY)))
        ),
        queue_timeout=float(
            os.getenv("MODEL_QUEUE_TIMEOUT_S", str(DEFAULT_MODEL_QUEUE_TIMEOUT_S))
        ),
    )


_semaphores: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Semaphore]] = (
    WeakKeyDictionary()
)


def _semaphore_for(limit: int) -> asyncio.Semaphore:
    """Возвращает семафор на текущий цикл событий, чтобы тесты с разными циклами не делили слоты."""
    loop = asyncio.get_running_loop()
    per_loop = _semaphores.setdefault(loop, {})
    semaphore = per_loop.get(limit)
    if semaphore is None:
        semaphore = asyncio.Semaphore(limit)
        per_loop[limit] = semaphore
    return semaphore


@asynccontextmanager
async def model_slot():
    """Занимает слот модели или отклоняет запрос, если очередь ждёт дольше лимита."""
    settings = limiter_settings()
    semaphore = _semaphore_for(settings.max_concurrency)
    try:
        if settings.queue_timeout <= 0:
            if semaphore.locked():
                raise TimeoutError
            await semaphore.acquire()
        else:
            async with asyncio.timeout(settings.queue_timeout):
                await semaphore.acquire()
    except TimeoutError as exc:
        MODEL_REJECTED_TOTAL.inc()
        logger.warning("Очередь к модели переполнена, запрос отклонён")
        raise ModelOverloadedError() from exc
    MODEL_IN_FLIGHT.inc()
    try:
        yield
    finally:
        MODEL_IN_FLIGHT.dec()
        semaphore.release()


def is_violation(verified: bool, images_qty: int) -> bool:
    """Применяет наивное правило: подтверждённый продавец не нарушает,
    неподтверждённый нарушает только при отсутствии изображений.
    """
    if verified:
        return False
    return images_qty == 0


async def _simulate_model(settings: ModelSettings, verified: bool, images_qty: int) -> bool:
    """Имитирует модель: случайный отказ, случайная пауза, затем правило."""
    if settings.failure_rate > 0 and random.random() < settings.failure_rate:
        raise ModelError()
    if settings.delay_max > 0:
        high = settings.delay_max
        low = min(max(0.0, settings.delay_min), high)
        await asyncio.sleep(random.uniform(low, high))
    return is_violation(verified, images_qty)


async def _evaluate_model(verified: bool, images_qty: int) -> bool:
    """Вызывает модель с таймаутом, учётом исхода и длительности."""
    settings = model_settings()
    started_at = time.perf_counter()
    try:
        async with asyncio.timeout(settings.timeout):
            result = await _simulate_model(settings, verified, images_qty)
    except TimeoutError as exc:
        MODEL_PREDICTIONS_TOTAL.labels(result="timeout").inc()
        raise ModelTimeoutError() from exc
    except ModelError:
        MODEL_PREDICTIONS_TOTAL.labels(result="error").inc()
        raise
    finally:
        MODEL_PREDICTION_DURATION_SECONDS.observe(time.perf_counter() - started_at)
    MODEL_PREDICTIONS_TOTAL.labels(result="violation" if result else "ok").inc()
    return result


async def evaluate_model(
    verified: bool,
    images_qty: int,
    *,
    bulkhead: bool = False,
) -> bool:
    """Вызывает модель с таймаутом и при bulkhead=True ограничивает число вызовов.

    Таймаут превращается в ModelTimeoutError с кодом 503. Исходы violation, ok,
    error и timeout попадают в model_predictions_total, длительность каждого
    вызова в model_prediction_duration_seconds. При переполнении очереди к
    модели запрос получает ModelOverloadedError с Retry-After.
    """
    if not bulkhead:
        return await _evaluate_model(verified, images_qty)
    async with model_slot():
        return await _evaluate_model(verified, images_qty)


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
        подтверждения, захват слота модели и вызов с таймаутом и метриками.
        """
        self._check_text_fields(item)
        verified = item.is_verified_seller or await self._sellers.is_verified(item.seller_id)
        return await evaluate_model(verified, item.images_qty, bulkhead=True)

    def _check_text_fields(self, item: PredictRequest) -> None:
        """Проверяет ограничения, которые не покрывает схема запроса.

        Схема отсекает пустую строку, строка из пробелов проходит по длине,
        поэтому проверка выполняется в предметной области.
        """
        if not item.name.strip() or not item.description.strip():
            raise InvalidListingError("Название и описание объявления должны содержать символы")
