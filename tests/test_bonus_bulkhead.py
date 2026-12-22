"""Тесты bulkhead и load shedding для вызовов модели."""

from __future__ import annotations

import asyncio

import pytest
from prometheus_client import REGISTRY

from app.exceptions import ModelOverloadedError
from app.services import prediction


def _metric(name: str, labels: dict[str, str] | None = None) -> float:
    value = REGISTRY.get_sample_value(name, labels)
    return value or 0.0


@pytest.mark.asyncio
async def test_model_slot_rejects_with_overloaded_error_and_metrics(monkeypatch) -> None:
    """Занятый единственный слот даёт отказ с Retry-After и растёт в метриках."""
    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "1")
    monkeypatch.setenv("MODEL_QUEUE_TIMEOUT_S", "0.05")
    before_rejected = _metric("model_rejected_total")
    entered = asyncio.Event()

    async def holder() -> None:
        async with prediction.model_slot():
            entered.set()
            await asyncio.sleep(0.3)

    task = asyncio.create_task(holder())
    await entered.wait()
    assert _metric("model_in_flight") == 1.0
    try:
        with pytest.raises(ModelOverloadedError) as exc_info:
            async with prediction.model_slot():
                pass
        assert exc_info.value.status_code == 503
        assert exc_info.value.retry_after == "1"
        assert _metric("model_rejected_total") - before_rejected == 1.0
    finally:
        await task
    assert _metric("model_in_flight") == 0.0


@pytest.mark.asyncio
async def test_evaluate_model_bulkhead_rejects_when_queue_is_full(monkeypatch) -> None:
    """evaluate_model с bulkhead не встаёт в бесконечную очередь."""
    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "1")
    monkeypatch.setenv("MODEL_QUEUE_TIMEOUT_S", "0.05")
    monkeypatch.setenv("MODEL_DELAY_MIN_S", "0")
    monkeypatch.setenv("MODEL_DELAY_MAX_S", "0")
    entered = asyncio.Event()

    async def holder() -> None:
        async with prediction.model_slot():
            entered.set()
            await asyncio.sleep(0.3)

    task = asyncio.create_task(holder())
    await entered.wait()
    try:
        with pytest.raises(ModelOverloadedError):
            await prediction.evaluate_model(True, 0, bulkhead=True)
    finally:
        await task
