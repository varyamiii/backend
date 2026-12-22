"""Тесты сквозного trace_id: заголовок, outbox, Kafka headers, воркер."""

from __future__ import annotations

import json
import uuid
from typing import Any

import asyncpg
import pytest
from fastapi.testclient import TestClient

from app.core.tracing import current_trace_id, set_trace_id
from app.repositories.moderation import PostgresModerationRepository
from jobs import moderation_worker as worker
from tests.conftest import ItemFactory, UserFactory


@pytest.mark.integration
async def test_async_predict_stores_trace_id_from_request_header(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    pool: asyncpg.Pool,
) -> None:
    """X-Request-ID из запроса возвращается в ответе и сохраняется в outbox."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)

    response = client.post(
        "/async_predict",
        json={"item_id": item.id},
        headers={"X-Request-ID": "trace-abc-123"},
    )

    assert response.status_code == 200
    assert response.headers["X-Request-ID"] == "trace-abc-123"
    trace_id = await pool.fetchval("SELECT trace_id FROM outbox")
    assert trace_id == "trace-abc-123"


@pytest.mark.integration
async def test_async_predict_generates_trace_id_without_header(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    pool: asyncpg.Pool,
) -> None:
    """Без заголовка trace_id генерируется, возвращается и равен строке outbox."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)

    response = client.post("/async_predict", json={"item_id": item.id})

    trace_id = response.headers["X-Request-ID"]
    assert uuid.UUID(trace_id)
    assert await pool.fetchval("SELECT trace_id FROM outbox") == trace_id


@pytest.mark.integration
async def test_relay_sends_trace_id_as_kafka_header(
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
) -> None:
    """Relay передаёт trace_id из outbox заголовком Kafka."""
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id)
    repository = PostgresModerationRepository(pool)
    token = set_trace_id("trace-relay-1")
    try:
        await repository.create_task(item.id)
    finally:
        from app.core.tracing import reset_trace_id

        reset_trace_id(token)

    class HeaderPublisher:
        def __init__(self) -> None:
            self.headers: list[tuple[str, bytes]] | None = None

        async def send_and_wait(
            self,
            topic: str,
            key: bytes,
            value: bytes,
            headers: list[tuple[str, bytes]] | None = None,
        ) -> None:
            self.headers = headers

    publisher = HeaderPublisher()
    await repository.publish_unpublished(publisher)

    assert publisher.headers == [("trace_id", b"trace-relay-1")]


@pytest.mark.asyncio
async def test_worker_sets_trace_id_from_kafka_headers() -> None:
    """Воркер подхватывает trace_id из заголовков Kafka на время обработки."""
    seen: list[str | None] = []

    class Processor:
        async def process(self, event: dict[str, Any]) -> bool:
            seen.append(current_trace_id())
            return True

        async def e2e_seconds(self, task_id: int) -> float | None:
            seen.append(current_trace_id())
            return 0.1

    class Publisher:
        async def send_and_wait(self, topic: str, key: bytes, value: bytes) -> None:
            pass

    raw = json.dumps({"event_id": "e1", "task_id": 1, "item_id": 1}).encode()
    await worker.handle_message(
        Processor(),  # type: ignore[arg-type]
        Publisher(),  # type: ignore[arg-type]
        raw,
        key=b"1",
        topic="moderation.requests",
        partition=0,
        offset=0,
        headers=[("trace_id", b"trace-worker-1")],
    )

    assert seen == ["trace-worker-1", "trace-worker-1"]
    assert current_trace_id() is None
