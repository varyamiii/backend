"""Тесты аудита решений модерации."""

from __future__ import annotations

import json
from pathlib import Path

import asyncpg
import pytest
from fastapi.testclient import TestClient

from app.core.audit import ModerationAuditRecord, write_moderation_audit, write_prediction_audit
from tests.conftest import ItemFactory, UserFactory


@pytest.mark.integration
async def test_simple_predict_writes_audit_line(
    client: TestClient,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    tmp_path: Path,
    monkeypatch,
) -> None:
    """После /simple_predict в журнале появляется одна строка аудита."""
    log_path = tmp_path / "predictions.jsonl"
    monkeypatch.setenv("AUDIT_LOG_PATH", str(log_path))
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id, images_qty=2)

    response = client.get("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 200
    lines = log_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert entry["item_id"] == item.id
    assert entry["is_violation"] is False
    assert entry["endpoint"] == "/simple_predict"
    assert entry["timestamp"]


@pytest.mark.integration
def test_predict_writes_audit_line(
    client: TestClient,
    payload: dict[str, object],
    tmp_path: Path,
    monkeypatch,
) -> None:
    """После /predict в журнале появляется запись с именем ручки."""
    log_path = tmp_path / "predictions.jsonl"
    monkeypatch.setenv("AUDIT_LOG_PATH", str(log_path))

    response = client.post("/predict", json=payload)

    assert response.status_code == 200
    entry = json.loads(log_path.read_text(encoding="utf-8").splitlines()[0])
    assert entry["endpoint"] == "/predict"
    assert entry["item_id"] == payload["item_id"]


@pytest.mark.integration
@pytest.mark.parametrize(
    ("status", "is_violation", "error_message"),
    [
        ("completed", True, None),
        ("failed", None, "модель недоступна"),
    ],
)
async def test_moderation_result_writes_audit_line(
    client: TestClient,
    pool: asyncpg.Pool,
    user_factory: UserFactory,
    item_factory: ItemFactory,
    tmp_path: Path,
    monkeypatch,
    status: str,
    is_violation: bool | None,
    error_message: str | None,
) -> None:
    """После терминального статуса задачи в журнале появляется строка аудита."""
    log_path = tmp_path / "moderation.jsonl"
    monkeypatch.setenv("AUDIT_LOG_PATH", str(log_path))
    seller = await user_factory()
    item = await item_factory(seller_id=seller.id, images_qty=2)
    task_id = client.post("/async_predict", json={"item_id": item.id}).json()["task_id"]
    await pool.execute(
        """
        UPDATE moderation_results
        SET status = $2, is_violation = $3, error_message = $4, processed_at = now()
        WHERE id = $1
        """,
        task_id,
        status,
        is_violation,
        error_message,
    )

    response = client.get(
        f"/moderation_result/{task_id}",
        headers={"X-Request-ID": "trace-audit-1"},
    )

    assert response.status_code == 200
    lines = log_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert entry["task_id"] == task_id
    assert entry["item_id"] == item.id
    assert entry["status"] == status
    assert entry["is_violation"] == is_violation
    assert entry["error_message"] == error_message
    assert entry["endpoint"] == "/moderation_result/{task_id}"
    assert entry["trace_id"] == "trace-audit-1"
    assert entry["timestamp"]


def test_audit_failure_does_not_raise(tmp_path: Path, monkeypatch) -> None:
    """Ошибка записи аудита не выходит наружу."""
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    monkeypatch.setenv("AUDIT_LOG_PATH", str(blocker / "predictions.jsonl"))

    write_prediction_audit(1, True, "/predict")

    assert not (blocker / "predictions.jsonl").exists()


def test_moderation_audit_failure_does_not_raise(tmp_path: Path, monkeypatch) -> None:
    """Ошибка записи аудита задачи модерации не выходит наружу."""
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    monkeypatch.setenv("AUDIT_LOG_PATH", str(blocker / "moderation.jsonl"))
    record = ModerationAuditRecord(
        task_id=1,
        item_id=2,
        status="completed",
        is_violation=True,
        error_message=None,
        trace_id="trace-audit-fail",
    )

    write_moderation_audit(record, "/moderation_result/{task_id}")

    assert not (blocker / "moderation.jsonl").exists()
