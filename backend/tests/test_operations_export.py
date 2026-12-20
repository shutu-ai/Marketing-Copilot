from __future__ import annotations

import pytest
from fastapi import HTTPException


def test_task_export_surfaces_unavailable_sidecar_as_503(monkeypatch):
    from routers import operations
    from services import vnext_service

    def unavailable(*args, **kwargs):
        raise vnext_service.TaskIndexUnavailable("vnext_task_index_unavailable")

    monkeypatch.setattr(operations.vnext_service, "export_tasks", unavailable)

    with pytest.raises(HTTPException) as error:
        operations.export_report("tasks")

    assert error.value.status_code == 503
    assert error.value.headers["Retry-After"] == "30"
    assert error.value.detail == {
        "code": "VNEXT_TASK_INDEX_UNAVAILABLE",
        "reason": "vnext_task_index_unavailable",
        "message": "VNext task index is unavailable; rebuild it offline before retrying",
    }


def test_task_export_passes_filters_to_vnext(monkeypatch):
    from routers import operations

    captured: dict = {}

    def fake_export_tasks(**kwargs):
        captured.update(kwargs)
        return []

    monkeypatch.setattr(operations.vnext_service, "export_tasks", fake_export_tasks)

    operations.export_report(
        "tasks", campaign_type="batch", campaign_id=3, business_day="2026-12-20",
    )

    assert captured == {
        "campaign_type": "batch",
        "campaign_id": 3,
        "business_day": "2026-12-20",
    }


def test_files_export_applies_filters(monkeypatch):
    from routers import operations

    captured: dict = {}

    def fake_read_transaction(fn, operation=""):
        captured["operation"] = operation

        class FakeCursor:
            def fetchall(self):
                return []

        class FakeConn:
            def execute(self, query, params):
                captured["query"] = query
                captured["params"] = params
                return FakeCursor()

        fn(FakeConn())
        return []

    monkeypatch.setattr(operations, "read_transaction", fake_read_transaction)

    operations._export_rows(
        "files", campaign_type="realtime", campaign_id=2, business_day="2026-12-20",
    )

    assert captured["operation"] == "operations.export.files"
    assert ("WHERE campaign_type=? AND campaign_id=?"
            " AND CAST(detected_at AS DATE)=CAST(? AS DATE)") in captured["query"]
    assert captured["params"] == ["realtime", 2, "2026-12-20"]
