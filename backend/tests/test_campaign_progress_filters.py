"""Operations progress list filters and sorting."""

from __future__ import annotations

import pytest

import database
from services import p1_service


@pytest.fixture()
def isolated_db(tmp_path):
    database.set_database_file(str(tmp_path / "progress-filters.duckdb"))
    database.init_db()
    yield tmp_path


def _batch(name: str, status: str) -> int:
    conn = database.get_connection()
    return int(conn.execute(
        "INSERT INTO batch_campaigns(name,status,campaign_dir) VALUES (?,?,?) RETURNING id",
        (name, status, f"dir-{name}"),
    ).fetchone()["id"])


def _realtime(name: str, status: str) -> int:
    conn = database.get_connection()
    return int(conn.execute(
        "INSERT INTO realtime_campaigns(name,status) VALUES (?,?) RETURNING id",
        (name, status),
    ).fetchone()["id"])


def test_type_name_status_filters(isolated_db):
    _batch("Flash_A", "not_started")
    _batch("Flash_B", "completed")
    _realtime("Realtime_C", "in_progress")

    result = p1_service.list_campaign_progress(campaign_type="batch", name="Flash", status="not_started")
    assert result["total"] == 1
    assert result["items"][0]["name"] == "Flash_A"
    assert result["items"][0]["campaign_type"] == "batch"

    result = p1_service.list_campaign_progress(campaign_type="realtime")
    assert result["total"] == 1
    assert result["items"][0]["name"] == "Realtime_C"


def test_sort_by_name_and_sent_total_fallback(isolated_db):
    _batch("C_b", "not_started")
    _batch("A_a", "not_started")
    _realtime("B_c", "not_started")

    result = p1_service.list_campaign_progress(sort_by="name", sort_order="asc")
    assert [item["name"] for item in result["items"]] == ["A_a", "B_c", "C_b"]

    # sent_total sorting works in legacy mode too (totals are zero; the
    # created_at tiebreak keeps a stable order) and must not fail.
    result = p1_service.list_campaign_progress(sort_by="sent_total", sort_order="desc")
    assert result["total"] == 3
    assert {item["name"] for item in result["items"]} == {"C_b", "A_a", "B_c"}
