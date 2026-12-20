"""Batch campaign list filters and whitelisted sorting."""

from __future__ import annotations

import pytest

import database
from services import batch_campaign_service


@pytest.fixture()
def isolated_db(tmp_path):
    database.set_database_file(str(tmp_path / "batch-list-filters.duckdb"))
    database.init_db()
    yield tmp_path


def _create(name: str, status: str, start: str, end: str) -> int:
    conn = database.get_connection()
    return int(conn.execute(
        """INSERT INTO batch_campaigns(name,status,start_time,end_time,campaign_dir)
           VALUES (?,?,?,?,?) RETURNING id""",
        (name, status, start, end, f"dir-{name}"),
    ).fetchone()["id"])


def test_name_keyword_and_status_filter(isolated_db):
    _create("Flash_SMS_A", "not_started", "2026-12-01 09:00:00", "2026-12-10 18:00:00")
    _create("Flash_SMS_B", "completed", "2026-12-05 09:00:00", "2026-12-20 18:00:00")
    _create("Other_C", "not_started", "2026-12-02 09:00:00", "2026-12-03 18:00:00")

    result = batch_campaign_service.list_campaigns(name="Flash_SMS", status="not_started")

    assert result["total"] == 1
    assert result["items"][0]["name"] == "Flash_SMS_A"


def test_start_and_end_date_ranges_are_inclusive(isolated_db):
    _create("A", "not_started", "2026-12-01 09:00:00", "2026-12-10 18:00:00")
    _create("B", "not_started", "2026-12-11 09:00:00", "2026-12-15 18:00:00")

    result = batch_campaign_service.list_campaigns(
        start_from="2026-12-01", start_to="2026-12-10",
    )
    assert [item["name"] for item in result["items"]] == ["A"]

    result = batch_campaign_service.list_campaigns(
        end_from="2026-12-15", end_to="2026-12-31",
    )
    assert [item["name"] for item in result["items"]] == ["B"]


def test_sort_by_name_and_status_with_whitelist_fallback(isolated_db):
    _create("C_b", "not_started", "2026-12-01 09:00:00", "2026-12-02 18:00:00")
    _create("A_a", "completed", "2026-12-03 09:00:00", "2026-12-04 18:00:00")
    _create("B_c", "ended", "2026-12-02 09:00:00", "2026-12-03 18:00:00")

    result = batch_campaign_service.list_campaigns(sort_by="name", sort_order="asc")
    assert [item["name"] for item in result["items"]] == ["A_a", "B_c", "C_b"]

    result = batch_campaign_service.list_campaigns(sort_by="status", sort_order="asc")
    assert [item["status"] for item in result["items"]] == sorted(
        ["not_started", "completed", "ended"]
    )

    # Unknown sort field must fall back to created_at instead of failing.
    result = batch_campaign_service.list_campaigns(sort_by="password; --", sort_order="asc")
    assert result["total"] == 3
