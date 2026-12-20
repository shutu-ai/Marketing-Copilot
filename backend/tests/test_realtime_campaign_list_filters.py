"""Realtime campaign list filters and whitelisted sorting."""

from __future__ import annotations

import pytest

import database
from services import realtime_campaign_service


@pytest.fixture()
def isolated_db(tmp_path):
    database.set_database_file(str(tmp_path / "realtime-list-filters.duckdb"))
    database.init_db()
    yield tmp_path


def _create(name: str, status: str, start: str, end: str) -> int:
    conn = database.get_connection()
    return int(conn.execute(
        """INSERT INTO realtime_campaigns(name,status,start_time,end_time)
           VALUES (?,?,?,?) RETURNING id""",
        (name, status, start, end),
    ).fetchone()["id"])


def test_name_keyword_and_status_filter(isolated_db):
    _create("Realtime_A", "not_started", "2026-12-01 09:00:00", "2026-12-10 18:00:00")
    _create("Realtime_B", "in_progress", "2026-12-05 09:00:00", "2026-12-20 18:00:00")
    _create("Other_C", "not_started", "2026-12-02 09:00:00", "2026-12-03 18:00:00")

    result = realtime_campaign_service.list_campaigns(
        name="Realtime", status="in_progress",
    )

    assert result["total"] == 1
    assert result["items"][0]["name"] == "Realtime_B"


def test_start_and_end_date_ranges_are_inclusive(isolated_db):
    _create("A", "not_started", "2026-12-01 09:00:00", "2026-12-10 18:00:00")
    _create("B", "not_started", "2026-12-11 09:00:00", "2026-12-15 18:00:00")

    result = realtime_campaign_service.list_campaigns(
        start_from="2026-12-01", start_to="2026-12-10",
    )
    assert [item["name"] for item in result["items"]] == ["A"]

    result = realtime_campaign_service.list_campaigns(
        end_from="2026-12-15", end_to="2026-12-31",
    )
    assert [item["name"] for item in result["items"]] == ["B"]


def test_sort_by_name_and_whitelist_fallback(isolated_db):
    _create("C_b", "not_started", "2026-12-01 09:00:00", "2026-12-02 18:00:00")
    _create("A_a", "not_started", "2026-12-03 09:00:00", "2026-12-04 18:00:00")
    _create("B_c", "not_started", "2026-12-02 09:00:00", "2026-12-03 18:00:00")

    result = realtime_campaign_service.list_campaigns(sort_by="name", sort_order="asc")
    assert [item["name"] for item in result["items"]] == ["A_a", "B_c", "C_b"]

    # Unknown sort field must fall back to created_at instead of failing.
    result = realtime_campaign_service.list_campaigns(sort_by="drop table", sort_order="asc")
    assert result["total"] == 3
