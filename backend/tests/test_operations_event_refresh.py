"""operations_service.event dedup semantics: refresh unresolved, keep first-seen."""

from __future__ import annotations

import pytest

import database
from services import operations_service


@pytest.fixture()
def isolated_db(tmp_path):
    database.set_database_file(str(tmp_path / "system-events.duckdb"))
    database.init_db()
    yield tmp_path


def _rows():
    conn = database.get_connection()
    return [dict(r) for r in conn.execute(
        "SELECT * FROM system_events WHERE category='vnext_send' AND code='VNEXT_SMSC_REJECTED'"
    ).fetchall()]


def test_unresolved_event_is_refreshed_in_place(isolated_db):
    operations_service.event("vnext_send", "VNEXT_SMSC_REJECTED", "old: 1 (day total: 2)", "warning", {"delta": 1, "day_total": 2})
    first = _rows()
    assert len(first) == 1
    created_at = first[0]["created_at"]

    operations_service.event("vnext_send", "VNEXT_SMSC_REJECTED", "new: 3 (day total: 124)", "warning", {"delta": 3, "day_total": 124})

    rows = _rows()
    assert len(rows) == 1
    assert rows[0]["message"] == "new: 3 (day total: 124)"
    assert rows[0]["context"] == '{"delta": 3, "day_total": 124}'
    assert rows[0]["created_at"] == created_at
    assert rows[0]["resolved"] == 0


def test_identical_content_skips_update(isolated_db):
    operations_service.event("vnext_send", "VNEXT_SMSC_REJECTED", "same", "warning", {"day_total": 5})
    first = _rows()[0]

    operations_service.event("vnext_send", "VNEXT_SMSC_REJECTED", "same", "warning", {"day_total": 5})

    rows = _rows()
    assert len(rows) == 1
    assert rows[0] == first


def test_resolved_event_then_new_occurrence_creates_fresh_row(isolated_db):
    operations_service.event("vnext_send", "VNEXT_SMSC_REJECTED", "first", "warning", {"day_total": 1})
    conn = database.get_connection()
    conn.execute(
        "UPDATE system_events SET resolved=1 WHERE category='vnext_send' AND code='VNEXT_SMSC_REJECTED'"
    )

    operations_service.event("vnext_send", "VNEXT_SMSC_REJECTED", "second", "warning", {"day_total": 9})

    rows = _rows()
    assert len(rows) == 2
    assert {row["resolved"] for row in rows} == {0, 1}
    assert {row["message"] for row in rows} == {"first", "second"}


def test_severity_is_refreshed_alongside_message(isolated_db):
    operations_service.event("vnext_send", "VNEXT_SMSC_REJECTED", "x", "warning", {})
    operations_service.event("vnext_send", "VNEXT_SMSC_REJECTED", "y", "error", {})

    rows = _rows()
    assert len(rows) == 1
    assert rows[0]["severity"] == "error"
