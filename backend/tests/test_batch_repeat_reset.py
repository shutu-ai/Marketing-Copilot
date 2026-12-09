from datetime import datetime, timedelta
from pathlib import Path
import shutil
import uuid

import pytest

import database
from services import batch_campaign_service, sms_task_service


@pytest.fixture()
def isolated_db():
    base = Path(__file__).resolve().parents[2] / ".pytest-data" / uuid.uuid4().hex
    base.mkdir(parents=True, exist_ok=True)
    database.set_database_file(str(base / "batch-repeat.duckdb"))
    database.init_db()
    sms_task_service.invalidate_campaign_cache()
    sms_task_service.invalidate_template_cache()
    yield base
    sms_task_service.invalidate_campaign_cache()
    sms_task_service.invalidate_template_cache()
    shutil.rmtree(base, ignore_errors=True)


def _add_repeat_campaign(name: str) -> int:
    now = datetime.now()
    _name, tz = sms_task_service.business_timezone()
    today_js = (datetime.now(tz).weekday() + 1) % 7
    conn = database.get_connection()
    campaign_id = int(conn.execute(
        """INSERT INTO batch_campaigns
             (name, status, start_time, end_time, send_start_time, send_end_time,
              send_days, repeat_enabled)
           VALUES (?, 'in_progress', ?, ?, '00:00', '23:59', ?, TRUE)
           RETURNING id""",
        (name, (now - timedelta(days=1)).isoformat(timespec="seconds"),
         (now + timedelta(days=1)).isoformat(timespec="seconds"), str([today_js])),
    ).fetchone()["id"])
    manifest_id = int(conn.execute(
        """INSERT INTO batch_campaign_manifests(campaign_id,status)
           VALUES (?,'ready') RETURNING id""",
        (campaign_id,),
    ).fetchone()["id"])
    conn.execute(
        "UPDATE batch_campaigns SET active_manifest_id=? WHERE id=?",
        (manifest_id, campaign_id),
    )
    for index in range(2):
        conn.execute(
            """INSERT INTO batch_campaign_batches(campaign_id,manifest_id,batch_index,status)
               VALUES (?,?,?,'sent')""",
            (campaign_id, manifest_id, index),
        )
    conn.commit()
    conn.close()
    return campaign_id


def test_repeat_reset_requeues_once_per_day(isolated_db):
    campaign_id = _add_repeat_campaign("repeat-once")
    campaign = batch_campaign_service.get_one(campaign_id)

    assert batch_campaign_service._maybe_repeat_reset(campaign) is True

    conn = database.get_connection()
    try:
        statuses = [row["status"] for row in conn.execute(
            "SELECT status FROM batch_campaign_batches WHERE campaign_id=? ORDER BY batch_index",
            (campaign_id,),
        ).fetchall()]
        last = conn.execute(
            "SELECT last_repeat_date FROM batch_campaigns WHERE id=?", (campaign_id,)
        ).fetchone()["last_repeat_date"]
    finally:
        conn.close()
    assert statuses == ["pending", "pending"]
    assert last == datetime.now().strftime("%Y-%m-%d")

    # Batches are now pending, so the gate must not reset again the same day.
    assert batch_campaign_service._maybe_repeat_reset(campaign) is False


def test_repeat_reset_waits_for_open_tasks(isolated_db):
    campaign_id = _add_repeat_campaign("repeat-busy")
    conn = database.get_connection()
    conn.execute(
        """INSERT INTO sms_tasks
             (campaign_type,campaign_id,campaign_name,msisdn,content,dedupe_key,status)
           VALUES ('batch',?,'repeat-busy','251900000001','hello','repeat-busy-open','queued')""",
        (campaign_id,),
    )
    conn.commit()
    conn.close()
    campaign = batch_campaign_service.get_one(campaign_id)

    assert batch_campaign_service._maybe_repeat_reset(campaign) is False

    conn = database.get_connection()
    try:
        assert conn.execute(
            "SELECT COUNT(*) AS count FROM batch_campaign_batches WHERE campaign_id=? AND status='sent'",
            (campaign_id,),
        ).fetchone()["count"] == 2
        assert conn.execute(
            "SELECT last_repeat_date FROM batch_campaigns WHERE id=?", (campaign_id,)
        ).fetchone()["last_repeat_date"] == ""
    finally:
        conn.close()


def test_repeat_disabled_is_noop(isolated_db):
    campaign_id = _add_repeat_campaign("repeat-off")
    conn = database.get_connection()
    conn.execute(
        "UPDATE batch_campaigns SET repeat_enabled=FALSE WHERE id=?", (campaign_id,)
    )
    conn.commit()
    conn.close()
    campaign = batch_campaign_service.get_one(campaign_id)

    assert batch_campaign_service._maybe_repeat_reset(campaign) is False
