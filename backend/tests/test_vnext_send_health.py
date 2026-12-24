"""VNext send-side failure recording into system_events (p1_service.vnext_send_health)."""

from __future__ import annotations

import services.p1_service as p1
import services.vnext_service as vnext
from services import operations_service


def _patch(monkeypatch, totals, daily=None):
    monkeypatch.setattr(p1, "_vnext_active", lambda: True)
    monkeypatch.setattr(p1, "_VNEXT_SEND_HEALTH_STATE", None)
    monkeypatch.setattr(vnext, "send_failure_totals", lambda: dict(totals))
    if daily is not None:
        monkeypatch.setattr(vnext, "daily_send_failure_totals", lambda: dict(daily))
    else:
        monkeypatch.setattr(vnext, "daily_send_failure_totals", lambda: None)
    events = []
    monkeypatch.setattr(
        operations_service, "event",
        lambda category, code, message, severity="error", context=None:
            events.append({"category": category, "code": code, "severity": severity,
                           "message": message, "context": context}),
    )
    return events


def test_first_observation_only_baselines(monkeypatch):
    events = _patch(monkeypatch, {"write_failed": 120, "response_error": 3})
    assert p1.vnext_send_health() == 0
    assert events == []


def test_below_threshold_deltas_are_recorded_at_info_with_today(monkeypatch):
    events = _patch(
        monkeypatch,
        {"write_failed": 0, "response_error": 0},
        daily={"write_failed": 0, "response_error": 0},
    )
    assert p1.vnext_send_health() == 0  # baseline pass
    monkeypatch.setattr(
        vnext, "send_failure_totals",
        lambda: {"write_failed": 2, "response_error": 1},
    )
    monkeypatch.setattr(
        vnext, "daily_send_failure_totals",
        lambda: {"write_failed": 2, "response_error": 1},
    )
    assert p1.vnext_send_health() == 2
    assert [item["code"] for item in events] == ["VNEXT_WRITE_FAILED", "VNEXT_SMSC_REJECTED"]
    assert events[0]["category"] == "vnext_send"
    # Default threshold: a trickle must not page anyone.
    assert all(item["severity"] == "info" for item in events)
    assert events[0]["context"] == {"delta": 2, "today": 2, "cumulative": 2}
    assert "today: 2, cumulative: 2" in events[0]["message"]
    assert events[1]["context"] == {"delta": 1, "today": 1, "cumulative": 1}


def test_burst_delta_keeps_class_severity(monkeypatch):
    events = _patch(monkeypatch, {"write_failed": 0, "response_error": 0})
    p1.vnext_send_health()  # baseline pass
    monkeypatch.setenv("MC_VNEXT_SEND_ALERT_MIN_DELTA", "2")
    monkeypatch.setattr(
        vnext, "send_failure_totals",
        lambda: {"write_failed": 2, "response_error": 1},
    )
    monkeypatch.setattr(
        vnext, "daily_send_failure_totals",
        lambda: {"write_failed": 2, "response_error": 1},
    )
    assert p1.vnext_send_health() == 2
    assert events[0]["severity"] == "error"  # delta 2 >= threshold 2
    assert events[1]["severity"] == "info"   # delta 1 < threshold 2


def test_zero_threshold_restores_alert_on_every_occurrence(monkeypatch):
    events = _patch(monkeypatch, {"write_failed": 0, "response_error": 0})
    p1.vnext_send_health()  # baseline pass
    monkeypatch.setenv("MC_VNEXT_SEND_ALERT_MIN_DELTA", "0")
    monkeypatch.setattr(
        vnext, "send_failure_totals",
        lambda: {"write_failed": 0, "response_error": 3},
    )
    assert p1.vnext_send_health() == 1
    assert events[0]["severity"] == "warning"


def test_unavailable_daily_totals_fall_back_to_cumulative_only(monkeypatch):
    events = _patch(monkeypatch, {"write_failed": 0, "response_error": 0})
    p1.vnext_send_health()  # baseline pass
    monkeypatch.setenv("MC_VNEXT_SEND_ALERT_MIN_DELTA", "0")
    monkeypatch.setattr(
        vnext, "send_failure_totals",
        lambda: {"write_failed": 0, "response_error": 1},
    )
    monkeypatch.setattr(vnext, "daily_send_failure_totals", lambda: None)
    assert p1.vnext_send_health() == 1
    assert events[0]["context"] == {"delta": 1, "today": None, "cumulative": 1}
    assert "today:" not in events[0]["message"]
    assert "cumulative: 1" in events[0]["message"]


def test_day_rollover_records_nothing(monkeypatch):
    events = _patch(monkeypatch, {"write_failed": 10, "response_error": 0})
    p1.vnext_send_health()  # baseline
    monkeypatch.setattr(
        vnext, "send_failure_totals",
        lambda: {"write_failed": 0, "response_error": 0},
    )
    assert p1.vnext_send_health() == 0
    assert events == []


def test_inactive_runtime_records_nothing(monkeypatch):
    events = _patch(monkeypatch, {"write_failed": 5, "response_error": 0})
    monkeypatch.setattr(p1, "_vnext_active", lambda: False)
    assert p1.vnext_send_health() == 0
    assert events == []
