"""VNext send-side failure recording into system_events (p1_service.vnext_send_health)."""

from __future__ import annotations

import services.p1_service as p1
import services.vnext_service as vnext
from services import operations_service


def _patch(monkeypatch, totals):
    monkeypatch.setattr(p1, "_vnext_active", lambda: True)
    monkeypatch.setattr(p1, "_VNEXT_SEND_HEALTH_STATE", None)
    monkeypatch.setattr(vnext, "send_failure_totals", lambda: dict(totals))
    events = []
    monkeypatch.setattr(
        operations_service, "event",
        lambda category, code, message, severity="error", context=None:
            events.append({"category": category, "code": code, "severity": severity,
                           "context": context}),
    )
    return events


def test_first_observation_only_baselines(monkeypatch):
    events = _patch(monkeypatch, {"write_failed": 120, "response_error": 3})
    assert p1.vnext_send_health() == 0
    assert events == []


def test_new_failures_record_one_event_per_class(monkeypatch):
    events = _patch(monkeypatch, {"write_failed": 0, "response_error": 0})
    assert p1.vnext_send_health() == 0  # baseline pass
    monkeypatch.setattr(
        vnext, "send_failure_totals",
        lambda: {"write_failed": 2, "response_error": 1},
    )
    assert p1.vnext_send_health() == 2
    assert [item["code"] for item in events] == ["VNEXT_WRITE_FAILED", "VNEXT_SMSC_REJECTED"]
    assert events[0]["category"] == "vnext_send"
    assert events[0]["severity"] == "error"
    assert events[0]["context"]["delta"] == 2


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
