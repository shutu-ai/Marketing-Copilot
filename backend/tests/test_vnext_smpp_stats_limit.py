"""VNext /api/smpp/stats direct path must compute effective_total_limit_tps.

The direct stats path rebuilds route rows from in-memory route configs,
which only carry the per-bind rate; leaving the total limit key absent
rendered the capacity UI as 0 TPS.
"""

from __future__ import annotations

import services.vnext_service as vnext


class _FakeRuntime:
    def __init__(self, route_configs: dict):
        self.route_configs = route_configs

    def status(self) -> dict:
        return {}


def _stats_with(monkeypatch, route_configs: dict) -> dict:
    monkeypatch.setattr(vnext, "runtime", lambda: _FakeRuntime(route_configs))
    return vnext.smpp_stats()


def test_effective_total_limit_is_per_bind_tps_times_pool(monkeypatch):
    result = _stats_with(monkeypatch, {
        "2": {"route_id": 2, "name": "SMSC-A", "tps": 200, "pool_size": 4,
              "tps_scope": "per_bind", "priority": 10},
    })
    item = result["items"][0]
    assert item["effective_total_limit_tps"] == 800.0
    assert item["configured_per_bind_tps"] == 200.0
    assert result["summary"]["effective_total_limit_tps"] == 800.0


def test_missing_tps_renders_zero_unlimited(monkeypatch):
    result = _stats_with(monkeypatch, {
        "3": {"route_id": 3, "name": "SMSC-B", "tps": 0, "pool_size": 2,
              "tps_scope": "per_bind"},
    })
    assert result["items"][0]["effective_total_limit_tps"] == 0.0
    assert result["summary"]["effective_total_limit_tps"] == 0.0


def test_route_shared_scope_keeps_total_at_route_rate(monkeypatch):
    result = _stats_with(monkeypatch, {
        "4": {"route_id": 4, "name": "SMSC-C", "tps": 100, "pool_size": 8,
              "tps_scope": "route_shared"},
    })
    assert result["items"][0]["effective_total_limit_tps"] == 100.0


def test_summary_sums_multiple_routes(monkeypatch):
    result = _stats_with(monkeypatch, {
        "2": {"route_id": 2, "name": "A", "tps": 200, "pool_size": 4, "tps_scope": "per_bind"},
        "3": {"route_id": 3, "name": "B", "tps": 50, "pool_size": 2, "tps_scope": "per_bind"},
    })
    assert result["summary"]["effective_total_limit_tps"] == 900.0
