"""Live HTTP integration tests for the canonical Dockerized StreamForge Analytics API."""

from __future__ import annotations

import json
import os
import urllib.request
import pytest

API_BASE_URL = os.getenv("STREAMFORGE_API_URL", "http://localhost:8000")


def _is_canonical_api_reachable() -> bool:
    """Return True when the canonical 'streamforge-analytics-api' service is reachable."""
    try:
        with urllib.request.urlopen(f"{API_BASE_URL}/health/live", timeout=2.0) as res:
            if res.status != 200:
                return False
            data = json.loads(res.read().decode("utf-8"))
            return data.get("service") == "streamforge-analytics-api"
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _is_canonical_api_reachable(),
    reason=f"Canonical StreamForge Analytics API is not reachable at {API_BASE_URL}",
)


def _get_json(endpoint: str) -> dict | list:
    url = f"{API_BASE_URL}{endpoint}"
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=5.0) as res:
        assert res.status == 200
        return json.loads(res.read().decode("utf-8"))


def test_canonical_health_endpoints():
    live = _get_json("/health/live")
    assert live["status"] == "ok"
    assert live["service"] == "streamforge-analytics-api"

    ready = _get_json("/health/ready")
    assert ready["status"] == "ready"
    assert ready["database"] == "connected"
    assert ready["service"] == "streamforge-analytics-api"


def test_canonical_metrics_endpoints():
    overview = _get_json("/api/v1/metrics/overview")
    assert overview["currency"] == "INR"
    assert "total_events" in overview
    assert "completed_rides" in overview
    assert "completed_fare_total" in overview

    eot = _get_json("/api/v1/metrics/events-over-time?interval=hour")
    assert eot["interval"] == "hour"
    assert isinstance(eot["buckets"], list)

    statuses = _get_json("/api/v1/metrics/ride-status")
    assert isinstance(statuses, list)

    routes = _get_json("/api/v1/metrics/top-routes?limit=5")
    assert isinstance(routes, list)

    pipeline = _get_json("/api/v1/metrics/pipeline")
    assert "duplicates_ignored" in pipeline
    assert "transient_retries" in pipeline
    assert "total_dlq_events" in pipeline


def test_canonical_events_endpoints():
    events = _get_json("/api/v1/events?limit=5")
    assert isinstance(events, list)

    alias_events = _get_json("/api/v1/events/recent?limit=5")
    assert isinstance(alias_events, list)
