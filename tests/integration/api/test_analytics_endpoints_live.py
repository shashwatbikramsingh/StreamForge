"""
StreamForge â€” Milestone 3: Live FastAPI Analytics Endpoints Integration Tests
Specification: streamforge_docs/api.md Section 3
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.storage.postgres_repository import PostgresRepository


def _is_postgres_reachable() -> bool:
    try:
        repo = PostgresRepository()
        healthy = repo.ping(timeout_seconds=2.0)
        repo.close()
        return healthy
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _is_postgres_reachable(),
    reason="PostgreSQL container is not reachable for live integration test",
)


@pytest.fixture(scope="module")
def live_client():
    app = create_app()
    with TestClient(app) as client:
        yield client


def test_live_metrics_overview_endpoint(live_client: TestClient):
    """Verify live HTTP GET /api/v1/metrics/overview executes SQL and returns valid JSON."""
    res = live_client.get("/api/v1/metrics/overview")
    assert res.status_code == 200
    data = res.json()
    assert data["currency"] == "INR"
    assert "total_events" in data
    assert "completed_rides" in data
    assert "time_range" in data


def test_live_events_over_time_endpoint(live_client: TestClient):
    """Verify live HTTP GET /api/v1/metrics/events-over-time executes date_trunc on PostgreSQL."""
    res = live_client.get("/api/v1/metrics/events-over-time?interval=hour")
    assert res.status_code == 200
    data = res.json()
    assert data["interval"] == "hour"
    assert isinstance(data["buckets"], list)


def test_live_ride_status_endpoint(live_client: TestClient):
    """Verify live HTTP GET /api/v1/metrics/ride-status returns status groups from PostgreSQL."""
    res = live_client.get("/api/v1/metrics/ride-status")
    assert res.status_code == 200
    data = res.json()
    assert isinstance(data, list)


def test_live_top_routes_endpoint(live_client: TestClient):
    """Verify live HTTP GET /api/v1/metrics/top-routes returns route grouping from PostgreSQL."""
    res = live_client.get("/api/v1/metrics/top-routes?limit=5")
    assert res.status_code == 200
    data = res.json()
    assert isinstance(data, list)


def test_live_pipeline_stats_endpoint(live_client: TestClient):
    """Verify live HTTP GET /api/v1/metrics/pipeline returns counters and latency percentiles."""
    res = live_client.get("/api/v1/metrics/pipeline")
    assert res.status_code == 200
    data = res.json()
    assert "duplicates_ignored" in data
    assert "transient_retries" in data
    assert "total_dlq_events" in data


def test_live_recent_events_endpoint(live_client: TestClient):
    """Verify live HTTP GET /api/v1/events returns recent processed events from PostgreSQL."""
    res = live_client.get("/api/v1/events?limit=5")
    assert res.status_code == 200
    data = res.json()
    assert isinstance(data, list)
    if len(data) > 0:
        evt = data[0]
        assert "event_id" in evt
        assert "ride_id" in evt
        assert "event_type" in evt
        assert "occurred_at" in evt


def test_live_recent_events_alias_endpoint(live_client: TestClient):
    """Verify live HTTP GET /api/v1/events/recent returns recent events via alias."""
    res = live_client.get("/api/v1/events/recent?limit=5")
    assert res.status_code == 200
    assert isinstance(res.json(), list)
