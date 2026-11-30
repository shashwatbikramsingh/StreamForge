"""
StreamForge â€” Milestone 3: FastAPI Analytics Endpoints Unit Tests
Specification: streamforge_docs/api.md Section 3
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from decimal import Decimal
from unittest.mock import MagicMock
import pytest
from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.api.dependencies import get_repository
from streamforge.config.settings import Settings
from streamforge.storage.repository import InMemoryRepository
from streamforge.storage.postgres_repository import PostgresRepository


@pytest.fixture
def populated_repo() -> InMemoryRepository:
    """Populates an in-memory repository with deterministic test data."""
    repo = InMemoryRepository()
    base_time = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)

    # 1. Completed Ride
    repo.rides["ride-1"] = {
        "ride_id": "ride-1",
        "rider_id": "rider-1",
        "driver_id": "driver-1",
        "pickup_city": "Koramangala",
        "dropoff_city": "Indiranagar",
        "status": "ride.completed",
        "status_rank": 4,
        "estimated_fare": Decimal("400.00"),
        "final_fare": Decimal("450.00"),
        "requested_at": base_time,
        "completed_at": base_time + timedelta(minutes=45),
    }

    # 2. Cancelled Ride
    repo.rides["ride-2"] = {
        "ride_id": "ride-2",
        "rider_id": "rider-2",
        "pickup_city": "Koramangala",
        "dropoff_city": "Indiranagar",
        "status": "ride.cancelled",
        "status_rank": 4,
        "estimated_fare": Decimal("350.00"),
        "final_fare": None,
        "requested_at": base_time + timedelta(minutes=5),
        "cancelled_at": base_time + timedelta(minutes=10),
    }

    # 3. Active Ride
    repo.rides["ride-3"] = {
        "ride_id": "ride-3",
        "rider_id": "rider-3",
        "driver_id": "driver-2",
        "pickup_city": "HSR Layout",
        "dropoff_city": "Whitefield",
        "status": "ride.started",
        "status_rank": 3,
        "estimated_fare": Decimal("250.00"),
        "final_fare": None,
        "requested_at": base_time + timedelta(minutes=15),
        "started_at": base_time + timedelta(minutes=20),
    }

    # Populate processed_events
    for i, r_id in enumerate(["ride-1", "ride-2", "ride-3"]):
        repo.processed_events[f"evt-req-{i}"] = {
            "event_id": f"evt-req-{i}",
            "ride_id": r_id,
            "event_type": "ride.requested",
            "occurred_at": base_time + timedelta(minutes=i * 10),
            "produced_at": base_time + timedelta(minutes=i * 10),
            "ingested_at": base_time + timedelta(minutes=i * 10, milliseconds=20),
            "payload": {"ride_id": r_id},
            "source_partition": i,
            "source_offset": i,
        }

    repo.processed_events["evt-comp-1"] = {
        "event_id": "evt-comp-1",
        "ride_id": "ride-1",
        "event_type": "ride.completed",
        "occurred_at": base_time + timedelta(minutes=45),
        "produced_at": base_time + timedelta(minutes=45),
        "ingested_at": base_time + timedelta(minutes=45, milliseconds=30),
        "payload": {"ride_id": "ride-1", "final_fare": 450.0},
        "source_partition": 0,
        "source_offset": 3,
    }

    repo.pipeline_counters["duplicates_ignored"] = 5
    repo.pipeline_counters["transient_retries"] = 2

    return repo


@pytest.fixture
def client(populated_repo: InMemoryRepository) -> TestClient:
    settings = Settings(environment="test")
    app = create_app(settings=settings, repository=populated_repo)
    with TestClient(app) as test_client:
        yield test_client


# -------------------------------------------------------------------------
# 1. GET /api/v1/metrics/overview
# -------------------------------------------------------------------------

def test_metrics_overview_endpoint(client: TestClient):
    """Verify GET /api/v1/metrics/overview returns calculated platform metrics."""
    res = client.get("/api/v1/metrics/overview")
    assert res.status_code == 200
    data = res.json()
    assert data["currency"] == "INR"
    assert data["total_events"] == 4
    assert data["completed_rides"] == 1
    assert data["cancelled_terminal_rides"] == 1
    assert data["eligible_terminal_rides"] == 2
    assert data["active_rides"] == 1
    assert data["cancellation_rate"] == 0.5
    assert float(data["completed_fare_total"]) == 450.0
    assert "time_range" in data


def test_metrics_overview_query_params(client: TestClient):
    """Verify alias mapping for ?from and ?to query parameters."""
    res = client.get("/api/v1/metrics/overview?from=2026-11-30T10:00:00Z&to=2026-11-30T10:10:00Z&time_basis=event_time")
    assert res.status_code == 200
    data = res.json()
    assert data["total_events"] == 1  # only first requested event at 10:00:00


def test_metrics_overview_invalid_range_returns_400(client: TestClient):
    """Verify ?from >= ?to returns HTTP 400 Bad Request."""
    res = client.get("/api/v1/metrics/overview?from=2026-11-30T12:00:00Z&to=2026-11-30T10:00:00Z")
    assert res.status_code == 400
    data = res.json()
    assert data["error"] == "Bad Request"
    assert "strictly earlier" in data["detail"]


# -------------------------------------------------------------------------
# 2. GET /api/v1/metrics/events-over-time
# -------------------------------------------------------------------------

def test_events_over_time_endpoint(client: TestClient):
    """Verify GET /api/v1/metrics/events-over-time returns time-series buckets."""
    res = client.get("/api/v1/metrics/events-over-time?interval=minute")
    assert res.status_code == 200
    data = res.json()
    assert data["interval"] == "minute"
    assert isinstance(data["buckets"], list)
    assert len(data["buckets"]) > 0


def test_events_over_time_invalid_interval_returns_400(client: TestClient):
    """Verify invalid interval returns HTTP 400 Bad Request."""
    res = client.get("/api/v1/metrics/events-over-time?interval=second")
    assert res.status_code == 400
    data = res.json()
    assert data["error"] == "Bad Request"


# -------------------------------------------------------------------------
# 3. GET /api/v1/metrics/ride-status
# -------------------------------------------------------------------------

def test_ride_status_endpoint(client: TestClient):
    """Verify GET /api/v1/metrics/ride-status returns status counts."""
    res = client.get("/api/v1/metrics/ride-status")
    assert res.status_code == 200
    data = res.json()
    assert isinstance(data, list)
    statuses = {item["status"]: item["count"] for item in data}
    assert statuses.get("ride.completed") == 1
    assert statuses.get("ride.cancelled") == 1
    assert statuses.get("ride.started") == 1


# -------------------------------------------------------------------------
# 4. GET /api/v1/metrics/top-routes
# -------------------------------------------------------------------------

def test_top_routes_endpoint(client: TestClient):
    """Verify GET /api/v1/metrics/top-routes returns route frequency."""
    res = client.get("/api/v1/metrics/top-routes?limit=5")
    assert res.status_code == 200
    data = res.json()
    assert isinstance(data, list)
    assert len(data) >= 1
    assert data[0]["pickup_city"] == "Koramangala"
    assert data[0]["dropoff_city"] == "Indiranagar"
    assert data[0]["ride_count"] == 2


def test_top_routes_limit_bounds_validation(client: TestClient):
    """Verify limit validation enforces ge=1, le=50."""
    res_zero = client.get("/api/v1/metrics/top-routes?limit=0")
    assert res_zero.status_code == 422

    res_excess = client.get("/api/v1/metrics/top-routes?limit=100")
    assert res_excess.status_code == 422


# -------------------------------------------------------------------------
# 5. GET /api/v1/metrics/pipeline
# -------------------------------------------------------------------------

def test_pipeline_stats_endpoint(client: TestClient):
    """Verify GET /api/v1/metrics/pipeline returns counter totals and latencies."""
    res = client.get("/api/v1/metrics/pipeline")
    assert res.status_code == 200
    data = res.json()
    assert data["duplicates_ignored"] == 5
    assert data["transient_retries"] == 2
    assert data["total_dlq_events"] == 0
    assert data["avg_ingestion_latency_ms"] is not None
    assert data["avg_ingestion_latency_ms"] >= 0.0


# -------------------------------------------------------------------------
# 6. GET /api/v1/events and /api/v1/events/recent
# -------------------------------------------------------------------------

def test_recent_events_endpoint(client: TestClient):
    """Verify GET /api/v1/events returns recent processed records."""
    res = client.get("/api/v1/events?limit=2")
    assert res.status_code == 200
    data = res.json()
    assert isinstance(data, list)
    assert len(data) == 2
    assert "event_id" in data[0]
    assert "ride_id" in data[0]
    assert "event_type" in data[0]


def test_recent_events_alias_endpoint(client: TestClient):
    """Verify GET /api/v1/events/recent backward compatibility alias."""
    res = client.get("/api/v1/events/recent?limit=2")
    assert res.status_code == 200
    data = res.json()
    assert len(data) == 2


def test_recent_events_filter_type(client: TestClient):
    """Verify event_type filtering on recent events."""
    res = client.get("/api/v1/events?event_type=ride.completed")
    assert res.status_code == 200
    data = res.json()
    assert len(data) == 1
    assert data[0]["event_type"] == "ride.completed"
    assert data[0]["ride_id"] == "ride-1"


def test_recent_events_limit_validation(client: TestClient):
    """Verify limit parameter enforces ge=1, le=100."""
    res_zero = client.get("/api/v1/events?limit=0")
    assert res_zero.status_code == 422

    res_excess = client.get("/api/v1/events?limit=200")
    assert res_excess.status_code == 422


# -------------------------------------------------------------------------
# 7. Database Outage / Safe 503 Handling
# -------------------------------------------------------------------------

def test_database_outage_produces_safe_503(populated_repo: InMemoryRepository):
    """Verify database failures during query execution return clean HTTP 503."""
    faulty_repo = MagicMock(spec=PostgresRepository)
    faulty_repo.connection.side_effect = RuntimeError("FATAL: connection to server lost: user=postgres host=127.0.0.1")

    app = create_app(repository=faulty_repo)
    with TestClient(app) as test_client:
        res = test_client.get("/api/v1/metrics/overview")
        assert res.status_code == 503
        data = res.json()
        assert data["error"] == "Service Unavailable"
        # Verify credentials or host info never leak into client detail
        assert "user=postgres" not in str(data)
        assert "127.0.0.1" not in str(data)
