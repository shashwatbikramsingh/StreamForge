"""
StreamForge â€” Milestone 4.1: API Request Validation & Time-Boundary Hardening Tests
Specification: streamforge_docs/api.md Section 5 and RULES.md
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from decimal import Decimal
import pytest
from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.api.services.analytics import validate_and_normalize_time_range
from streamforge.config.settings import Settings
from streamforge.storage.repository import InMemoryRepository
from fastapi import HTTPException


@pytest.fixture
def test_repo() -> InMemoryRepository:
    """Fixture with sample data for validation testing."""
    repo = InMemoryRepository()
    base_time = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)

    repo.rides["ride-val-1"] = {
        "ride_id": "ride-val-1",
        "rider_id": "rider-1",
        "driver_id": "driver-1",
        "pickup_city": "Koramangala",
        "dropoff_city": "Indiranagar",
        "status": "ride.completed",
        "status_rank": 4,
        "estimated_fare": Decimal("300.00"),
        "final_fare": Decimal("320.00"),
        "requested_at": base_time,
        "completed_at": base_time + timedelta(minutes=30),
    }
    return repo


@pytest.fixture
def client(test_repo: InMemoryRepository) -> TestClient:
    settings = Settings(environment="test")
    app = create_app(settings=settings, repository=test_repo)
    with TestClient(app) as test_client:
        yield test_client


# -------------------------------------------------------------------------
# 1. Centralized Date-Range Helper Tests (Requirement A)
# -------------------------------------------------------------------------

def test_centralized_validation_helper_chronological_order():
    """Verify validate_and_normalize_time_range raises 400 when from >= to."""
    t1 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(HTTPException) as exc_info:
        validate_and_normalize_time_range(t1, t2)
    assert exc_info.value.status_code == 400
    assert "strictly earlier" in exc_info.value.detail

    # Equal timestamps must also raise 400 (half-open interval [from, to) requires from < to)
    with pytest.raises(HTTPException) as exc_info_equal:
        validate_and_normalize_time_range(t1, t1)
    assert exc_info_equal.value.status_code == 400


def test_centralized_validation_helper_naive_and_timezone_aware():
    """Verify naive datetimes are converted to UTC and aware ones preserve instant."""
    naive_t1 = datetime(2026, 11, 30, 10, 0, 0)
    naive_t2 = datetime(2026, 11, 30, 12, 0, 0)

    norm_t1, norm_t2 = validate_and_normalize_time_range(naive_t1, naive_t2)
    assert norm_t1.tzinfo == timezone.utc
    assert norm_t2.tzinfo == timezone.utc
    assert norm_t1 < norm_t2

    # Aware non-UTC (e.g. UTC+5:30)
    ist = timezone(timedelta(hours=5, minutes=30))
    ist_t1 = datetime(2026, 11, 30, 15, 30, 0, tzinfo=ist)  # 10:00:00 UTC
    ist_t2 = datetime(2026, 11, 30, 17, 30, 0, tzinfo=ist)  # 12:00:00 UTC

    norm_ist1, norm_ist2 = validate_and_normalize_time_range(ist_t1, ist_t2)
    assert norm_ist1.tzinfo == timezone.utc
    assert norm_ist1.hour == 10
    assert norm_ist2.hour == 12


def test_centralized_validation_helper_none_boundaries():
    """Verify single or omitted boundaries pass through without error."""
    t = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
    res_from_only, res_none = validate_and_normalize_time_range(t, None)
    assert res_from_only == t
    assert res_none is None

    res_none2, res_to_only = validate_and_normalize_time_range(None, t)
    assert res_none2 is None
    assert res_to_only == t


# -------------------------------------------------------------------------
# 2. Consistent Inverted Range Validation Across All 4 Endpoints
# -------------------------------------------------------------------------

def test_ride_status_inverted_range_returns_400(client: TestClient):
    """Verify /api/v1/metrics/ride-status rejects from >= to with HTTP 400."""
    res = client.get("/api/v1/metrics/ride-status?from=2026-11-30T12:00:00Z&to=2026-11-30T10:00:00Z")
    assert res.status_code == 400
    data = res.json()
    assert data["error"] == "Bad Request"
    assert "strictly earlier" in data["detail"]


def test_top_routes_inverted_range_returns_400(client: TestClient):
    """Verify /api/v1/metrics/top-routes rejects from >= to with HTTP 400."""
    res = client.get("/api/v1/metrics/top-routes?from=2026-11-30T15:00:00Z&to=2026-11-30T10:00:00Z")
    assert res.status_code == 400
    data = res.json()
    assert data["error"] == "Bad Request"
    assert "strictly earlier" in data["detail"]


def test_events_over_time_inverted_range_returns_400(client: TestClient):
    """Verify /api/v1/metrics/events-over-time rejects from >= to with HTTP 400."""
    res = client.get("/api/v1/metrics/events-over-time?from=2026-11-30T12:00:00Z&to=2026-11-30T10:00:00Z")
    assert res.status_code == 400
    data = res.json()
    assert data["error"] == "Bad Request"


def test_metrics_overview_inverted_range_returns_400(client: TestClient):
    """Verify /api/v1/metrics/overview rejects from >= to with HTTP 400."""
    res = client.get("/api/v1/metrics/overview?from=2026-11-30T12:00:00Z&to=2026-11-30T10:00:00Z")
    assert res.status_code == 400
    data = res.json()
    assert data["error"] == "Bad Request"


# -------------------------------------------------------------------------
# 3. Malformed Formats and Parameter Bound Validation
# -------------------------------------------------------------------------

def test_malformed_timestamp_string_returns_422(client: TestClient):
    """Verify malformed timestamp returns HTTP 422 Unprocessable Content."""
    res = client.get("/api/v1/metrics/overview?from=not-a-timestamp")
    assert res.status_code == 422
    data = res.json()
    assert data["error"] == "Validation Error"


def test_invalid_interval_allowlist_returns_400(client: TestClient):
    """Verify unapproved interval returns HTTP 400 Bad Request."""
    for invalid_interval in ["second", "millisecond", "year", "quarter"]:
        res = client.get(f"/api/v1/metrics/events-over-time?interval={invalid_interval}")
        assert res.status_code == 400
        assert "Interval must be one of" in res.json()["detail"]


def test_boundary_limits_for_routes_and_events(client: TestClient):
    """Verify upper and lower bounds for limits on routes (1-50) and events (1-100)."""
    # Routes
    assert client.get("/api/v1/metrics/top-routes?limit=1").status_code == 200
    assert client.get("/api/v1/metrics/top-routes?limit=50").status_code == 200
    assert client.get("/api/v1/metrics/top-routes?limit=0").status_code == 422
    assert client.get("/api/v1/metrics/top-routes?limit=51").status_code == 422

    # Events
    assert client.get("/api/v1/events?limit=1").status_code == 200
    assert client.get("/api/v1/events?limit=100").status_code == 200
    assert client.get("/api/v1/events?limit=0").status_code == 422
    assert client.get("/api/v1/events?limit=101").status_code == 422
