"""
StreamForge â€” Milestone 2: Analytics Service Unit Tests
Specification: streamforge_docs/api.md and streamforge_docs/database.md
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from decimal import Decimal
from unittest.mock import MagicMock
import pytest
from fastapi import HTTPException

from streamforge.api.services.analytics import AnalyticsService
from streamforge.api.schemas.analytics import MetricsOverview, EventsOverTime, PipelineStats
from streamforge.storage.repository import InMemoryRepository
from streamforge.storage.postgres_repository import PostgresRepository


@pytest.fixture
def populated_repo() -> InMemoryRepository:
    """Populates an in-memory repository with a deterministic event and ride dataset."""
    repo = InMemoryRepository()
    base_time = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)

    # 1. Ride 1: Completed ride (Fare 450.00)
    repo.rides["ride-1"] = {
        "ride_id": "ride-1",
        "rider_id": "rider-1",
        "driver_id": "driver-1",
        "pickup_city": "Mumbai",
        "dropoff_city": "Pune",
        "status": "ride.completed",
        "status_rank": 4,
        "estimated_fare": Decimal("400.00"),
        "final_fare": Decimal("450.00"),
        "requested_at": base_time,
        "completed_at": base_time + timedelta(minutes=45),
    }

    # 2. Ride 2: Cancelled terminal ride
    repo.rides["ride-2"] = {
        "ride_id": "ride-2",
        "rider_id": "rider-2",
        "pickup_city": "Mumbai",
        "dropoff_city": "Pune",
        "status": "ride.cancelled",
        "status_rank": 4,
        "estimated_fare": Decimal("350.00"),
        "final_fare": None,
        "requested_at": base_time + timedelta(minutes=5),
        "cancelled_at": base_time + timedelta(minutes=10),
    }

    # 3. Ride 3: In-progress ride (Started)
    repo.rides["ride-3"] = {
        "ride_id": "ride-3",
        "rider_id": "rider-3",
        "driver_id": "driver-2",
        "pickup_city": "Delhi",
        "dropoff_city": "Noida",
        "status": "ride.started",
        "status_rank": 3,
        "estimated_fare": Decimal("250.00"),
        "final_fare": None,
        "requested_at": base_time + timedelta(minutes=15),
        "started_at": base_time + timedelta(minutes=20),
    }

    # 4. Ride 4: Completed ride (Fare 600.00)
    repo.rides["ride-4"] = {
        "ride_id": "ride-4",
        "rider_id": "rider-4",
        "driver_id": "driver-3",
        "pickup_city": "Bangalore",
        "dropoff_city": "Mysore",
        "status": "ride.completed",
        "status_rank": 4,
        "estimated_fare": Decimal("550.00"),
        "final_fare": Decimal("600.00"),
        "requested_at": base_time + timedelta(hours=1),
        "completed_at": base_time + timedelta(hours=2),
    }

    # Populate processed_events
    for i, r_id in enumerate(["ride-1", "ride-2", "ride-3", "ride-4"]):
        repo.processed_events[f"evt-req-{i}"] = {
            "event_id": f"evt-req-{i}",
            "ride_id": r_id,
            "event_type": "ride.requested",
            "occurred_at": base_time + timedelta(minutes=i * 10),
            "produced_at": base_time + timedelta(minutes=i * 10),
            "ingested_at": base_time + timedelta(minutes=i * 10, milliseconds=25),
            "payload": {"ride_id": r_id},
            "source_partition": i % 3,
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
        "source_offset": 4,
    }

    repo.pipeline_counters["duplicates_ignored"] = 3
    repo.pipeline_counters["transient_retries"] = 1

    return repo


@pytest.fixture
def service(populated_repo: InMemoryRepository) -> AnalyticsService:
    return AnalyticsService(repository=populated_repo)


# -------------------------------------------------------------------------
# 1. Metrics Overview Tests
# -------------------------------------------------------------------------

def test_metrics_overview_calculation(service: AnalyticsService):
    """
    Validates metrics overview logic:
    - total_events = 5
    - completed_rides = 2 (ride-1, ride-4)
    - cancelled_terminal_rides = 1 (ride-2)
    - eligible_terminal_rides = 3 (2 + 1)
    - active_rides = 1 (ride-3 in started state)
    - cancellation_rate = 1 / 3 = 0.3333
    - completed_fare_total = 450 + 600 = 1050.00
    """
    res = service.get_metrics_overview()
    assert isinstance(res, MetricsOverview)
    assert res.currency == "INR"
    assert res.total_events == 5
    assert res.completed_rides == 2
    assert res.cancelled_terminal_rides == 1
    assert res.eligible_terminal_rides == 3
    assert res.active_rides == 1
    assert res.cancellation_rate == 0.3333
    assert res.completed_fare_total == Decimal("1050.00")


def test_metrics_overview_window_filtering(service: AnalyticsService):
    """Verify window filtering [from, to) filters out rides outside request cohort."""
    t_from = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
    t_to = datetime(2026, 11, 30, 10, 30, 0, tzinfo=timezone.utc)

    res = service.get_metrics_overview(from_time=t_from, to_time=t_to)
    # ride-1, ride-2, ride-3 are in [10:00, 10:30). ride-4 was requested at 11:00.
    assert res.completed_rides == 1  # only ride-1
    assert res.cancelled_terminal_rides == 1  # ride-2
    assert res.eligible_terminal_rides == 2
    assert res.active_rides == 1  # ride-3
    assert res.cancellation_rate == 0.5
    assert res.completed_fare_total == Decimal("450.00")


def test_metrics_overview_invalid_time_range_raises_400(service: AnalyticsService):
    t_from = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
    t_to = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
    with pytest.raises(HTTPException) as exc_info:
        service.get_metrics_overview(from_time=t_from, to_time=t_to)
    assert exc_info.value.status_code == 400


def test_metrics_overview_invalid_time_basis_raises_400(service: AnalyticsService):
    with pytest.raises(HTTPException) as exc_info:
        service.get_metrics_overview(time_basis="invalid_basis")
    assert exc_info.value.status_code == 400


# -------------------------------------------------------------------------
# 2. Events Over Time Tests
# -------------------------------------------------------------------------

def test_events_over_time_minute_bucketing(service: AnalyticsService):
    """Verify events grouped by minute."""
    res = service.get_events_over_time(interval="minute")
    assert isinstance(res, EventsOverTime)
    assert res.interval == "minute"
    assert len(res.buckets) > 0
    total = sum(b.count for b in res.buckets)
    assert total == 5


def test_events_over_time_hour_bucketing(service: AnalyticsService):
    """Verify events grouped by hour."""
    res = service.get_events_over_time(interval="hour")
    assert isinstance(res, EventsOverTime)
    assert res.interval == "hour"
    assert len(res.buckets) > 0


def test_events_over_time_filter_event_type(service: AnalyticsService):
    """Verify event_type filtering in time series."""
    res = service.get_events_over_time(interval="hour", event_type="ride.completed")
    assert len(res.buckets) == 1
    assert res.buckets[0].count == 1
    assert res.buckets[0].event_type == "ride.completed"


def test_events_over_time_invalid_interval_raises_400(service: AnalyticsService):
    with pytest.raises(HTTPException) as exc_info:
        service.get_events_over_time(interval="century")
    assert exc_info.value.status_code == 400


# -------------------------------------------------------------------------
# 3. Ride Status Breakdown Tests
# -------------------------------------------------------------------------

def test_ride_status_breakdown(service: AnalyticsService):
    """Verify ride status counts."""
    statuses = service.get_ride_status_breakdown()
    status_dict = {s.status: s.count for s in statuses}
    assert status_dict["ride.completed"] == 2
    assert status_dict["ride.cancelled"] == 1
    assert status_dict["ride.started"] == 1


# -------------------------------------------------------------------------
# 4. Top Routes Tests
# -------------------------------------------------------------------------

def test_top_routes_ranking(service: AnalyticsService):
    """Verify top routes grouped by pickup and dropoff cities."""
    routes = service.get_top_routes(limit=5)
    assert len(routes) == 3
    # Mumbai -> Pune has 2 rides (ride-1, ride-2)
    assert routes[0].pickup_city == "Mumbai"
    assert routes[0].dropoff_city == "Pune"
    assert routes[0].ride_count == 2


# -------------------------------------------------------------------------
# 5. Recent Events Query Tests
# -------------------------------------------------------------------------

def test_recent_events_ordering_and_limit(service: AnalyticsService):
    """Verify recent events ordered by occurred_at desc."""
    events = service.get_recent_events(limit=2)
    assert len(events) == 2
    assert events[0].occurred_at >= events[1].occurred_at


def test_recent_events_filter_type(service: AnalyticsService):
    """Verify recent events filtered by event_type."""
    events = service.get_recent_events(limit=10, event_type="ride.completed")
    assert len(events) == 1
    assert events[0].event_type == "ride.completed"
    assert events[0].ride_id == "ride-1"


# -------------------------------------------------------------------------
# 6. Pipeline Statistics Tests
# -------------------------------------------------------------------------

def test_pipeline_stats(service: AnalyticsService):
    """Verify pipeline counter queries and latency calculations."""
    stats = service.get_pipeline_stats()
    assert isinstance(stats, PipelineStats)
    assert stats.duplicates_ignored == 3
    assert stats.transient_retries == 1
    assert stats.total_dlq_events == 0
    assert stats.avg_ingestion_latency_ms is not None
    assert stats.avg_ingestion_latency_ms > 0.0


# -------------------------------------------------------------------------
# 7. Database Failure Resilience (HTTP 503)
# -------------------------------------------------------------------------

def test_database_failure_raises_clean_503():
    """Verify unexpected repository failures raise clean HTTP 503 without leaking stack traces."""
    faulty_repo = MagicMock(spec=PostgresRepository)
    # Make it simulate postgres connection error
    faulty_repo.connection.side_effect = RuntimeError("FATAL: connection to server lost")
    service = AnalyticsService(repository=faulty_repo)

    with pytest.raises(HTTPException) as exc_info:
        service.get_metrics_overview()
    assert exc_info.value.status_code == 503
    assert "Database query error" in exc_info.value.detail
    # Must NOT leak raw database error details
    assert "FATAL: connection to server lost" not in exc_info.value.detail
