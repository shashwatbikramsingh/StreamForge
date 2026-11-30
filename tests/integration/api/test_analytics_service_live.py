"""
StreamForge â€” Milestone 2: Live PostgreSQL Analytics Service Integration Test
Specification: streamforge_docs/api.md and streamforge_docs/database.md
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import pytest

from streamforge.api.services.analytics import AnalyticsService
from streamforge.api.schemas.analytics import MetricsOverview, EventsOverTime, PipelineStats
from streamforge.events.schemas import (
    RideEvent,
    RideEventType,
    RideRequestedPayload,
    RideCompletedPayload,
)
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
def live_repo():
    repo = PostgresRepository()
    yield repo
    repo.close()


@pytest.fixture(scope="module")
def analytics_service(live_repo: PostgresRepository):
    return AnalyticsService(repository=live_repo)


@pytest.fixture(scope="module")
def seed_test_data(live_repo: PostgresRepository):
    """Seeds a small set of live events into PostgreSQL for deterministic verification."""
    unique_prefix = f"m2-test-{uuid.uuid4().hex[:6]}"
    ride_id = f"{unique_prefix}-ride-1"
    now = datetime.now(timezone.utc)

    # 1. Ride requested event
    req_evt = RideEvent(
        event_id=f"{unique_prefix}-evt-req",
        event_type=RideEventType.REQUESTED,
        occurred_at=now - timedelta(minutes=10),
        produced_at=now - timedelta(minutes=10),
        producer="test-seed",
        payload=RideRequestedPayload(
            ride_id=ride_id,
            rider_id="rider-m2",
            pickup_city="Koramangala",
            dropoff_city="Indiranagar",
            fare_amount=Decimal("350.00"),
        ),
    )
    live_repo.persist_event_and_projection(req_evt)

    # 2. Ride completed event
    comp_evt = RideEvent(
        event_id=f"{unique_prefix}-evt-comp",
        event_type=RideEventType.COMPLETED,
        occurred_at=now - timedelta(minutes=2),
        produced_at=now - timedelta(minutes=2),
        producer="test-seed",
        payload=RideCompletedPayload(
            ride_id=ride_id,
            driver_id="driver-m2",
            distance_km=Decimal("8.5"),
            duration_seconds=1200,
            fare_amount=Decimal("375.50"),
        ),
    )
    live_repo.persist_event_and_projection(comp_evt)

    yield {
        "ride_id": ride_id,
        "event_ids": [req_evt.event_id, comp_evt.event_id],
        "start_time": now - timedelta(minutes=15),
        "end_time": now + timedelta(minutes=5),
    }


def test_live_postgres_metrics_overview(analytics_service: AnalyticsService, seed_test_data: dict):
    """Verify live PostgreSQL metrics overview query execution."""
    res = analytics_service.get_metrics_overview(
        from_time=seed_test_data["start_time"],
        to_time=seed_test_data["end_time"],
    )
    assert isinstance(res, MetricsOverview)
    assert res.total_events >= 2
    assert res.completed_rides >= 1
    assert res.completed_fare_total >= Decimal("375.50")
    assert res.currency == "INR"


def test_live_postgres_events_over_time(analytics_service: AnalyticsService, seed_test_data: dict):
    """Verify live PostgreSQL date_trunc bucketing query."""
    res = analytics_service.get_events_over_time(
        from_time=seed_test_data["start_time"],
        to_time=seed_test_data["end_time"],
        interval="hour",
    )
    assert isinstance(res, EventsOverTime)
    assert res.interval == "hour"
    assert len(res.buckets) > 0


def test_live_postgres_ride_status_breakdown(analytics_service: AnalyticsService, seed_test_data: dict):
    """Verify live PostgreSQL ride status breakdown query."""
    statuses = analytics_service.get_ride_status_breakdown(
        from_time=seed_test_data["start_time"],
        to_time=seed_test_data["end_time"],
    )
    assert len(statuses) > 0
    status_dict = {s.status: s.count for s in statuses}
    assert "ride.completed" in status_dict
    assert status_dict["ride.completed"] >= 1


def test_live_postgres_top_routes(analytics_service: AnalyticsService, seed_test_data: dict):
    """Verify live PostgreSQL top routes route grouping query."""
    routes = analytics_service.get_top_routes(
        from_time=seed_test_data["start_time"],
        to_time=seed_test_data["end_time"],
        limit=5,
    )
    assert len(routes) > 0
    route_pairs = [(r.pickup_city, r.dropoff_city) for r in routes]
    assert ("Koramangala", "Indiranagar") in route_pairs


def test_live_postgres_recent_events(analytics_service: AnalyticsService, seed_test_data: dict):
    """Verify live PostgreSQL recent events query with calculated latency."""
    events = analytics_service.get_recent_events(limit=5)
    assert len(events) > 0
    for ev in events:
        assert ev.event_id is not None
        assert ev.ride_id is not None
        assert ev.occurred_at is not None
        assert isinstance(ev.payload, dict)


def test_live_postgres_pipeline_stats(analytics_service: AnalyticsService):
    """Verify live PostgreSQL pipeline counters and percentiles query."""
    stats = analytics_service.get_pipeline_stats()
    assert isinstance(stats, PipelineStats)
    assert stats.duplicates_ignored >= 0
    assert stats.transient_retries >= 0
    assert stats.total_dlq_events >= 0
