"""
StreamForge â€” Metrics Analytics Router
Specification: streamforge_docs/api.md Section 3
"""

from __future__ import annotations

from datetime import datetime
from typing import List, Optional
from fastapi import APIRouter, Depends, Query

from streamforge.api.auth import require_scope
from streamforge.api.dependencies import get_analytics_service
from streamforge.api.schemas.analytics import (
    EventsOverTime,
    MetricsOverview,
    PipelineStats,
    RideStatusCount,
    TopRoute,
)
from streamforge.api.services.analytics import AnalyticsService

router = APIRouter(
    prefix="/metrics",
    tags=["Metrics"],
    dependencies=[Depends(require_scope("analytics:read"))],
)


@router.get(
    "/overview",
    response_model=MetricsOverview,
    summary="Platform metrics overview",
    description=(
        "Returns high-level event and ride cohort metrics. "
        "Ride cohort metrics (completed, cancelled, cancellation rate, fares) "
        "are evaluated using requested_at in [from, to). "
        "total_events uses the specified time_basis (default 'event_time')."
    ),
)
def get_metrics_overview(
    from_time: Optional[datetime] = Query(None, alias="from", description="Interval start timestamp (inclusive, UTC)"),
    to_time: Optional[datetime] = Query(None, alias="to", description="Interval end timestamp (exclusive, UTC)"),
    time_basis: str = Query("event_time", description="Timestamp column for total_events: 'event_time' or 'ingested_at'"),
    service: AnalyticsService = Depends(get_analytics_service),
) -> MetricsOverview:
    """Synchronous handler executed in threadpool to prevent event loop blocking."""
    return service.get_metrics_overview(from_time=from_time, to_time=to_time, time_basis=time_basis)


@router.get(
    "/events-over-time",
    response_model=EventsOverTime,
    summary="Time-series event aggregations",
    description="Groups events into truncated time buckets ('minute', 'hour', or 'day') with optional event_type filter.",
)
def get_events_over_time(
    from_time: Optional[datetime] = Query(None, alias="from", description="Interval start timestamp (inclusive, UTC)"),
    to_time: Optional[datetime] = Query(None, alias="to", description="Interval end timestamp (exclusive, UTC)"),
    interval: str = Query("hour", description="Aggregation bucket size: 'minute', 'hour', or 'day'"),
    event_type: Optional[str] = Query(None, description="Optional event_type filter (e.g. 'ride.requested')"),
    service: AnalyticsService = Depends(get_analytics_service),
) -> EventsOverTime:
    """Synchronous handler executed in threadpool to prevent event loop blocking."""
    return service.get_events_over_time(
        from_time=from_time,
        to_time=to_time,
        interval=interval,
        event_type=event_type,
    )


@router.get(
    "/ride-status",
    response_model=List[RideStatusCount],
    summary="Ride distribution by status",
    description="Counts distinct rides grouped by current lifecycle state for rides requested within [from, to).",
)
def get_ride_status_breakdown(
    from_time: Optional[datetime] = Query(None, alias="from", description="Interval start timestamp (inclusive, UTC)"),
    to_time: Optional[datetime] = Query(None, alias="to", description="Interval end timestamp (exclusive, UTC)"),
    service: AnalyticsService = Depends(get_analytics_service),
) -> List[RideStatusCount]:
    """Synchronous handler executed in threadpool to prevent event loop blocking."""
    return service.get_ride_status_breakdown(from_time=from_time, to_time=to_time)


@router.get(
    "/top-routes",
    response_model=List[TopRoute],
    summary="Top routes by ride count",
    description="Returns most frequented routes (pickup_city -> dropoff_city) for rides requested within [from, to).",
)
def get_top_routes(
    from_time: Optional[datetime] = Query(None, alias="from", description="Interval start timestamp (inclusive, UTC)"),
    to_time: Optional[datetime] = Query(None, alias="to", description="Interval end timestamp (exclusive, UTC)"),
    limit: int = Query(10, ge=1, le=50, description="Maximum number of routes to return (1-50)"),
    service: AnalyticsService = Depends(get_analytics_service),
) -> List[TopRoute]:
    """Synchronous handler executed in threadpool to prevent event loop blocking."""
    return service.get_top_routes(from_time=from_time, to_time=to_time, limit=limit)


@router.get(
    "/pipeline",
    response_model=PipelineStats,
    summary="Operational pipeline statistics",
    description="Returns durable atomic counters (duplicates, retries), dead letter totals, and ingestion latency percentiles.",
)
def get_pipeline_stats(
    service: AnalyticsService = Depends(get_analytics_service),
) -> PipelineStats:
    """Synchronous handler executed in threadpool to prevent event loop blocking."""
    return service.get_pipeline_stats()
