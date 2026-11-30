"""
StreamForge â€” Analytics API Schemas
Specification: streamforge_docs/api.md and streamforge_docs/database.md
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field, field_validator


class TimeRange(BaseModel):
    """Half-open time interval [from, to) with documented timestamp basis."""
    from_time: Optional[datetime] = Field(default=None, description="Interval start (inclusive, UTC)")
    to_time: Optional[datetime] = Field(default=None, description="Interval end (exclusive, UTC)")
    time_basis: str = Field(default="event_time", description="'event_time' (occurred_at) or 'ingested_at'")


class MetricsOverview(BaseModel):
    """High-level metrics summary conforming strictly to api.md Section 3."""
    generated_at: datetime = Field(description="UTC timestamp when metrics were computed")
    time_range: TimeRange = Field(description="Selected evaluation interval and basis")
    currency: str = Field(default="INR", description="Monetary currency code")
    total_events: int = Field(ge=0, description="Total events within interval using selected time_basis")
    completed_rides: int = Field(ge=0, description="Distinct completed rides in request-time cohort")
    cancelled_terminal_rides: int = Field(ge=0, description="Distinct cancelled rides in request-time cohort")
    eligible_terminal_rides: int = Field(ge=0, description="Completed + Cancelled rides (denominator for cancellation_rate)")
    active_rides: int = Field(ge=0, description="Rides currently in requested, accepted, or started states")
    cancellation_rate: Optional[float] = Field(
        default=None,
        description="cancelled_terminal_rides / eligible_terminal_rides (null if eligible == 0)",
    )
    completed_fare_total: Decimal = Field(default=Decimal("0.00"), description="Sum of fares for completed rides in cohort")


class TimeBucketPoint(BaseModel):
    """Single aggregated time bucket."""
    bucket: datetime = Field(description="Bucket start timestamp (UTC)")
    count: int = Field(ge=0, description="Aggregated event count in this bucket")
    event_type: Optional[str] = Field(default=None, description="Specific event type if grouped")


class EventsOverTime(BaseModel):
    """Time-series aggregation of event counts."""
    time_range: TimeRange
    interval: str = Field(description="Aggregation bucket size: 'minute', 'hour', or 'day'")
    buckets: List[TimeBucketPoint] = Field(default_factory=list)


class RideStatusCount(BaseModel):
    """Distinct ride count by current lifecycle status."""
    status: str = Field(description="Ride status (e.g., 'ride.requested', 'ride.completed')")
    count: int = Field(ge=0, description="Distinct ride count")


class TopRoute(BaseModel):
    """Aggregated route frequency in request cohort."""
    pickup_city: str
    dropoff_city: str
    ride_count: int = Field(ge=0, description="Number of rides on this route")


class RecentEventRecord(BaseModel):
    """Detailed event record for audit and recent events query."""
    event_id: str
    ride_id: str
    event_type: str
    occurred_at: datetime
    produced_at: datetime
    ingested_at: datetime
    ingestion_latency_ms: Optional[float] = Field(default=None, ge=0.0)
    source_partition: Optional[int] = None
    source_offset: Optional[int] = None
    payload: Dict[str, Any] = Field(default_factory=dict)


class PipelineStats(BaseModel):
    """Pipeline operational statistics and counter metrics."""
    duplicates_ignored: int = Field(ge=0)
    transient_retries: int = Field(ge=0)
    total_dlq_events: int = Field(ge=0)
    avg_ingestion_latency_ms: Optional[float] = Field(default=None, ge=0.0)
    p95_ingestion_latency_ms: Optional[float] = Field(default=None, ge=0.0)
