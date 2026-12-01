"""
StreamForge â€” Events Router
Specification: streamforge_docs/api.md Section 3
"""

from __future__ import annotations

from typing import List, Optional
from fastapi import APIRouter, Depends, Query

from streamforge.api.auth import require_scope
from streamforge.api.dependencies import get_analytics_service
from streamforge.api.schemas.analytics import RecentEventRecord
from streamforge.api.services.analytics import AnalyticsService

router = APIRouter(
    prefix="/events",
    tags=["Events"],
    dependencies=[Depends(require_scope("events:read"))],
)


@router.get(
    "",
    response_model=List[RecentEventRecord],
    summary="Retrieve processed streaming events",
    description="Returns recent processed events ordered by occurred_at DESC, with calculated ingestion latency in milliseconds.",
)
@router.get(
    "/recent",
    response_model=List[RecentEventRecord],
    summary="Retrieve processed streaming events (backward-compatibility alias)",
    description="Compatibility alias for retrieving recent processed events.",
)
def get_recent_events(
    limit: int = Query(20, ge=1, le=100, description="Number of events to retrieve (1-100, default 20)"),
    event_type: Optional[str] = Query(None, description="Filter by event type (e.g. 'ride.requested')"),
    service: AnalyticsService = Depends(get_analytics_service),
) -> List[RecentEventRecord]:
    """Synchronous handler executed in threadpool to prevent event loop blocking."""
    return service.get_recent_events(limit=limit, event_type=event_type)
