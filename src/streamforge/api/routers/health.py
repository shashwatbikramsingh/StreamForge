"""
StreamForge â€” Health & Liveness / Readiness Probes
Specification: streamforge_docs/api.md Section 3
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Optional
from fastapi import APIRouter, Depends, Request, Response, status

from streamforge.api.auth import AuthPrincipal, get_optional_principal
from streamforge.api.dependencies import get_repository
from streamforge.api.schemas.health import HealthStatus, ReadinessStatus
from streamforge.config.settings import Settings, get_settings
from streamforge.storage.repository import EventRepository

logger = logging.getLogger("streamforge.api.health")

router = APIRouter(tags=["Health"])


@router.get(
    "/health",
    response_model=HealthStatus,
    summary="General liveness probe",
    description="Confirms that the FastAPI analytics service process is running and accepting HTTP requests.",
)
def health() -> HealthStatus:
    """Liveness probe: returns 200 OK without external dependency coupling."""
    return HealthStatus(
        status="ok",
        service="streamforge-analytics-api",
        timestamp=datetime.now(timezone.utc),
    )


@router.get(
    "/health/live",
    response_model=HealthStatus,
    summary="Liveness probe",
    description="Dedicated Kubernetes/orchestration liveness probe confirming process vitality.",
)
def health_live() -> HealthStatus:
    """Liveness probe: returns 200 OK regardless of downstream service states."""
    return HealthStatus(
        status="ok",
        service="streamforge-analytics-api",
        timestamp=datetime.now(timezone.utc),
    )


@router.get(
    "/health/ready",
    response_model=ReadinessStatus,
    responses={
        200: {"model": ReadinessStatus, "description": "Database reachable and ready"},
        503: {"model": ReadinessStatus, "description": "Database unreachable or degraded"},
    },
    summary="Readiness probe",
    description="Probes PostgreSQL storage dependency with short timeout to confirm traffic readiness.",
)
def health_ready(
    request: Request,
    response: Response,
    repo: EventRepository = Depends(get_repository),
    principal: Optional[AuthPrincipal] = Depends(get_optional_principal),
) -> ReadinessStatus:
    """
    Readiness probe: runs synchronously in FastAPI worker threadpool to avoid blocking async event loop.
    Returns HTTP 200 if PostgreSQL connection probe succeeds, HTTP 503 if unavailable.
    Diagnostic detail is redacted in production unless caller holds 'health:read'.
    """
    settings: Settings = getattr(request.app.state, "settings", None) or get_settings()
    show_detail = (
        settings.environment != "production"
        or (principal is not None and "health:read" in principal.scopes)
    )

    try:
        is_ready = repo.ping(timeout_seconds=2.0)
    except Exception as exc:
        logger.warning("Storage ping probe raised unexpected exception: %s", exc)
        is_ready = False

    if is_ready:
        return ReadinessStatus(
            status="ready",
            service="streamforge-analytics-api",
            database="connected",
            timestamp=datetime.now(timezone.utc),
            detail="Storage layer is active and accepting queries" if show_detail else None,
        )

    response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return ReadinessStatus(
        status="degraded",
        service="streamforge-analytics-api",
        database="disconnected",
        timestamp=datetime.now(timezone.utc),
        detail="Storage layer ping check failed or timed out" if show_detail else None,
    )
