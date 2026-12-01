"""
StreamForge â€” Central API Router Configuration
Specification: streamforge_docs/api.md
"""

from fastapi import APIRouter
from streamforge.api.routers.auth import router as auth_router
from streamforge.api.routers.health import router as health_router
from streamforge.api.routers.metrics import router as metrics_router
from streamforge.api.routers.events import router as events_router

# Root router for orchestration health endpoints (/health, /health/live, /health/ready)
root_router = APIRouter()
root_router.include_router(health_router)

# Versioned API router for /api/v1
api_v1_router = APIRouter(prefix="/api/v1")
api_v1_router.include_router(auth_router)
api_v1_router.include_router(metrics_router)
api_v1_router.include_router(events_router)

__all__ = [
    "root_router",
    "api_v1_router",
    "auth_router",
    "health_router",
    "metrics_router",
    "events_router",
]
